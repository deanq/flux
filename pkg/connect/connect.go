// Package connect establishes a NAT-traversed, mutually-authenticated
// *quic.Conn between two Flux peers: it authenticates to the signaling server
// with a Runpod API key, runs a pion ICE agent to hole-punch to one UDP path,
// and runs QUIC over it with TLS pinned to the peer's brokered certificate
// fingerprint. The resulting connection is handed to flux.NewSession.
package connect

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/stun/v4"
	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/relay"
	"github.com/runpod/flux/pkg/signalproto"
)

// alpn is the QUIC application protocol negotiated between Flux peers.
const alpn = "flux/1"

// directSilenceWindow is how long a promoted direct path may receive nothing
// before the switchConn reverts to the relay floor.
const directSilenceWindow = 5 * time.Second

// negotiateTimeout bounds the conn-count handshake on conn 0, so a silent or
// mismatched peer cannot hang establishment even on a cancel-only context.
const negotiateTimeout = 30 * time.Second

// virtualRemote is the stable address QUIC sees for every relay-backed conn.
// Relay paths are point-to-point and ignore it; it exists only so quic-go has a
// fixed peer address and never triggers path migration across a promote/revert.
var virtualRemote = &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}

// TURNServer describes a TURN relay for ICE fallback.
type TURNServer struct {
	URL        string
	Username   string
	Credential string
}

// Config parameterizes a Connect call.
type Config struct {
	SignalURL string           // ws(s):// URL of the signaling server
	RelayURL  string           // ws(s):// URL of the datagram relay (data floor)
	APIKey    string           // Runpod API key (sent only to the signaling/relay servers)
	Code      string           // transfer code selecting the room
	Role      signalproto.Role // RoleSender or RoleReceiver
	STUN      []string         // optional STUN server URLs
	TURN      []TURNServer     // optional TURN relays
	Conns     int              // desired number of QUIC connections (ConnectMulti)
}

// Connect performs signaling + NAT traversal and returns an established QUIC
// connection ready for flux.NewSession. The sender role becomes the QUIC
// client; the receiver role becomes the QUIC server.
func Connect(ctx context.Context, cfg Config) (conn *quic.Conn, err error) {
	cert, selfFP, err := genCert()
	if err != nil {
		return nil, err
	}

	urls, err := gatherURLs(cfg)
	if err != nil {
		return nil, err
	}

	agent, err := ice.NewAgent(&ice.AgentConfig{
		Urls:           urls,
		NetworkTypes:   []ice.NetworkType{ice.NetworkTypeUDP4},
		CandidateTypes: candidateTypes(urls),
	})
	if err != nil {
		return nil, fmt.Errorf("connect: new ICE agent: %w", err)
	}

	ufrag, pwd, err := agent.GetLocalUserCredentials()
	if err != nil {
		agent.Close()
		return nil, fmt.Errorf("connect: local ICE credentials: %w", err)
	}

	ws, _, err := websocket.Dial(ctx, cfg.SignalURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + cfg.APIKey}},
	})
	if err != nil {
		agent.Close()
		return nil, fmt.Errorf("connect: dial signaling server: %w", err)
	}

	// Clean up the agent and signaling socket unless we hand back a live conn.
	success := false
	defer func() {
		if !success {
			ws.Close(websocket.StatusNormalClosure, "")
			agent.Close()
		}
	}()

	var wsMu sync.Mutex
	writeWS := func(m any) error {
		b, encErr := signalproto.Encode(m)
		if encErr != nil {
			return encErr
		}
		wsMu.Lock()
		defer wsMu.Unlock()
		return ws.Write(ctx, websocket.MessageText, b)
	}

	if err := agent.OnCandidate(func(c ice.Candidate) {
		if c == nil {
			return // gathering complete
		}
		_ = writeWS(signalproto.Candidate{SDP: c.Marshal()})
	}); err != nil {
		return nil, fmt.Errorf("connect: OnCandidate: %w", err)
	}

	if err := writeWS(signalproto.Hello{
		Code: cfg.Code, Role: cfg.Role, Fingerprint: selfFP, Ufrag: ufrag, Pwd: pwd,
	}); err != nil {
		return nil, fmt.Errorf("connect: send hello: %w", err)
	}

	pairedCh := make(chan signalproto.Paired, 1)
	errCh := make(chan error, 1)
	go func() {
		for {
			_, b, rerr := ws.Read(ctx)
			if rerr != nil {
				select {
				case errCh <- rerr:
				default:
				}
				return
			}
			msg, derr := signalproto.Decode(b)
			if derr != nil {
				continue
			}
			switch m := msg.(type) {
			case signalproto.Paired:
				select {
				case pairedCh <- m:
				default:
				}
			case signalproto.Candidate:
				if cand, cerr := ice.UnmarshalCandidate(m.SDP); cerr == nil {
					_ = agent.AddRemoteCandidate(cand)
				}
			case signalproto.Error:
				select {
				case errCh <- fmt.Errorf("connect: signaling error: %s", m.Reason):
				default:
				}
				return
			}
		}
	}()

	// Wait until both peers are present before gathering, so every candidate we
	// emit has a partner to be relayed to (the server drops candidates with no
	// partner).
	var peer signalproto.Paired
	select {
	case peer = <-pairedCh:
	case err = <-errCh:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	if err := agent.GatherCandidates(); err != nil {
		return nil, fmt.Errorf("connect: gather candidates: %w", err)
	}

	var iceConn *ice.Conn
	if cfg.Role == signalproto.RoleSender {
		iceConn, err = agent.Dial(ctx, peer.Ufrag, peer.Pwd)
	} else {
		iceConn, err = agent.Accept(ctx, peer.Ufrag, peer.Pwd)
	}
	if err != nil {
		return nil, fmt.Errorf("connect: ICE connectivity failed: %w", err)
	}

	conn, err = quicOverICE(ctx, cfg.Role, iceConn, cert, peer.Fingerprint)
	if err != nil {
		iceConn.Close()
		return nil, err
	}
	success = true
	// Signaling is no longer needed once QUIC is up.
	ws.Close(websocket.StatusNormalClosure, "")
	return conn, nil
}

// ConnectMulti establishes n mutually-authenticated QUIC connections, relay
// first. It dials the datagram relay for an immediate data floor (which NAT
// always permits), brokers cert fingerprints over the signaling server, and
// brings up n switchConn-backed QUIC conns — each riding one relay path. The
// conns are usable the instant this returns; a background probe per
// establishment attempts a direct upgrade and, on a validated direct path,
// promotes the switchConn (QUIC never observes the swap). The effective n is
// negotiated to the minimum both peers asked for. n<=1 preserves today's
// single-conn Connect path.
func ConnectMulti(ctx context.Context, cfg Config, n int) ([]*quic.Conn, error) {
	if n <= 1 {
		conn, err := Connect(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return []*quic.Conn{conn}, nil
	}
	if cfg.RelayURL == "" {
		return nil, fmt.Errorf("connect: ConnectMulti requires cfg.RelayURL")
	}

	cert, selfFP, err := genCert()
	if err != nil {
		return nil, err
	}

	// Data floor: one relay WebSocket shared by every conn's Path.
	rc, err := relay.Dial(ctx, cfg.RelayURL, cfg.APIKey, cfg.Code, cfg.Role)
	if err != nil {
		return nil, fmt.Errorf("connect: relay dial: %w", err)
	}
	success := false
	defer func() {
		if !success {
			rc.Close()
		}
	}()

	// Broker the peer's cert fingerprint over the signaling server, and (only
	// when STUN is configured) hand back a background direct-upgrade probe.
	// cleanup releases the signaling socket + ICE agent; it is idempotent.
	peerFP, probe, cleanup, err := brokerAndProbe(ctx, cfg, selfFP)
	if err != nil {
		return nil, err
	}
	// On any early-return error, release the signaling socket/agent here. On
	// success, either the probe goroutine owns cleanup (STUN) or we call it
	// directly below (no STUN), so this defer becomes a no-op.
	defer func() {
		if !success {
			cleanup()
		}
	}()

	// Conn 0 first: it carries flux's control stream and the n handshake.
	sc0 := newSwitchConn(rc.Path(0), virtualRemote)
	conn0, err := quicOverSwitch(ctx, cfg.Role, sc0, cert, peerFP)
	if err != nil {
		return nil, fmt.Errorf("connect: relay conn 0: %w", err)
	}

	effN, err := negotiateConns(ctx, cfg.Role, conn0, n)
	if err != nil {
		conn0.CloseWithError(0, "")
		return nil, fmt.Errorf("connect: negotiate conn count: %w", err)
	}

	conns := []*quic.Conn{conn0}
	// connID i is DISTINCT per conn; relay paths are stateful on reuse.
	for i := 1; i < effN; i++ {
		sc := newSwitchConn(rc.Path(uint16(i)), virtualRemote)
		c, cerr := quicOverSwitch(ctx, cfg.Role, sc, cert, peerFP)
		if cerr != nil {
			closeConns(conns)
			return nil, fmt.Errorf("connect: relay conn %d: %w", i, cerr)
		}
		conns = append(conns, c)
	}

	// Background direct upgrade for conn 0 (STUN only). The probe goroutine owns
	// cleanup; without a probe, signaling is done now. The remaining conns ride
	// the relay floor; see task-4-report for the multi-path note.
	if probe != nil {
		go probe(ctx, sc0)
	} else {
		cleanup()
	}

	// Release the shared relay socket once the caller is done.
	go func() {
		<-ctx.Done()
		rc.Close()
	}()
	success = true
	return conns, nil
}

// quicOverSwitch runs QUIC over a switchConn: the sender dials, the receiver
// listens and accepts. The transport and switchConn are torn down with the conn.
func quicOverSwitch(ctx context.Context, role signalproto.Role, sc *switchConn, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	tr := &quic.Transport{Conn: sc}
	qconf := quicConfig()

	if role == signalproto.RoleSender {
		conn, err := tr.Dial(ctx, sc.remote, clientTLS(cert, peerFP), qconf)
		if err != nil {
			tr.Close()
			sc.Close()
			return nil, err
		}
		go func() { <-conn.Context().Done(); tr.Close(); sc.Close() }()
		return conn, nil
	}

	ln, err := tr.Listen(serverTLS(cert, peerFP), qconf)
	if err != nil {
		tr.Close()
		sc.Close()
		return nil, err
	}
	conn, err := ln.Accept(ctx)
	if err != nil {
		ln.Close()
		tr.Close()
		sc.Close()
		return nil, err
	}
	go func() { <-conn.Context().Done(); ln.Close(); tr.Close(); sc.Close() }()
	return conn, nil
}

// negotiateConns exchanges each peer's desired conn count over a dedicated bidi
// stream on conn 0 and returns the minimum. The sender opens the stream (it is
// stream 0, accepted before flux's control stream); the receiver accepts it.
func negotiateConns(ctx context.Context, role signalproto.Role, conn *quic.Conn, want int) (int, error) {
	// quic stream Read/Write ignore ctx cancellation, and the keepalive defeats
	// idle timeout, so a stalled/mismatched peer would hang forever. Bound it two
	// ways: a fixed stream deadline, and a ctx-cancel hook that closes conn 0
	// (which unblocks any parked stream op).
	stop := context.AfterFunc(ctx, func() { conn.CloseWithError(0, "negotiation canceled") })
	defer stop()

	var stream *quic.Stream
	var err error
	if role == signalproto.RoleSender {
		stream, err = conn.OpenStreamSync(ctx)
	} else {
		stream, err = conn.AcceptStream(ctx)
	}
	if err != nil {
		return 0, err
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(negotiateTimeout))

	mine := make([]byte, 4)
	binary.BigEndian.PutUint32(mine, uint32(want))
	peer := make([]byte, 4)

	if role == signalproto.RoleSender {
		if _, err := stream.Write(mine); err != nil {
			return 0, err
		}
		if _, err := io.ReadFull(stream, peer); err != nil {
			return 0, err
		}
	} else {
		if _, err := io.ReadFull(stream, peer); err != nil {
			return 0, err
		}
		if _, err := stream.Write(mine); err != nil {
			return 0, err
		}
	}

	eff := min(want, int(binary.BigEndian.Uint32(peer)))
	if eff < 1 {
		eff = 1
	}
	return eff, nil
}

// brokerAndProbe performs fingerprint brokering over the signaling server and
// returns the peer's fingerprint plus an idempotent cleanup that releases the
// signaling socket and ICE agent. When STUN is configured it also returns a
// background probe that runs an ICE agent and, on a validated direct path,
// promotes the given switchConn (the probe owns cleanup); without STUN the
// probe is nil and the caller owns cleanup (pure relay).
func brokerAndProbe(ctx context.Context, cfg Config, selfFP string) (string, func(context.Context, *switchConn), func(), error) {
	urls, err := gatherURLs(cfg)
	if err != nil {
		return "", nil, nil, err
	}

	var agent *ice.Agent
	var ufrag, pwd string
	if len(urls) > 0 {
		agent, err = ice.NewAgent(&ice.AgentConfig{
			Urls:           urls,
			NetworkTypes:   []ice.NetworkType{ice.NetworkTypeUDP4},
			CandidateTypes: candidateTypes(urls),
		})
		if err != nil {
			return "", nil, nil, fmt.Errorf("connect: new ICE agent: %w", err)
		}
		ufrag, pwd, err = agent.GetLocalUserCredentials()
		if err != nil {
			agent.Close()
			return "", nil, nil, fmt.Errorf("connect: local ICE credentials: %w", err)
		}
	}

	ws, _, err := websocket.Dial(ctx, cfg.SignalURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + cfg.APIKey}},
	})
	if err != nil {
		if agent != nil {
			agent.Close()
		}
		return "", nil, nil, fmt.Errorf("connect: dial signaling server: %w", err)
	}
	// cleanup is idempotent: the caller runs it on an early-return error, while
	// on success exactly one owner (the probe goroutine, or ConnectMulti for the
	// no-STUN case) runs it. The sync.Once makes any overlap safe.
	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			ws.Close(websocket.StatusNormalClosure, "")
			if agent != nil {
				agent.Close()
			}
		})
	}

	var wsMu sync.Mutex
	writeWS := func(m any) error {
		b, encErr := signalproto.Encode(m)
		if encErr != nil {
			return encErr
		}
		wsMu.Lock()
		defer wsMu.Unlock()
		return ws.Write(ctx, websocket.MessageText, b)
	}

	if agent != nil {
		if err := agent.OnCandidate(func(c ice.Candidate) {
			if c != nil {
				_ = writeWS(signalproto.Candidate{SDP: c.Marshal()})
			}
		}); err != nil {
			cleanup()
			return "", nil, nil, fmt.Errorf("connect: OnCandidate: %w", err)
		}
	}

	if err := writeWS(signalproto.Hello{
		Code: cfg.Code, Role: cfg.Role, Fingerprint: selfFP, Ufrag: ufrag, Pwd: pwd,
	}); err != nil {
		cleanup()
		return "", nil, nil, fmt.Errorf("connect: send hello: %w", err)
	}

	pairedCh := make(chan signalproto.Paired, 1)
	errCh := make(chan error, 1)
	go func() {
		for {
			_, b, rerr := ws.Read(ctx)
			if rerr != nil {
				select {
				case errCh <- rerr:
				default:
				}
				return
			}
			msg, derr := signalproto.Decode(b)
			if derr != nil {
				continue
			}
			switch m := msg.(type) {
			case signalproto.Paired:
				select {
				case pairedCh <- m:
				default:
				}
			case signalproto.Candidate:
				if agent != nil {
					if cand, cerr := ice.UnmarshalCandidate(m.SDP); cerr == nil {
						_ = agent.AddRemoteCandidate(cand)
					}
				}
			case signalproto.Error:
				select {
				case errCh <- fmt.Errorf("connect: signaling error: %s", m.Reason):
				default:
				}
				return
			}
		}
	}()

	var peer signalproto.Paired
	select {
	case peer = <-pairedCh:
	case err = <-errCh:
		cleanup()
		return "", nil, nil, err
	case <-ctx.Done():
		cleanup()
		return "", nil, nil, ctx.Err()
	}

	if agent == nil {
		// No direct probe: hand cleanup back so ConnectMulti closes signaling
		// once establishment is done (or on an early-return error).
		return peer.Fingerprint, nil, cleanup, nil
	}

	probe := func(pctx context.Context, sc *switchConn) {
		defer cleanup()
		if err := agent.GatherCandidates(); err != nil {
			return
		}
		var iceConn *ice.Conn
		var derr error
		if cfg.Role == signalproto.RoleSender {
			iceConn, derr = agent.Dial(pctx, peer.Ufrag, peer.Pwd)
		} else {
			iceConn, derr = agent.Accept(pctx, peer.Ufrag, peer.Pwd)
		}
		if derr != nil {
			return
		}
		sc.addDirect(newPacketConn(iceConn, sc.remote))
		sc.promote()
		go sc.watchSilence(directSilenceWindow)
		<-pctx.Done()
		iceConn.Close()
	}
	return peer.Fingerprint, probe, cleanup, nil
}

func quicOverICE(ctx context.Context, role signalproto.Role, iceConn *ice.Conn, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	pc := newPacketConn(iceConn, iceConn.RemoteAddr())
	tr := &quic.Transport{Conn: pc}
	qconf := quicConfig()

	if role == signalproto.RoleSender {
		conn, err := tr.Dial(ctx, iceConn.RemoteAddr(), clientTLS(cert, peerFP), qconf)
		if err != nil {
			tr.Close()
			return nil, err
		}
		// Release the transport (and its ICE socket) when the conn closes.
		go func() { <-conn.Context().Done(); tr.Close() }()
		return conn, nil
	}

	ln, err := tr.Listen(serverTLS(cert, peerFP), qconf)
	if err != nil {
		tr.Close()
		return nil, fmt.Errorf("connect: QUIC listen: %w", err)
	}
	conn, err := ln.Accept(ctx)
	if err != nil {
		ln.Close()
		tr.Close()
		return nil, err
	}
	// The accepted conn outlives the listener; tear both down with the conn.
	go func() { <-conn.Context().Done(); ln.Close(); tr.Close() }()
	return conn, nil
}

func candidateTypes(urls []*stun.URI) []ice.CandidateType {
	types := []ice.CandidateType{ice.CandidateTypeHost}
	if len(urls) > 0 {
		types = append(types, ice.CandidateTypeServerReflexive, ice.CandidateTypeRelay)
	}
	return types
}

func gatherURLs(cfg Config) ([]*stun.URI, error) {
	var urls []*stun.URI
	for _, s := range cfg.STUN {
		u, err := stun.ParseURI(s)
		if err != nil {
			return nil, fmt.Errorf("connect: parsing STUN url %q: %w", s, err)
		}
		urls = append(urls, u)
	}
	for _, t := range cfg.TURN {
		u, err := stun.ParseURI(t.URL)
		if err != nil {
			return nil, fmt.Errorf("connect: parsing TURN url %q: %w", t.URL, err)
		}
		u.Username = t.Username
		u.Password = t.Credential
		urls = append(urls, u)
	}
	return urls, nil
}

func genCert() (tls.Certificate, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("connect: generating key: %w", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "flux-peer"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("connect: creating certificate: %w", err)
	}
	fp := sha256.Sum256(der)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, hex.EncodeToString(fp[:]), nil
}

// verifyPinned returns a VerifyPeerCertificate func that accepts only a peer
// whose leaf certificate matches the brokered fingerprint.
func verifyPinned(peerFP string) func([][]byte, [][]*x509.Certificate) error {
	return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return fmt.Errorf("connect: peer presented no certificate")
		}
		got := sha256.Sum256(rawCerts[0])
		if hex.EncodeToString(got[:]) != peerFP {
			return fmt.Errorf("connect: peer certificate fingerprint mismatch")
		}
		return nil
	}
}

func clientTLS(cert tls.Certificate, peerFP string) *tls.Config {
	return &tls.Config{
		Certificates:          []tls.Certificate{cert},
		InsecureSkipVerify:    true, // chain verification replaced by fingerprint pinning
		VerifyPeerCertificate: verifyPinned(peerFP),
		NextProtos:            []string{alpn},
		MinVersion:            tls.VersionTLS13,
	}
}

func serverTLS(cert tls.Certificate, peerFP string) *tls.Config {
	return &tls.Config{
		Certificates:          []tls.Certificate{cert},
		ClientAuth:            tls.RequireAnyClientCert,
		VerifyPeerCertificate: verifyPinned(peerFP),
		NextProtos:            []string{alpn},
		MinVersion:            tls.VersionTLS13,
	}
}
