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
	"encoding/hex"
	"fmt"
	"math/big"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/stun/v4"
	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/signalproto"
)

// alpn is the QUIC application protocol negotiated between Flux peers.
const alpn = "flux/1"

// TURNServer describes a TURN relay for ICE fallback.
type TURNServer struct {
	URL        string
	Username   string
	Credential string
}

// Config parameterizes a Connect call.
type Config struct {
	SignalURL string           // ws(s):// URL of the signaling server
	APIKey    string           // Runpod API key (sent only to the signaling server)
	Code      string           // transfer code selecting the room
	Role      signalproto.Role // RoleSender or RoleReceiver
	STUN      []string         // optional STUN server URLs
	TURN      []TURNServer     // optional TURN relays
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

func quicOverICE(ctx context.Context, role signalproto.Role, iceConn *ice.Conn, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	pc := newPacketConn(iceConn, iceConn.RemoteAddr())
	tr := &quic.Transport{Conn: pc}
	qconf := &quic.Config{KeepAlivePeriod: 15 * time.Second}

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
