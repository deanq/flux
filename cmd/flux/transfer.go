package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/connect"
	"github.com/runpod/flux/pkg/flux"
	"github.com/runpod/flux/pkg/signalproto"
)

// sharedCert is a loaded direct-mode certificate and its fingerprint.
type sharedCert struct {
	cert tls.Certificate
	fp   string
}

// stringSlice collects a repeatable string flag.
type stringSlice []string

func (s *stringSlice) String() string     { return strings.Join(*s, ",") }
func (s *stringSlice) Set(v string) error { *s = append(*s, v); return nil }

type transferFlags struct {
	code      string
	signalURL string
	stun      stringSlice
	turn      stringSlice

	// Direct mode (no signaling/ICE): reachable peers with a shared cert.
	direct   bool
	listen   string
	peer     string
	certFile string
	keyFile  string

	// Multi-connection transport.
	relayURL       string
	conns          int
	udpBufferBytes int
	maxStreams     int
}

func bindTransferFlags(fs *flag.FlagSet) *transferFlags {
	tf := &transferFlags{}
	fs.StringVar(&tf.code, "code", "", "transfer code shared by both peers (required unless --direct)")
	fs.StringVar(&tf.signalURL, "signal", envOr("FLUX_SIGNAL_URL", "ws://localhost:8080/ws"), "signaling server URL")
	fs.Var(&tf.stun, "stun", "STUN server URL (repeatable)")
	fs.Var(&tf.turn, "turn", "TURN server URL as turn:host:port?user:pass (repeatable)")
	fs.BoolVar(&tf.direct, "direct", false, "direct mode: connect to a reachable peer without signaling/ICE")
	fs.StringVar(&tf.listen, "listen", ":7000", "direct mode: UDP address to listen on (used by whichever side omits --peer; works for send or recv)")
	fs.StringVar(&tf.peer, "peer", "", "direct mode: peer HOST:PORT to dial, or a comma-separated list of N HOST:PORT in container-port order. Whichever side sets --peer dials; the other listens — independent of send/recv, so a NAT'd client can dial out to receive")
	fs.StringVar(&tf.certFile, "cert", "", "direct mode: shared certificate PEM (from `flux keygen`)")
	fs.StringVar(&tf.keyFile, "key", "", "direct mode: shared key PEM (from `flux keygen`)")
	fs.StringVar(&tf.relayURL, "relay-url", envOr("FLUX_RELAY_URL", ""), "relay WebSocket URL; when set, tried before ICE")
	fs.IntVar(&tf.conns, "conns", envConns(), "parallel QUIC connections (env FLUX_CONNS); 0 = auto: 1 with --direct, 4 via relay. --direct uses N consecutive ports from --peer/--listen, so both peers must pass the same --conns")
	fs.IntVar(&tf.udpBufferBytes, "udp-buffer-bytes", defaultUDPBufferBytes, "direct mode: UDP socket read/write buffer size in bytes (0 = OS default)")
	fs.IntVar(&tf.maxStreams, "max-streams-per-conn", 0, "parallel data streams per connection; total workers = this x connections (0 = library default)")
	return tf
}

const (
	defaultRelayConns     = 4
	defaultUDPBufferBytes = 8 << 20 // matches Thruflux
)

// envConns reads FLUX_CONNS; 0 (auto) when unset. A malformed or non-positive
// value is reported and ignored.
func envConns() int {
	v := os.Getenv("FLUX_CONNS")
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		fmt.Fprintf(os.Stderr, "flux: warning: ignoring invalid FLUX_CONNS=%q (want a positive integer); using auto\n", v)
		return 0
	}
	return n
}

// effectiveConns resolves --conns: an explicit value wins; otherwise 1 for
// --direct (one UDP port) and defaultRelayConns for relay/signaling.
func (tf *transferFlags) effectiveConns() int {
	if tf.conns > 0 {
		return tf.conns
	}
	if tf.conns < 0 {
		fmt.Fprintf(os.Stderr, "flux: warning: ignoring invalid --conns=%d (want a positive integer); using auto\n", tf.conns)
		tf.conns = 0
	}
	if tf.direct {
		return 1
	}
	return defaultRelayConns
}

// sessionOptions maps flags to flux.Session options.
func (tf *transferFlags) sessionOptions() []flux.Option {
	if total := tf.totalStreams(); total > 0 {
		return []flux.Option{flux.WithStreams(total)}
	}
	return nil
}

// totalStreams converts --max-streams-per-conn into the library's total
// worker count (the sender runs one pool across all connections). 0 means
// "library default".
func (tf *transferFlags) totalStreams() int {
	if tf.maxStreams <= 0 {
		return 0
	}
	conns := tf.signalingConns()
	if tf.direct {
		conns = tf.effectiveConns()
	}
	return tf.maxStreams * conns
}

// signalingConns is the connection count for non-direct mode. Multi-conn
// striping rides the relay, so without --relay-url we use the single ICE conn.
func (tf *transferFlags) signalingConns() int {
	if tf.relayURL == "" {
		return 1
	}
	return tf.effectiveConns()
}

// applyUDPBuffer hands --udp-buffer-bytes to pkg/connect, whose direct-mode
// socket creation reads FLUX_UDP_BUFFER_BYTES. Must run before dialing.
func (tf *transferFlags) applyUDPBuffer() {
	if tf.udpBufferBytes > 0 {
		os.Setenv("FLUX_UDP_BUFFER_BYTES", strconv.Itoa(tf.udpBufferBytes))
	}
}

func (tf *transferFlags) config(role signalproto.Role) (connect.Config, error) {
	apiKey := os.Getenv("RUNPOD_API_KEY")
	if apiKey == "" {
		return connect.Config{}, fmt.Errorf("RUNPOD_API_KEY is not set")
	}
	if tf.code == "" {
		return connect.Config{}, fmt.Errorf("--code is required")
	}
	turns, err := parseTURN(tf.turn)
	if err != nil {
		return connect.Config{}, err
	}
	return connect.Config{
		SignalURL: tf.signalURL,
		APIKey:    apiKey,
		Code:      tf.code,
		Role:      role,
		STUN:      tf.stun,
		TURN:      turns,
		RelayURL:  tf.relayURL,
		Conns:     tf.signalingConns(),
	}, nil
}

func (tf *transferFlags) loadCert() (sharedCert, error) {
	if tf.certFile == "" || tf.keyFile == "" {
		return sharedCert{}, fmt.Errorf("--cert and --key are required in --direct mode (see `flux keygen`)")
	}
	cert, fp, err := connect.LoadSharedCert(tf.certFile, tf.keyFile)
	if err != nil {
		return sharedCert{}, err
	}
	return sharedCert{cert: cert, fp: fp}, nil
}

// splitPeers parses --peer: one HOST:PORT or a comma-separated list in
// container-port order (index-aligned with the listener's ports).
func splitPeers(peer string) ([]string, error) {
	var out []string
	for _, p := range strings.Split(peer, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("--peer HOST:PORT[,HOST:PORT...] is required in --direct mode")
	}
	return out, nil
}

// directRole is the QUIC connection role in --direct mode. It is independent of
// send/recv: whoever sets --peer dials (QUIC client), the other side listens
// (QUIC server). This lets a NAT'd client dial out to receive (the pod can't
// dial back into a NAT) and a public pod listen while sending.
type directRole int

const (
	roleDial   directRole = iota // this side dials --peer (QUIC client)
	roleListen                   // this side listens on --listen (QUIC server)
)

// directRole picks dial when --peer is set, listen otherwise.
func (tf *transferFlags) directRole() directRole {
	if tf.peer != "" {
		return roleDial
	}
	return roleListen
}

// directConns establishes the direct-mode QUIC connections. The dial/listen
// role depends only on --peer presence, so send and recv share this path.
func (tf *transferFlags) directConns(ctx context.Context) ([]*quic.Conn, error) {
	sc, err := tf.loadCert()
	if err != nil {
		return nil, err
	}
	if tf.directRole() == roleListen {
		fmt.Fprintf(os.Stderr, "flux: direct listen %s (waiting for peer to dial)…\n", tf.listen)
		return connect.ListenDirectMulti(ctx, tf.listen, sc.cert, sc.fp, tf.effectiveConns())
	}
	peers, perr := splitPeers(tf.peer)
	if perr != nil {
		return nil, perr
	}
	n := tf.effectiveConns()
	fmt.Fprintf(os.Stderr, "flux: direct dial %s…\n", tf.peer)
	switch {
	case len(peers) == 1:
		return connect.DialDirectMulti(ctx, peers[0], sc.cert, sc.fp, n)
	case len(peers) == n:
		return connect.DialDirectAddrs(ctx, peers, sc.cert, sc.fp)
	default:
		return nil, fmt.Errorf("--peer lists %d addresses but --conns is %d; pass one address (consecutive ports) or exactly %d", len(peers), n, n)
	}
}

func (tf *transferFlags) senderConn(ctx context.Context) ([]*quic.Conn, error) {
	tf.applyUDPBuffer() // before any socket is created
	if tf.direct {
		return tf.directConns(ctx)
	}
	cfg, err := tf.config(signalproto.RoleSender)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(os.Stderr, "flux: connecting (code %q)…\n", cfg.Code)
	return connect.ConnectMulti(ctx, cfg, tf.signalingConns())
}

func (tf *transferFlags) receiverConn(ctx context.Context) ([]*quic.Conn, error) {
	tf.applyUDPBuffer() // before any socket is created
	if tf.direct {
		return tf.directConns(ctx)
	}
	cfg, err := tf.config(signalproto.RoleReceiver)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(os.Stderr, "flux: connecting (code %q)…\n", cfg.Code)
	return connect.ConnectMulti(ctx, cfg, tf.signalingConns())
}

func runSend(ctx context.Context, args []string) (err error) {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	tf := bindTransferFlags(fs)
	if err := fs.Parse(reorderArgs(args)); err != nil {
		return err
	}
	paths := fs.Args()
	if len(paths) == 0 {
		return fmt.Errorf("send: no paths given")
	}

	root, rels, err := splitRoot(paths)
	if err != nil {
		return err
	}

	conns, err := tf.senderConn(ctx)
	if err != nil {
		return err
	}
	defer func() { closeAll(conns, err) }()

	sess := flux.NewSessionMulti(conns, tf.sessionOptions()...)
	prog, err := sess.Send(ctx, root, rels)
	if err != nil {
		return err
	}
	renderProgress(prog, "sent")
	if err := sess.Err(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "flux: done")
	return nil
}

func runRecv(ctx context.Context, args []string) (err error) {
	fs := flag.NewFlagSet("recv", flag.ContinueOnError)
	tf := bindTransferFlags(fs)
	if err := fs.Parse(reorderArgs(args)); err != nil {
		return err
	}
	dest := fs.Arg(0)
	if dest == "" {
		return fmt.Errorf("recv: no destination directory given")
	}
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}

	conns, err := tf.receiverConn(ctx)
	if err != nil {
		return err
	}
	defer func() { closeAll(conns, err) }()

	sess := flux.NewSessionMulti(conns, tf.sessionOptions()...)
	prog, err := sess.Receive(ctx, dest)
	if err != nil {
		return err
	}
	renderProgress(prog, "received")
	if err := sess.Err(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "flux: done")
	return nil
}

// Application close codes. Code 0 means the transfer succeeded; peers treat it
// as a graceful "done", so it must never be sent on failure.
const (
	closeOK     quic.ApplicationErrorCode = 0
	closeFailed quic.ApplicationErrorCode = 1
)

// closeAll closes every connection: code 0 "bye" if runErr is nil, else a
// non-zero code so the peer does not mistake failure for success.
func closeAll(conns []*quic.Conn, runErr error) {
	code, reason := closeOK, "bye"
	if runErr != nil {
		code, reason = closeFailed, "transfer-failed"
	}
	for _, c := range conns {
		c.CloseWithError(code, reason)
	}
}

// renderProgress draws a single updating progress line until the channel closes.
func renderProgress(prog <-chan flux.Progress, verb string) {
	start := time.Now()
	var last flux.Progress
	for p := range prog {
		last = p
		printProgress(p, verb, start)
	}
	if last.BytesTotal > 0 {
		printProgress(last, verb, start)
	}
	fmt.Fprintln(os.Stderr)
}

func printProgress(p flux.Progress, verb string, start time.Time) {
	pct := 0.0
	if p.BytesTotal > 0 {
		pct = 100 * float64(p.BytesDone) / float64(p.BytesTotal)
	}
	elapsed := time.Since(start).Seconds()
	var rate float64
	if elapsed > 0 {
		rate = float64(p.BytesDone) / elapsed / (1 << 20)
	}
	fmt.Fprintf(os.Stderr, "\rflux: %s %5.1f%% (%d/%d files, %s/%s, %.1f MiB/s)   ",
		verb, pct, p.FilesDone, p.FilesTotal, humanBytes(p.BytesDone), humanBytes(p.BytesTotal), rate)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
