package connect

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

// Direct-connect mode: establish a mutually-authenticated QUIC connection
// between two already-reachable peers (same VPC, public IP, port-forward)
// without the signaling server or ICE. Both peers load the SAME self-signed
// certificate, so each pins the other to that certificate's fingerprint.
//
// This is the fast path for reachable peers and the basis for throughput
// benchmarking, where the ICE/TURN machinery would only add noise.

// GenerateSharedCert mints a self-signed certificate (and its fingerprint) for
// both peers to share in direct mode.
func GenerateSharedCert() (tls.Certificate, string, error) {
	return genCert()
}

// FingerprintOf returns the hex SHA-256 of a certificate's leaf DER.
func FingerprintOf(cert tls.Certificate) string {
	sum := sha256.Sum256(cert.Certificate[0])
	return hex.EncodeToString(sum[:])
}

// WriteSharedCertPEM generates a shared self-signed cert and writes it as
// certPath (CERTIFICATE) and keyPath (EC PRIVATE KEY) PEM files, returning the
// fingerprint both peers will pin.
func WriteSharedCertPEM(certPath, keyPath string) (string, error) {
	cert, fp, err := genCert()
	if err != nil {
		return "", err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		return "", fmt.Errorf("connect: marshaling key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o644); err != nil {
		return "", err
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		return "", err
	}
	return fp, nil
}

// LoadSharedCert loads a cert/key PEM pair and returns it with its fingerprint.
func LoadSharedCert(certPath, keyPath string) (tls.Certificate, string, error) {
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("connect: loading cert: %w", err)
	}
	return cert, FingerprintOf(cert), nil
}

// quicConfig tunes QUIC receive windows for high bandwidth-delay-product WAN
// paths. The library defaults (a few hundred KB) cap a single connection to
// window/RTT — ~0.5 MiB/s at 100ms RTT. These windows cover a ~32 MiB BDP
// (≈320 MiB/s at 100ms) while staying small enough not to balloon memory on a
// modest pod (an earlier 256 MiB setting OOM-crashed 4 GB CPU pods under load).
func quicConfig() *quic.Config {
	connMB := envMB("FLUX_QUIC_CONN_WINDOW_MB", 32)
	streamMB := envMB("FLUX_QUIC_STREAM_WINDOW_MB", 16)
	return &quic.Config{
		KeepAlivePeriod:                15 * time.Second,
		InitialStreamReceiveWindow:     streamMB << 20,
		MaxStreamReceiveWindow:         streamMB << 20,
		InitialConnectionReceiveWindow: connMB << 20,
		MaxConnectionReceiveWindow:     connMB << 20,
	}
}

func envMB(key string, def uint64) uint64 {
	if v := os.Getenv(key); v != "" {
		var n uint64
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// applyUDPBuffers sizes the socket's kernel read/write buffers from
// FLUX_UDP_BUFFER_BYTES (set by the CLI's --udp-buffer-bytes). Unset or invalid
// leaves the OS default. Best-effort: the kernel may clamp the request
// (e.g. net.core.rmem_max), which is not an error.
func applyUDPBuffers(udp *net.UDPConn) {
	n, err := strconv.Atoi(os.Getenv("FLUX_UDP_BUFFER_BYTES"))
	if err != nil || n <= 0 {
		return
	}
	_ = udp.SetReadBuffer(n)
	_ = udp.SetWriteBuffer(n)
}

func directQUICConfig() *quic.Config {
	return quicConfig()
}

// DialDirect connects as the QUIC client to addr (host:port), authenticating the
// peer against peerFP and presenting cert.
func DialDirect(ctx context.Context, addr string, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	raddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("connect: direct dial %s: %w", addr, err)
	}
	udp, err := net.ListenUDP(udpNetwork(raddr), &net.UDPAddr{})
	if err != nil {
		return nil, fmt.Errorf("connect: direct dial %s: %w", addr, err)
	}
	applyUDPBuffers(udp)
	tr := &quic.Transport{Conn: newBatchConn(udp, udpBatchSize())}
	conn, err := tr.Dial(ctx, raddr, clientTLS(cert, peerFP), directQUICConfig())
	if err != nil {
		tr.Close()
		udp.Close()
		return nil, fmt.Errorf("connect: direct dial %s: %w", addr, err)
	}
	// The transport does not own the socket it was handed; release both with the conn.
	go func() { <-conn.Context().Done(); tr.Close(); udp.Close() }()
	return conn, nil
}

// udpNetwork picks "udp4" for IPv4 addresses so the socket is IPv4-only (which
// the batched datapath requires); otherwise the dual-stack "udp".
func udpNetwork(a *net.UDPAddr) string {
	if a.IP != nil && a.IP.To4() != nil {
		return "udp4"
	}
	return "udp"
}

// directListener is a quic.Listener plus the transport and UDP socket it runs on.
type directListener struct {
	*quic.Listener
	tr  *quic.Transport
	udp *net.UDPConn
}

// Close closes the listener, its transport, and its UDP socket.
func (l *directListener) Close() error {
	err := l.Listener.Close()
	l.tr.Close()
	l.udp.Close()
	return err
}

// listenDirectUDP binds udpAddr and starts a QUIC listener over a (possibly
// batched) UDP conn.
func listenDirectUDP(udpAddr string, cert tls.Certificate, peerFP string) (*directListener, error) {
	laddr, err := net.ResolveUDPAddr("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	udp, err := net.ListenUDP(udpNetwork(laddr), laddr)
	if err != nil {
		return nil, err
	}
	applyUDPBuffers(udp)
	tr := &quic.Transport{Conn: newBatchConn(udp, udpBatchSize())}
	ln, err := tr.Listen(serverTLS(cert, peerFP), directQUICConfig())
	if err != nil {
		tr.Close()
		udp.Close()
		return nil, err
	}
	return &directListener{Listener: ln, tr: tr, udp: udp}, nil
}

// ListenDirect listens on udpAddr (host:port) and accepts a single QUIC
// connection, pinning the client to peerFP and presenting cert.
func ListenDirect(ctx context.Context, udpAddr string, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	ln, err := listenDirectUDP(udpAddr, cert, peerFP)
	if err != nil {
		return nil, fmt.Errorf("connect: direct listen %s: %w", udpAddr, err)
	}
	conn, err := ln.Accept(ctx)
	if err != nil {
		ln.Close()
		return nil, fmt.Errorf("connect: direct accept: %w", err)
	}
	go func() { <-conn.Context().Done(); ln.Close() }()
	return conn, nil
}

// consecutivePorts parses base (host:port) into n addresses on consecutive
// ports starting at the base port, preserving caller order.
func consecutivePorts(base string, n int) ([]string, error) {
	host, portStr, err := net.SplitHostPort(base)
	if err != nil {
		return nil, fmt.Errorf("connect: parse addr %q: %w", base, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("connect: parse port %q: %w", portStr, err)
	}
	addrs := make([]string, n)
	for i := 0; i < n; i++ {
		addrs[i] = net.JoinHostPort(host, strconv.Itoa(port+i))
	}
	return addrs, nil
}

// closeConns tears down every non-nil conn (best-effort).
func closeConns(conns []*quic.Conn) {
	for _, c := range conns {
		if c != nil {
			c.CloseWithError(0, "")
		}
	}
}

// DialDirectMulti dials n QUIC connections as the client, one per consecutive
// UDP port starting at addr's base port, all pinning the same shared cert and
// peerFP. The returned conns are index-aligned with the ports (stable order).
// Every conn is torn down when ctx is done.
func DialDirectMulti(ctx context.Context, addr string, cert tls.Certificate, peerFP string, n int) ([]*quic.Conn, error) {
	if n < 1 {
		n = 1
	}
	addrs, err := consecutivePorts(addr, n)
	if err != nil {
		return nil, err
	}
	return DialDirectAddrs(ctx, addrs, cert, peerFP)
}

// DialDirectAddrs dials one QUIC connection per explicit host:port, all pinning
// the same shared cert and peerFP. Use it when the peer's public ports are not
// consecutive (e.g. NAT/port-mapping assigns them arbitrarily). The returned
// conns are index-aligned with addrs. Every conn is torn down when ctx is done.
func DialDirectAddrs(ctx context.Context, addrs []string, cert tls.Certificate, peerFP string) ([]*quic.Conn, error) {
	if len(addrs) == 0 {
		return nil, fmt.Errorf("connect: no direct addresses to dial")
	}
	conns := make([]*quic.Conn, len(addrs))
	for i, a := range addrs {
		c, derr := DialDirect(ctx, a, cert, peerFP)
		if derr != nil {
			closeConns(conns)
			return nil, fmt.Errorf("connect: dial conn %d of %d: %w", i, len(addrs), derr)
		}
		conns[i] = c
	}
	go func() { <-ctx.Done(); closeConns(conns) }()
	return conns, nil
}

// ListenDirectMulti binds n QUIC listeners on consecutive UDP ports starting at
// udpAddr's base port and accepts one connection on each, all pinning the same
// shared cert and peerFP. The returned conns are index-aligned with the ports
// (stable order). Every conn/listener is torn down when ctx is done.
func ListenDirectMulti(ctx context.Context, udpAddr string, cert tls.Certificate, peerFP string, n int) ([]*quic.Conn, error) {
	if n < 1 {
		n = 1
	}
	addrs, err := consecutivePorts(udpAddr, n)
	if err != nil {
		return nil, err
	}

	// Bind every listener up front so all ports are ready before the dialer
	// starts connecting (avoids an accept/dial ordering race across ports).
	lns := make([]*directListener, n)
	closeLns := func() {
		for _, ln := range lns {
			if ln != nil {
				ln.Close()
			}
		}
	}
	for i, a := range addrs {
		ln, lerr := listenDirectUDP(a, cert, peerFP)
		if lerr != nil {
			closeLns()
			return nil, fmt.Errorf("connect: direct listen %s: %w", a, lerr)
		}
		lns[i] = ln
	}

	conns := make([]*quic.Conn, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range lns {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, aerr := lns[i].Accept(ctx)
			if aerr != nil {
				errs[i] = aerr
				return
			}
			conns[i] = c
		}(i)
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			closeConns(conns)
			closeLns()
			return nil, fmt.Errorf("connect: direct accept conn %d of %d: %w", i, n, e)
		}
	}

	// A listener owns its UDP socket, so close it only after its conn ends.
	for i, c := range conns {
		ln := lns[i]
		go func(c *quic.Conn, ln *directListener) {
			<-c.Context().Done()
			ln.Close()
		}(c, ln)
	}
	go func() { <-ctx.Done(); closeConns(conns) }()
	return conns, nil
}
