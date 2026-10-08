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
	"os"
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

// quicConfig returns a QUIC config tuned for high bandwidth-delay-product WAN
// paths: the default receive windows (a few MB) throttle a single connection to
// window/RTT, which at ~100ms RTT caps throughput to single-digit MiB/s. Large
// auto-tuned windows let one connection fill a fat long-haul link.
func quicConfig() *quic.Config {
	return &quic.Config{
		KeepAlivePeriod:                15 * time.Second,
		InitialStreamReceiveWindow:     4 << 20,   // 4 MiB
		MaxStreamReceiveWindow:         64 << 20,  // 64 MiB
		InitialConnectionReceiveWindow: 8 << 20,   // 8 MiB
		MaxConnectionReceiveWindow:     256 << 20, // 256 MiB
	}
}

func directQUICConfig() *quic.Config {
	return quicConfig()
}

// DialDirect connects as the QUIC client to addr (host:port), authenticating the
// peer against peerFP and presenting cert.
func DialDirect(ctx context.Context, addr string, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	conn, err := quic.DialAddr(ctx, addr, clientTLS(cert, peerFP), directQUICConfig())
	if err != nil {
		return nil, fmt.Errorf("connect: direct dial %s: %w", addr, err)
	}
	return conn, nil
}

// ListenDirect listens on udpAddr (host:port) and accepts a single QUIC
// connection, pinning the client to peerFP and presenting cert.
func ListenDirect(ctx context.Context, udpAddr string, cert tls.Certificate, peerFP string) (*quic.Conn, error) {
	ln, err := quic.ListenAddr(udpAddr, serverTLS(cert, peerFP), directQUICConfig())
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
