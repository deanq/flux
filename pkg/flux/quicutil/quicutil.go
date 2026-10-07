// Package quicutil provides test helpers for establishing localhost QUIC
// connections with self-signed certificates. It is intended for Flux's own
// integration tests; SP2 supplies the real NAT-traversing connection.
package quicutil

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

const testALPN = "flux-test"

// Pair establishes a connected pair of QUIC connections over the loopback
// interface: server accepts, client dials. Both are closed via t.Cleanup.
func Pair(t *testing.T) (client, server *quic.Conn) {
	t.Helper()
	tlsConf, clientConf := tlsConfigs(t)

	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	tr := &quic.Transport{Conn: udpConn}
	ln, err := tr.Listen(tlsConf, &quic.Config{})
	if err != nil {
		t.Fatalf("listen quic: %v", err)
	}
	t.Cleanup(func() { ln.Close(); tr.Close(); udpConn.Close() })

	type accepted struct {
		conn *quic.Conn
		err  error
	}
	accCh := make(chan accepted, 1)
	go func() {
		c, err := ln.Accept(context.Background())
		accCh <- accepted{c, err}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err = quic.DialAddr(ctx, udpConn.LocalAddr().String(), clientConf, &quic.Config{})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	acc := <-accCh
	if acc.err != nil {
		t.Fatalf("accept: %v", acc.err)
	}
	server = acc.conn
	t.Cleanup(func() {
		client.CloseWithError(0, "")
		server.CloseWithError(0, "")
	})
	return client, server
}

func tlsConfigs(t *testing.T) (serverConf, clientConf *tls.Config) {
	t.Helper()
	cert := selfSignedCert(t)
	return &tls.Config{
			Certificates: []tls.Certificate{cert},
			NextProtos:   []string{testALPN},
		}, &tls.Config{
			InsecureSkipVerify: true, // test-only; SP2 pins the brokered fingerprint
			NextProtos:         []string{testALPN},
		}
}

func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("genkey: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "flux-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
