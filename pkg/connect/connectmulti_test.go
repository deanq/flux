package connect

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/flux"
	"github.com/runpod/flux/pkg/relay"
	"github.com/runpod/flux/pkg/signalproto"
)

// smallChunk makes a modest payload span many chunks, so striping has to
// distribute work across every connection.
const multiChunk = 16 << 10

func startRelayServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(relay.New(anyAccount{}).Handler())
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// driveTransfer runs a full flux transfer from cli → srv and asserts the file
// arrives byte-identical.
func driveTransfer(t *testing.T, ctx context.Context, cli, srv []*quic.Conn, content []byte) {
	t.Helper()
	srcRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcRoot, "blob.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()

	sSess := flux.NewSessionMulti(cli, flux.WithChunkSize(multiChunk))
	rSess := flux.NewSessionMulti(srv, flux.WithChunkSize(multiChunk))
	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, []string{"blob.bin"})
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	if sSess.Err() != nil || rSess.Err() != nil {
		t.Fatalf("transfer: send=%v recv=%v", sSess.Err(), rSess.Err())
	}
	got, _ := os.ReadFile(filepath.Join(dest, "blob.bin"))
	if !bytes.Equal(got, content) {
		t.Fatalf("content mismatch: got %d bytes want %d", len(got), len(content))
	}
}

func TestDirectMultiTransfers(t *testing.T) {
	const n = 3
	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := "127.0.0.1:39100"
	srvCh := make(chan []*quic.Conn, 1)
	go func() {
		c, _ := ListenDirectMulti(ctx, base, cert, fp, n)
		srvCh <- c
	}()
	time.Sleep(150 * time.Millisecond) // let the N listeners bind

	cli, err := DialDirectMulti(ctx, base, cert, fp, n)
	if err != nil {
		t.Fatalf("dial multi: %v", err)
	}
	srv := <-srvCh
	if len(cli) != n || len(srv) != n {
		t.Fatalf("want %d conns each, got cli=%d srv=%d", n, len(cli), len(srv))
	}

	// ~1 MiB over 16 KiB chunks → ~64 chunks striped across the 3 conns.
	content := bytes.Repeat([]byte("direct-multi!"), 80000)
	driveTransfer(t, ctx, cli, srv, content)
}

func TestConnectMultiCompletesOverRelayOnly(t *testing.T) {
	sigURL := startSignaling(t)
	relayURL := startRelayServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const n = 3
	// No STUN: the background direct probe can never validate a path, so the
	// whole transfer is forced onto the relay floor. This is the Runpod case.
	sndCfg := Config{SignalURL: sigURL, RelayURL: relayURL, APIKey: "k1", Code: "room", Role: signalproto.RoleSender, Conns: n}
	rcvCfg := Config{SignalURL: sigURL, RelayURL: relayURL, APIKey: "k2", Code: "room", Role: signalproto.RoleReceiver, Conns: n}

	type result struct {
		conns []*quic.Conn
		err   error
	}
	sndCh := make(chan result, 1)
	rcvCh := make(chan result, 1)
	go func() { c, err := ConnectMulti(ctx, sndCfg, n); sndCh <- result{c, err} }()
	go func() { c, err := ConnectMulti(ctx, rcvCfg, n); rcvCh <- result{c, err} }()
	snd := <-sndCh
	rcv := <-rcvCh
	if snd.err != nil || rcv.err != nil {
		t.Fatalf("ConnectMulti: sender=%v receiver=%v", snd.err, rcv.err)
	}
	if len(snd.conns) != n || len(rcv.conns) != n {
		t.Fatalf("want %d conns each, got sender=%d receiver=%d", n, len(snd.conns), len(rcv.conns))
	}
	defer func() {
		for _, c := range snd.conns {
			c.CloseWithError(0, "")
		}
		for _, c := range rcv.conns {
			c.CloseWithError(0, "")
		}
	}()

	// Modest payload, small chunks → many chunks striped over the relay-backed conns.
	content := bytes.Repeat([]byte("relay-floor!"), 40000) // ~480 KiB
	driveTransfer(t, ctx, snd.conns, rcv.conns, content)
}
