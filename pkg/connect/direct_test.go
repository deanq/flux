package connect

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/flux"
)

// Direct dial/listen over loopback with a shared cert must establish a working,
// mutually-authenticated QUIC connection that carries a real Flux transfer.
func TestDirectConnectTransfers(t *testing.T) {
	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	type res struct {
		conn *quic.Conn
		err  error
	}
	addr := "127.0.0.1:38999"
	srvCh := make(chan res, 1)
	go func() { c, err := ListenDirect(ctx, addr, cert, fp); srvCh <- res{c, err} }()
	time.Sleep(100 * time.Millisecond) // let the listener bind

	cli, derr := DialDirect(ctx, addr, cert, fp)
	if derr != nil {
		t.Fatalf("dial: %v", derr)
	}
	srv := <-srvCh
	if srv.err != nil {
		t.Fatalf("listen/accept: %v", srv.err)
	}
	defer cli.CloseWithError(0, "")
	defer srv.conn.CloseWithError(0, "")

	// Transfer a file across the direct connection.
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("direct!"), 3000)
	if err := os.WriteFile(filepath.Join(srcRoot, "f.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	sSess := flux.NewSession(cli)
	rSess := flux.NewSession(srv.conn)
	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, []string{"f.bin"})
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	if sSess.Err() != nil || rSess.Err() != nil {
		t.Fatalf("transfer: send=%v recv=%v", sSess.Err(), rSess.Err())
	}
	got, _ := os.ReadFile(filepath.Join(dest, "f.bin"))
	if !bytes.Equal(got, content) {
		t.Errorf("content mismatch over direct connection")
	}
}

func TestFingerprintOfMatchesGenerated(t *testing.T) {
	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}
	if FingerprintOf(cert) != fp {
		t.Errorf("FingerprintOf=%s want %s", FingerprintOf(cert), fp)
	}
}
