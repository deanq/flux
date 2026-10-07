package connect

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/flux"
	"github.com/runpod/flux/pkg/signalproto"
	"github.com/runpod/flux/pkg/signalserver"
)

type anyAccount struct{}

func (anyAccount) Validate(_ context.Context, _ string) (string, error) { return "acct", nil }

func startSignaling(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(signalserver.New(anyAccount{}).Handler())
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestConnectEstablishesAuthenticatedQUICAndTransfers(t *testing.T) {
	url := startSignaling(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	type result struct {
		conn *quic.Conn
		err  error
	}
	sndCh := make(chan result, 1)
	rcvCh := make(chan result, 1)
	go func() {
		c, err := Connect(ctx, Config{SignalURL: url, APIKey: "k1", Code: "room", Role: signalproto.RoleSender})
		sndCh <- result{c, err}
	}()
	go func() {
		c, err := Connect(ctx, Config{SignalURL: url, APIKey: "k2", Code: "room", Role: signalproto.RoleReceiver})
		rcvCh <- result{c, err}
	}()
	snd := <-sndCh
	rcv := <-rcvCh
	if snd.err != nil || rcv.err != nil {
		t.Fatalf("connect: sender err=%v receiver err=%v", snd.err, rcv.err)
	}
	defer snd.conn.CloseWithError(0, "")
	defer rcv.conn.CloseWithError(0, "")

	// Run a real transfer over the established connection.
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("flux!"), 2000) // 10 KB
	if err := os.WriteFile(filepath.Join(srcRoot, "payload.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()

	sSess := flux.NewSession(snd.conn)
	rSess := flux.NewSession(rcv.conn)
	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, []string{"payload.bin"})
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	if sSess.Err() != nil || rSess.Err() != nil {
		t.Fatalf("transfer: send err=%v recv err=%v", sSess.Err(), rSess.Err())
	}
	got, _ := os.ReadFile(filepath.Join(dest, "payload.bin"))
	if !bytes.Equal(got, content) {
		t.Errorf("payload mismatch: got %d bytes want %d", len(got), len(content))
	}
}

func TestVerifyPinnedRejectsWrongFingerprint(t *testing.T) {
	cert, _, err := genCert()
	if err != nil {
		t.Fatal(err)
	}
	der := cert.Certificate[0]
	good := sha256.Sum256(der)

	if err := verifyPinned(hex.EncodeToString(good[:]))([][]byte{der}, nil); err != nil {
		t.Errorf("matching fingerprint should verify: %v", err)
	}
	if err := verifyPinned("deadbeef")([][]byte{der}, nil); err == nil {
		t.Error("mismatched fingerprint must be rejected")
	}
	if err := verifyPinned("deadbeef")(nil, nil); err == nil {
		t.Error("missing certificate must be rejected")
	}
}

func TestConnectHonorsContextTimeout(t *testing.T) {
	url := startSignaling(t)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	// Only one peer joins → never pairs → Connect must give up on ctx.
	_, err := Connect(ctx, Config{SignalURL: url, APIKey: "k1", Code: "lonely", Role: signalproto.RoleSender})
	if err == nil {
		t.Fatal("expected error when no partner joins before timeout")
	}
}
