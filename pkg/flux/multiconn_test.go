package flux

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// writeFile writes content to root/name.
func writeFile(t *testing.T, root, name string, content []byte) {
	t.Helper()
	mustWrite(t, filepath.Join(root, name), content)
}

func assertFileEqual(t *testing.T, dir, name string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s mismatch: want %d bytes, got %d bytes", name, len(want), len(got))
	}
}

// runSessionPair drives a Session pair through a full transfer. (Named
// runSessionPair because runPair already exists for the conn-level tests.)
func runSessionPair(t *testing.T, ctx context.Context, s, r *Session, root string, paths []string, dest string) {
	t.Helper()
	rprog, err := r.Receive(ctx, dest)
	if err != nil {
		t.Fatal(err)
	}
	sprog, err := s.Send(ctx, root, paths)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	if s.Err() != nil || r.Err() != nil {
		t.Fatalf("transfer: send=%v recv=%v", s.Err(), r.Err())
	}
}

func TestMultiConnStripesAndReassembles(t *testing.T) {
	const n = 4
	sConns, rConns := newMemTransportMesh(n)

	s := &Session{cfg: defaultConfig()}
	r := &Session{cfg: defaultConfig()}
	s.send = &multiConn{send: sConns}
	r.recv = &multiConn{recv: rConns}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	root := t.TempDir()
	content := bytes.Repeat([]byte("stripe-me!"), 50000) // ~500 KB → many chunks
	writeFile(t, root, "big.bin", content)
	dest := t.TempDir()

	runSessionPair(t, ctx, s, r, root, []string{"big.bin"}, dest)
	assertFileEqual(t, dest, "big.bin", content)
}

func TestMultiConnReceiverToleratesFewerSenderConns(t *testing.T) {
	// Sender uses 2 conns, receiver has 4. Data arrives only on the 2 live
	// conns; the idle fan-in goroutines park on ctx.
	sConns, rConns := newMemTransportMeshAsym(2, 4)
	s := &Session{cfg: defaultConfig(), send: &multiConn{send: sConns}}
	r := &Session{cfg: defaultConfig(), recv: &multiConn{recv: rConns}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	content := bytes.Repeat([]byte("asym"), 40000)
	writeFile(t, root, "a.bin", content)
	dest := t.TempDir()
	runSessionPair(t, ctx, s, r, root, []string{"a.bin"}, dest)
	assertFileEqual(t, dest, "a.bin", content)
}
