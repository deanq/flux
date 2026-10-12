package flux

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// smallChunk makes test files span many chunks (default is 4 MiB, which would
// make each test file a single chunk and a single data stream).
const smallChunk = 16 << 10

// countingSend wraps a sendConn and counts data streams opened through it.
type countingSend struct {
	sendConn
	opened atomic.Int64
}

func (c *countingSend) openData(ctx context.Context) (io.WriteCloser, error) {
	c.opened.Add(1)
	return c.sendConn.openData(ctx)
}

func wrapCounting(conns []sendConn) ([]sendConn, []*countingSend) {
	wrapped := make([]sendConn, len(conns))
	counters := make([]*countingSend, len(conns))
	for i, c := range conns {
		counters[i] = &countingSend{sendConn: c}
		wrapped[i] = counters[i]
	}
	return wrapped, counters
}

func cfgSmallChunks() config {
	cfg := defaultConfig()
	WithChunkSize(smallChunk)(&cfg)
	return cfg
}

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
	sMesh, rConns := newMemTransportMesh(n)
	sConns, counters := wrapCounting(sMesh)

	s := &Session{cfg: cfgSmallChunks()}
	r := &Session{cfg: cfgSmallChunks()}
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
	for i, c := range counters {
		if c.opened.Load() == 0 {
			t.Errorf("connection %d opened no data streams; striping not distributing", i)
		}
	}
}

func TestMultiConnReceiverToleratesFewerSenderConns(t *testing.T) {
	// Sender uses 2 conns, receiver has 4. Data arrives only on the 2 live
	// conns; the idle fan-in goroutines park on ctx.
	sMesh, rConns := newMemTransportMeshAsym(2, 4)
	sConns, counters := wrapCounting(sMesh)
	s := &Session{cfg: cfgSmallChunks(), send: &multiConn{send: sConns}}
	r := &Session{cfg: cfgSmallChunks(), recv: &multiConn{recv: rConns}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	content := bytes.Repeat([]byte("asym"), 40000)
	writeFile(t, root, "a.bin", content)
	dest := t.TempDir()
	runSessionPair(t, ctx, s, r, root, []string{"a.bin"}, dest)
	assertFileEqual(t, dest, "a.bin", content)
	for i, c := range counters {
		if c.opened.Load() == 0 {
			t.Errorf("sender connection %d opened no data streams", i)
		}
	}
	if len(counters) != 2 {
		t.Fatalf("expected 2 sender conns, got %d", len(counters))
	}
}

// openData called concurrently must split exactly evenly across connections.
func TestMultiConnOpenDataRoundRobinConcurrent(t *testing.T) {
	const n, perConn = 4, 2
	sMesh, _ := newMemTransportMesh(n)
	sConns, counters := wrapCounting(sMesh)
	m := &multiConn{send: sConns}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < n*perConn; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.openData(ctx); err != nil {
				t.Errorf("openData: %v", err)
			}
		}()
	}
	wg.Wait()
	for i, c := range counters {
		if got := c.opened.Load(); got != perConn {
			t.Errorf("connection %d opened %d streams, want %d", i, got, perConn)
		}
	}
}
