package flux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestSchedulerSeedNextRequeueAbort(t *testing.T) {
	s := newScheduler()
	s.seed(NeedList{Files: []FileNeed{{Index: 0, Need: []uint64{0, 1}}}})
	i1, ok := s.next()
	if !ok {
		t.Fatal("expected item")
	}
	s.requeue(i1) // put it back
	got := map[uint64]bool{}
	for {
		it, ok := s.next()
		if !ok {
			break
		}
		got[it.chunkIndex] = true
		s.done()
	}
	if !got[0] || !got[1] {
		t.Fatalf("expected both chunks delivered, got %v", got)
	}
}

func TestSchedulerAbortWakesWorkers(t *testing.T) {
	s := newScheduler()
	// no seed yet; a worker blocks in next(); abort must wake it.
	done := make(chan bool, 1)
	go func() {
		_, ok := s.next()
		done <- ok
	}()
	s.abort()
	if <-done {
		t.Fatal("next should return false after abort")
	}
}

// buildTree writes a representative source tree and returns its root.
func buildTree(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	mustWrite(t, filepath.Join(root, "src", "empty.txt"), nil)
	mustWrite(t, filepath.Join(root, "src", "small.txt"), []byte("hello"))
	big := bytes.Repeat([]byte("0123456789"), 50) // 500 bytes → many 16B chunks
	mustWrite(t, filepath.Join(root, "src", "nested", "big.bin"), big)
	if err := os.MkdirAll(filepath.Join(root, "src", "emptydir"), 0o755); err != nil {
		t.Fatal(err)
	}
	return root
}

func assertTreeEqual(t *testing.T, srcRoot, dstRoot, sub string) {
	t.Helper()
	srcBase := filepath.Join(srcRoot, sub)
	err := filepath.Walk(srcBase, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(srcRoot, path)
		dpath := filepath.Join(dstRoot, rel)
		dinfo, derr := os.Stat(dpath)
		if derr != nil {
			t.Errorf("missing in dest: %s (%v)", rel, derr)
			return nil
		}
		if info.IsDir() {
			if !dinfo.IsDir() {
				t.Errorf("%s should be a directory in dest", rel)
			}
			return nil
		}
		want, _ := os.ReadFile(path)
		got, _ := os.ReadFile(dpath)
		if !bytes.Equal(want, got) {
			t.Errorf("content mismatch for %s: want %d bytes, got %d bytes", rel, len(want), len(got))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func runPair(t *testing.T, sc sendConn, rc recvConn, srcRoot string, paths []string, dest string, opts ...Option) (sendErr, recvErr error) {
	t.Helper()
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	ctx := context.Background()
	sprog := make(chan Progress, 256)
	rprog := make(chan Progress, 256)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); recvErr = runReceiver(ctx, rc, dest, cfg, rprog); close(rprog) }()
	go func() { defer wg.Done(); sendErr = runSender(ctx, sc, srcRoot, paths, cfg, sprog); close(sprog) }()
	// drain
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	wg.Wait()
	return sendErr, recvErr
}

func TestSenderReceiverRoundTrip(t *testing.T) {
	srcRoot := buildTree(t)
	dest := t.TempDir()
	send, recv := newMemTransportPair()
	sErr, rErr := runPair(t, send, recv, srcRoot, []string{"src"}, dest, WithChunkSize(16), WithStreams(4))
	if sErr != nil || rErr != nil {
		t.Fatalf("send err=%v recv err=%v", sErr, rErr)
	}
	assertTreeEqual(t, srcRoot, dest, "src")
	// resume record should be gone on success
	if _, err := os.Stat(resumePath(dest)); !os.IsNotExist(err) {
		t.Errorf("resume record should be deleted, stat err=%v", err)
	}
}

// failOnceConn wraps a sendConn and makes the first data stream fail its first
// write, exercising the requeue path.
type failOnceConn struct {
	sendConn
	mu          sync.Mutex
	firstOpened bool
}

type failOnceWriter struct {
	io.WriteCloser
	failed bool
}

func (w *failOnceWriter) Write(p []byte) (int, error) {
	if !w.failed {
		w.failed = true
		return 0, errors.New("injected write failure")
	}
	return w.WriteCloser.Write(p)
}

func (c *failOnceConn) openData(ctx context.Context) (io.WriteCloser, error) {
	w, err := c.sendConn.openData(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	fail := !c.firstOpened
	c.firstOpened = true
	c.mu.Unlock()
	if fail {
		return &failOnceWriter{WriteCloser: w}, nil
	}
	return w, nil
}

func TestSenderRequeueOnWriteError(t *testing.T) {
	srcRoot := buildTree(t)
	dest := t.TempDir()
	send, recv := newMemTransportPair()
	sErr, rErr := runPair(t, &failOnceConn{sendConn: send}, recv, srcRoot, []string{"src"}, dest, WithChunkSize(16), WithStreams(1))
	if sErr != nil || rErr != nil {
		t.Fatalf("send err=%v recv err=%v", sErr, rErr)
	}
	assertTreeEqual(t, srcRoot, dest, "src")
}
