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
	"time"

	"github.com/runpod/flux/pkg/flux/quicutil"
)

// runQUIC runs a full Send/Receive over a real localhost QUIC pair and returns
// the peak cumulative bytes the sender reported (how much it actually pushed).
func runQUIC(t *testing.T, srcRoot string, paths []string, dest string, opts ...Option) (sentBytes int64, sendErr, recvErr error) {
	t.Helper()
	client, server := quicutil.Pair(t)
	sSess := NewSession(client, opts...)
	rSess := NewSession(server, opts...)
	ctx := context.Background()

	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, paths)

	var maxSend int64
	sendDone := make(chan struct{})
	go func() {
		for p := range sprog {
			if p.BytesDone > maxSend {
				maxSend = p.BytesDone
			}
		}
		close(sendDone)
	}()
	for range rprog {
	}
	<-sendDone
	return maxSend, sSess.Err(), rSess.Err()
}

func TestQUICRoundTrip(t *testing.T) {
	srcRoot := buildTree(t)
	dest := t.TempDir()
	_, sErr, rErr := runQUIC(t, srcRoot, []string{"src"}, dest, WithChunkSize(64), WithStreams(4))
	if sErr != nil || rErr != nil {
		t.Fatalf("send err=%v recv err=%v", sErr, rErr)
	}
	assertTreeEqual(t, srcRoot, dest, "src")
	if _, err := os.Stat(resumePath(dest)); !os.IsNotExist(err) {
		t.Errorf("resume record should be deleted on success, stat err=%v", err)
	}
}

// prepopulate writes a partial .part for relPath holding the first haveChunks
// chunks of real data and a resume record. If badHash is true the record stores
// a wrong whole-file hash (simulating a changed source → full restart).
func prepopulate(t *testing.T, srcRoot, relPath, dest string, chunkSize int64, haveChunks uint64, badHash bool) {
	t.Helper()
	m, err := BuildManifest(srcRoot, []string{relPath}, chunkSize)
	if err != nil {
		t.Fatal(err)
	}
	var entry FileEntry
	for _, e := range m.Files {
		if !e.IsDir() {
			entry = e
		}
	}
	src, err := os.ReadFile(filepath.Join(srcRoot, relPath))
	if err != nil {
		t.Fatal(err)
	}
	finalPath := filepath.Join(dest, relPath)
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		t.Fatal(err)
	}
	bm := NewBitmap(ChunkCount(entry.Size, chunkSize))
	pf, err := os.OpenFile(finalPath+".part", os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < haveChunks; i++ {
		off, n := ChunkBounds(i, entry.Size, chunkSize)
		if _, err := pf.WriteAt(src[off:off+n], off); err != nil {
			t.Fatal(err)
		}
		bm.Set(i)
	}
	pf.Close()

	hash := entry.Hash
	if badHash {
		hash = bytes.Repeat([]byte{0xAB}, len(entry.Hash))
	}
	rec := &ResumeRecord{Version: ProtocolVersion, ChunkSize: chunkSize, HashAlgo: "blake3",
		Files: []ResumeFile{{RelPath: relPath, Size: entry.Size, Hash: hash, Received: bm}}}
	if err := rec.Save(dest); err != nil {
		t.Fatal(err)
	}
}

func TestQUICResumeOnlySendsMissing(t *testing.T) {
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("0123456789abcdef"), 10) // 160 bytes
	mustWrite(t, filepath.Join(srcRoot, "big.bin"), content)
	dest := t.TempDir()
	// 160 bytes / 16-byte chunks = 10 chunks; pre-seed 5.
	prepopulate(t, srcRoot, "big.bin", dest, 16, 5, false)

	sent, sErr, rErr := runQUIC(t, srcRoot, []string{"big.bin"}, dest, WithChunkSize(16), WithStreams(2))
	if sErr != nil || rErr != nil {
		t.Fatalf("send err=%v recv err=%v", sErr, rErr)
	}
	got, _ := os.ReadFile(filepath.Join(dest, "big.bin"))
	if !bytes.Equal(got, content) {
		t.Errorf("content mismatch after resume")
	}
	// Only the 5 missing chunks (80 bytes) should have been sent.
	if sent == 0 || sent >= int64(len(content)) {
		t.Errorf("expected partial resend (<%d bytes), sender pushed %d", len(content), sent)
	}
}

func TestQUICResumeSourceChangedRestartsFile(t *testing.T) {
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("0123456789abcdef"), 10) // 160 bytes
	mustWrite(t, filepath.Join(srcRoot, "big.bin"), content)
	dest := t.TempDir()
	// Pre-seed 5 chunks but record a wrong hash → the file must fully restart.
	prepopulate(t, srcRoot, "big.bin", dest, 16, 5, true)

	sent, sErr, rErr := runQUIC(t, srcRoot, []string{"big.bin"}, dest, WithChunkSize(16), WithStreams(2))
	if sErr != nil || rErr != nil {
		t.Fatalf("send err=%v recv err=%v", sErr, rErr)
	}
	got, _ := os.ReadFile(filepath.Join(dest, "big.bin"))
	if !bytes.Equal(got, content) {
		t.Errorf("content mismatch after restart")
	}
	if sent < int64(len(content)) {
		t.Errorf("expected full resend (>=%d bytes), sender pushed %d", len(content), sent)
	}
}

// corruptConn flips a byte in the first data-payload write, simulating wire
// corruption so the receiver's CRC check must reject the frame.
type corruptConn struct {
	sendConn
	mu   sync.Mutex
	done bool
}

type corruptWriter struct {
	io.WriteCloser
	c *corruptConn
}

func (w *corruptWriter) Write(p []byte) (int, error) {
	w.c.mu.Lock()
	corrupt := !w.c.done && len(p) > 0 && len(p) != frameHeaderSize
	if corrupt {
		w.c.done = true
	}
	w.c.mu.Unlock()
	if corrupt {
		q := append([]byte(nil), p...)
		q[0] ^= 0xFF
		return w.WriteCloser.Write(q)
	}
	return w.WriteCloser.Write(p)
}

func (c *corruptConn) openData(ctx context.Context) (io.WriteCloser, error) {
	w, err := c.sendConn.openData(ctx)
	if err != nil {
		return nil, err
	}
	return &corruptWriter{WriteCloser: w, c: c}, nil
}

func TestReceiverRejectsCorruptFrame(t *testing.T) {
	srcRoot := t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "f.txt"), []byte("hello")) // 1 chunk at size 16
	dest := t.TempDir()
	send, recv := newMemTransportPair()
	_, rErr := runPair(t, &corruptConn{sendConn: send}, recv, srcRoot, []string{"f.txt"}, dest, WithChunkSize(16), WithStreams(1))
	var pe *ProtocolError
	if !errors.As(rErr, &pe) {
		t.Fatalf("expected *ProtocolError from corrupt frame, got %v", rErr)
	}
}

// slowConn delays each data write so a transfer can be cancelled mid-flight.
type slowConn struct {
	sendConn
}

type slowWriter struct{ io.WriteCloser }

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(2 * time.Millisecond)
	return w.WriteCloser.Write(p)
}

func (c *slowConn) openData(ctx context.Context) (io.WriteCloser, error) {
	w, err := c.sendConn.openData(ctx)
	if err != nil {
		return nil, err
	}
	return &slowWriter{WriteCloser: w}, nil
}

func TestReceiverCancelMidTransferLeavesResume(t *testing.T) {
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("X"), 64*16) // 64 chunks at size 16
	mustWrite(t, filepath.Join(srcRoot, "big.bin"), content)
	dest := t.TempDir()

	send, recv := newMemTransportPair()
	cfg := defaultConfig()
	WithChunkSize(16)(&cfg)
	WithStreams(1)(&cfg)

	ctx, cancel := context.WithCancel(context.Background())
	rprog := make(chan Progress, 256)
	sprog := make(chan Progress, 256)
	var recvErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); recvErr = runReceiver(ctx, recv, dest, cfg, rprog); close(rprog) }()
	go func() {
		defer wg.Done()
		runSender(ctx, &slowConn{sendConn: send}, srcRoot, []string{"big.bin"}, cfg, sprog)
		close(sprog)
	}()
	go func() {
		for range sprog {
		}
	}()

	completed := false
	for p := range rprog {
		if p.BytesDone >= p.BytesTotal && p.BytesTotal > 0 {
			completed = true
			break
		}
		if p.BytesDone > 0 {
			cancel()
			break
		}
	}
	cancel()
	for range rprog {
	}
	wg.Wait()

	if completed {
		t.Skip("transfer completed before cancellation could take effect")
	}
	if !errors.Is(recvErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", recvErr)
	}
	if _, err := os.Stat(resumePath(dest)); err != nil {
		t.Errorf("resume record should exist after cancel: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, "big.bin")); !os.IsNotExist(err) {
		t.Errorf("final file must not be promoted on cancel")
	}
	rec, err := LoadResume(dest)
	if err != nil || rec == nil || len(rec.Files) != 1 {
		t.Fatalf("bad resume record: %v %+v", err, rec)
	}
	if c := rec.Files[0].Received.Count(); c == 0 || c >= 64 {
		t.Errorf("expected partial progress (0<count<64), got %d", c)
	}
}
