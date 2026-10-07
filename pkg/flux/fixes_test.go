package flux

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/runpod/flux/pkg/flux/quicutil"
)

// Finding 1: a receiver that cancels must return promptly even when the sender
// is alive and keeping its data streams open (independent contexts, real QUIC).
func TestReceiverCancelDoesNotHangWithLiveSender(t *testing.T) {
	srcRoot := t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "big.bin"), bytes.Repeat([]byte("Y"), 400*64))
	dest := t.TempDir()

	client, server := quicutil.Pair(t)
	sSess := NewSession(client, WithChunkSize(64), WithStreams(2))
	rSess := NewSession(server, WithChunkSize(64), WithStreams(2))

	rctx, rcancel := context.WithCancel(context.Background())
	rprog, _ := rSess.Receive(rctx, dest)
	sSess.Send(context.Background(), srcRoot, []string{"big.bin"}) // independent ctx, left running

	closed := make(chan struct{})
	go func() {
		canceled := false
		for p := range rprog {
			if !canceled && p.BytesDone > 0 {
				rcancel()
				canceled = true
			}
		}
		close(closed)
	}()

	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("receiver hung after cancellation with a live sender")
	}
	if !errors.Is(rSess.Err(), context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", rSess.Err())
	}
}

// Finding 2: a resume whose source shrank must trim the stale tail of the old
// .part so the whole-file hash matches.
func TestResumeShrunkSourceTruncatesPart(t *testing.T) {
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("n"), 80) // new, smaller source: 5 chunks @16
	mustWrite(t, filepath.Join(srcRoot, "f.bin"), content)
	dest := t.TempDir()

	// Simulate a leftover .part from a larger (160-byte) prior transfer.
	if err := os.WriteFile(filepath.Join(dest, "f.bin.part"), bytes.Repeat([]byte("Z"), 160), 0o644); err != nil {
		t.Fatal(err)
	}
	// Resume record with a wrong hash (forces a full restart) and an empty bitmap.
	rec := &ResumeRecord{Version: ProtocolVersion, ChunkSize: 16, HashAlgo: "blake3",
		Files: []ResumeFile{{RelPath: "f.bin", Size: 80, Hash: bytes.Repeat([]byte{0xAB}, 32), Received: NewBitmap(5)}}}
	if err := rec.Save(dest); err != nil {
		t.Fatal(err)
	}

	_, sErr, rErr := runQUIC(t, srcRoot, []string{"f.bin"}, dest, WithChunkSize(16), WithStreams(2))
	if sErr != nil || rErr != nil {
		t.Fatalf("send err=%v recv err=%v", sErr, rErr)
	}
	got, _ := os.ReadFile(filepath.Join(dest, "f.bin"))
	if !bytes.Equal(got, content) {
		t.Errorf("final file should equal the shrunk source (%d bytes), got %d bytes", len(content), len(got))
	}
}

// Finding 3: a frame with an out-of-range chunk index is rejected, not counted.
func TestWriteChunkRejectsOutOfRange(t *testing.T) {
	dir := t.TempDir()
	rf := &recvFile{
		entry:     FileEntry{RelPath: "f", Size: 32, Hash: []byte{1}},
		received:  NewBitmap(2), // valid indices: 0,1
		finalPath: filepath.Join(dir, "f"),
		partPath:  filepath.Join(dir, "f.part"),
	}
	_, err := rf.writeChunk(5, []byte("data"), 16)
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProtocolError for out-of-range chunk, got %v", err)
	}
	if rf.received.Count() != 0 {
		t.Errorf("out-of-range chunk must not be recorded, count=%d", rf.received.Count())
	}
}
