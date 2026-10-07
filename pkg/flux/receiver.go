package flux

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"lukechampine.com/blake3"
)

// recvFile tracks one file's on-disk receive state. All field access is guarded
// by mu because chunks for a file may arrive on different data streams.
type recvFile struct {
	entry     FileEntry
	received  *Bitmap
	finalPath string
	partPath  string

	mu        sync.Mutex
	f         *os.File
	finalized bool
}

func (rf *recvFile) writeChunk(idx uint64, data []byte, chunkSize int64) (wrote int, err error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.received.Get(idx) {
		return 0, nil // duplicate; already have it
	}
	if rf.f == nil {
		f, oerr := os.OpenFile(rf.partPath, os.O_RDWR|os.O_CREATE, 0o644)
		if oerr != nil {
			return 0, fmt.Errorf("flux: opening %q: %w", rf.partPath, oerr)
		}
		rf.f = f
	}
	if _, werr := rf.f.WriteAt(data, int64(idx)*chunkSize); werr != nil {
		return 0, fmt.Errorf("flux: writing chunk %d of %q: %w", idx, rf.finalPath, werr)
	}
	rf.received.Set(idx)
	return len(data), nil
}

func (rf *recvFile) complete() bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.received.Complete()
}

// finalize verifies the whole-file hash and atomically promotes .part → final.
// It is idempotent.
func (rf *recvFile) finalize() error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.finalized {
		return nil
	}
	if rf.f != nil {
		rf.f.Close()
		rf.f = nil
	}
	if rf.entry.Size == 0 {
		if err := os.WriteFile(rf.finalPath, nil, 0o644); err != nil {
			return fmt.Errorf("flux: creating empty %q: %w", rf.finalPath, err)
		}
	} else {
		sum, err := hashFileAt(rf.partPath)
		if err != nil {
			return err
		}
		if string(sum) != string(rf.entry.Hash) {
			return &TransferError{File: rf.entry.RelPath, Op: "verify", Err: fmt.Errorf("whole-file hash mismatch")}
		}
		if err := os.Rename(rf.partPath, rf.finalPath); err != nil {
			return fmt.Errorf("flux: promoting %q: %w", rf.finalPath, err)
		}
	}
	rf.finalized = true
	return nil
}

// TransferError is a typed, actionable transfer failure.
type TransferError struct {
	File string
	Op   string
	Err  error
}

func (e *TransferError) Error() string {
	return fmt.Sprintf("flux: transfer error (%s %q): %v", e.Op, e.File, e.Err)
}
func (e *TransferError) Unwrap() error { return e.Err }

func hashFileAt(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("flux: hashing %q: %w", path, err)
	}
	defer f.Close()
	h := blake3.New(32, nil)
	if _, err := io.Copy(h, f); err != nil {
		return nil, fmt.Errorf("flux: hashing %q: %w", path, err)
	}
	return h.Sum(nil), nil
}

// runReceiver accepts the control stream, negotiates the manifest, resumes any
// partial state, receives chunks over data streams, verifies and promotes
// files, and reports progress. It runs to completion and returns the terminal
// error (nil on success). The caller owns progress and closes it.
func runReceiver(ctx context.Context, rc recvConn, dest string, cfg config, progress chan<- Progress) error {
	ctrl, err := rc.acceptControl(ctx)
	if err != nil {
		return fmt.Errorf("flux: accept control stream: %w", err)
	}
	defer ctrl.Close()

	msg, err := ReadControl(ctrl)
	if err != nil {
		return err
	}
	m, ok := msg.(*Manifest)
	if !ok {
		return protoErr("receiver", fmt.Errorf("expected manifest, got %T", msg))
	}

	resumeDir := cfg.resumeDir
	if resumeDir == "" {
		resumeDir = dest
	}
	if err := os.MkdirAll(resumeDir, 0o755); err != nil {
		return fmt.Errorf("flux: creating resume dir: %w", err)
	}

	prev, err := LoadResume(resumeDir)
	if err != nil {
		return err
	}
	if prev == nil {
		prev = &ResumeRecord{}
	}
	rec := prev.Reconcile(*m)
	if err := rec.Save(resumeDir); err != nil {
		return err
	}
	recByPath := map[string]*ResumeFile{}
	for i := range rec.Files {
		recByPath[rec.Files[i].RelPath] = &rec.Files[i]
	}

	// Create directories first so file parents exist.
	for _, e := range m.Files {
		if e.IsDir() {
			if err := os.MkdirAll(filepath.Join(dest, e.RelPath), 0o755); err != nil {
				return fmt.Errorf("flux: creating dir %q: %w", e.RelPath, err)
			}
		}
	}

	files := map[uint32]*recvFile{}
	var bytesTotal int64
	filesTotal := 0
	// stMu guards the live counters below once reader goroutines start.
	var stMu sync.Mutex
	pending := 0 // non-dir files not yet finalized
	received := 0
	var bytesDone int64

	for _, e := range m.Files {
		if e.IsDir() {
			continue
		}
		filesTotal++
		bytesTotal += e.Size
		finalPath := filepath.Join(dest, e.RelPath)
		if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
			return fmt.Errorf("flux: creating parent of %q: %w", e.RelPath, err)
		}
		rf := &recvFile{
			entry:     e,
			received:  recByPath[e.RelPath].Received,
			finalPath: finalPath,
			partPath:  finalPath + ".part",
		}
		files[e.Index] = rf
		pending++
	}

	// Bytes already present from a prior run.
	for _, rf := range files {
		bytesDone += int64(rf.received.Count()) * m.ChunkSize
		if bytesDone > bytesTotal {
			bytesDone = bytesTotal
		}
	}

	// Build the need list and finalize anything already complete.
	var nl NeedList
	totalNeeded := 0
	for _, e := range m.Files {
		if e.IsDir() {
			continue
		}
		rf := files[e.Index]
		need := NeededChunks(rf.received, ChunkCount(e.Size, m.ChunkSize))
		nl.Files = append(nl.Files, FileNeed{Index: e.Index, Need: need})
		totalNeeded += len(need)
		if rf.complete() {
			if err := rf.finalize(); err != nil {
				return err
			}
			pending--
		}
	}

	if err := WriteControl(ctrl, nl); err != nil {
		return err
	}

	emit := func() {
		stMu.Lock()
		p := Progress{BytesDone: bytesDone, BytesTotal: bytesTotal, FilesTotal: filesTotal, FilesDone: filesTotal - pending}
		stMu.Unlock()
		select {
		case progress <- p:
		default:
		}
	}
	emit()

	// Fast path: nothing to receive.
	if totalNeeded == 0 && pending == 0 {
		return finishReceiver(ctrl, resumeDir, rec)
	}

	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	var doneOnce sync.Once
	signalDone := func() { doneOnce.Do(func() { close(done) }) }

	errCh := make(chan error, cfg.streams+2)
	var wg sync.WaitGroup

	readLoop := func(ds io.Reader) error {
		for {
			f, rerr := ReadFrame(ds)
			if rerr == io.EOF {
				return nil
			}
			if rerr != nil {
				return rerr
			}
			rf := files[f.FileIndex]
			if rf == nil {
				return protoErr("receiver", fmt.Errorf("frame for unknown file index %d", f.FileIndex))
			}
			n, werr := rf.writeChunk(f.ChunkIndex, f.Data, m.ChunkSize)
			if werr != nil {
				return werr
			}
			if n == 0 {
				continue // duplicate
			}
			var justFinalized bool
			if rf.complete() {
				if ferr := rf.finalize(); ferr != nil {
					return ferr
				}
				justFinalized = true
			}
			stMu.Lock()
			received++
			bytesDone += int64(n)
			if justFinalized {
				pending--
			}
			allDone := received >= totalNeeded
			stMu.Unlock()
			emit()
			if allDone {
				signalDone()
			}
		}
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			ds, aerr := rc.acceptData(rctx)
			if aerr != nil {
				return
			}
			wg.Add(1)
			go func(ds io.Reader) {
				defer wg.Done()
				if c, ok := ds.(io.Closer); ok {
					defer c.Close()
				}
				if err := readLoop(ds); err != nil {
					errCh <- err
					signalDone()
				}
			}(ds)
		}
	}()

	select {
	case <-done:
	case <-ctx.Done():
		cancel()
		wg.Wait()
		_ = rec.Save(resumeDir) // persist progress for a later resume
		return ctx.Err()
	}

	cancel()
	wg.Wait()

	select {
	case ferr := <-errCh:
		_ = rec.Save(resumeDir)
		return ferr
	default:
	}

	return finishReceiver(ctrl, resumeDir, rec)
}

func finishReceiver(ctrl io.ReadWriter, resumeDir string, rec *ResumeRecord) error {
	if err := WriteControl(ctrl, AllDone{OK: true}); err != nil {
		return err
	}
	return rec.Delete(resumeDir)
}
