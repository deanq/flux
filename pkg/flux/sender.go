package flux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

const maxChunkRetries = 3

type sendFile struct {
	size int64
	file *os.File
}

// runSender builds a manifest for the given paths, negotiates with the receiver
// over the control stream, and pushes the needed chunks across cfg.streams
// parallel data streams. It runs to completion and returns the terminal error
// (nil on success). The caller owns progress and closes it.
func runSender(ctx context.Context, sc sendConn, root string, paths []string, cfg config, progress chan<- Progress) error {
	m, err := BuildManifest(root, paths, cfg.chunkSize)
	if err != nil {
		return err
	}

	ctrl, err := sc.openControl(ctx)
	if err != nil {
		return fmt.Errorf("flux: open control stream: %w", err)
	}
	defer ctrl.Close()

	if err := WriteControl(ctrl, m); err != nil {
		return err
	}

	msg, err := ReadControl(ctrl)
	if err != nil {
		return err
	}
	nl, ok := msg.(*NeedList)
	if !ok {
		return protoErr("sender", fmt.Errorf("expected need list, got %T", msg))
	}

	// Open source files referenced in the manifest.
	files := map[uint32]*sendFile{}
	var bytesTotal int64
	filesTotal := 0
	for _, e := range m.Files {
		if e.IsDir() {
			continue
		}
		filesTotal++
		bytesTotal += e.Size
		if e.Size == 0 {
			files[e.Index] = &sendFile{size: 0}
			continue
		}
		f, oerr := os.Open(filepath.Join(root, e.RelPath))
		if oerr != nil {
			return fmt.Errorf("flux: opening source %q: %w", e.RelPath, oerr)
		}
		defer f.Close()
		files[e.Index] = &sendFile{size: e.Size, file: f}
	}

	sched := newScheduler()
	sched.seed(*nl)

	totalNeeded := 0
	for _, fn := range nl.Files {
		totalNeeded += len(fn.Need)
	}

	var bytesMu sync.Mutex
	var bytesDone int64
	emit := func() {
		bytesMu.Lock()
		p := Progress{BytesDone: bytesDone, BytesTotal: bytesTotal, FilesTotal: filesTotal}
		bytesMu.Unlock()
		select {
		case progress <- p:
		default:
		}
	}

	if totalNeeded == 0 {
		return awaitAllDone(ctx, ctrl)
	}

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var attemptsMu sync.Mutex
	attempts := map[workItem]int{}

	// The first terminal event wins. A graceful (code-0) peer close means the
	// receiver already has everything and hung up cleanly: that is success, and
	// the cancellation-induced errors that follow must not turn it into failure.
	var termMu sync.Mutex
	var firstErr error
	terminated := false
	fail := func(e error) {
		termMu.Lock()
		if !terminated {
			terminated = true
			if !isGracefulClose(e) {
				firstErr = e
			}
		}
		termMu.Unlock()
		cancel()
		sched.abort()
	}

	worker := func() {
		var ds io.WriteCloser
		closeStream := func() {
			if ds != nil {
				ds.Close()
				ds = nil
			}
		}
		for {
			if wctx.Err() != nil {
				closeStream()
				return
			}
			item, ok := sched.next()
			if !ok {
				closeStream()
				return
			}
			sf := files[item.fileIndex]
			off, n := ChunkBounds(item.chunkIndex, sf.size, cfg.chunkSize)
			buf := make([]byte, n)
			if n > 0 {
				if _, rerr := sf.file.ReadAt(buf, off); rerr != nil && rerr != io.EOF {
					sched.requeue(item)
					fail(fmt.Errorf("flux: reading chunk %d: %w", item.chunkIndex, rerr))
					closeStream()
					return
				}
			}
			if ds == nil {
				d, oerr := sc.openData(wctx)
				if oerr != nil {
					sched.requeue(item)
					fail(fmt.Errorf("flux: open data stream: %w", oerr))
					return
				}
				ds = d
			}
			if werr := WriteFrame(ds, Frame{FileIndex: item.fileIndex, ChunkIndex: item.chunkIndex, Data: buf}); werr != nil {
				closeStream()
				if isGracefulClose(werr) {
					fail(werr)
					return
				} // drop the broken stream; a fresh one opens next loop
				attemptsMu.Lock()
				attempts[item]++
				tooMany := attempts[item] > maxChunkRetries
				attemptsMu.Unlock()
				sched.requeue(item)
				if tooMany {
					fail(fmt.Errorf("flux: writing chunk %d after %d retries: %w", item.chunkIndex, maxChunkRetries, werr))
					return
				}
				continue
			}
			sched.done()
			bytesMu.Lock()
			bytesDone += int64(n)
			bytesMu.Unlock()
			emit()
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < cfg.streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker()
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	return awaitAllDone(ctx, ctrl)
}

type readDeadliner interface {
	SetReadDeadline(time.Time) error
}

// isGracefulClose reports whether err is a QUIC application close with code 0,
// flux's "bye": the peer finished successfully and hung up. Receivers close
// with a non-zero code on failure, so code 0 is unambiguous.
func isGracefulClose(err error) bool {
	var appErr *quic.ApplicationError
	return errors.As(err, &appErr) && appErr.ErrorCode == 0
}

func awaitAllDone(ctx context.Context, ctrl io.ReadWriter) error {
	if d, ok := ctrl.(readDeadliner); ok {
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			select {
			case <-ctx.Done():
				d.SetReadDeadline(time.Now()) // unblock the pending read
			case <-stop:
			}
		}()
	}
	msg, err := ReadControl(ctrl)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isGracefulClose(err) {
			return nil // receiver finished and closed gracefully
		}
		return err
	}
	ad, ok := msg.(*AllDone)
	if !ok {
		return protoErr("sender", fmt.Errorf("expected all-done, got %T", msg))
	}
	if !ad.OK {
		return &TransferError{Op: "complete", Err: fmt.Errorf("receiver reported failure: %s", ad.Err)}
	}
	return nil
}
