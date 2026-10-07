package signalserver

import (
	"sync"
	"testing"

	"github.com/runpod/flux/pkg/signalproto"
)

func newTestPeer() *peer {
	return &peer{role: signalproto.RoleSender, send: make(chan []byte, 16)}
}

func TestEnqueueAfterCloseDoesNotPanic(t *testing.T) {
	p := newTestPeer()
	p.close()
	// Must not panic (send on a closed channel) nor block.
	p.enqueue(signalproto.Candidate{SDP: "x"})
}

func TestCloseIsIdempotent(t *testing.T) {
	p := newTestPeer()
	p.close()
	p.close() // second close must be a no-op, not a panic
}

func TestConcurrentEnqueueAndCloseRaceFree(t *testing.T) {
	// Reproduces the leave()/enqueue() hazard: a partner enqueues while the
	// peer's handler tears down. Must be panic- and race-free (run with -race).
	for i := 0; i < 50; i++ {
		p := newTestPeer()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				p.enqueue(signalproto.Candidate{SDP: "c"})
			}
		}()
		go func() {
			defer wg.Done()
			p.close()
		}()
		wg.Wait()
	}
}
