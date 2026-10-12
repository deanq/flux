package flux

import (
	"context"
	"io"
	"net"
)

// sendConn is the sender's view of an established connection: it opens the
// control stream (bidirectional) and the data streams (sender→receiver).
type sendConn interface {
	openControl(ctx context.Context) (io.ReadWriteCloser, error)
	openData(ctx context.Context) (io.WriteCloser, error)
}

// recvConn is the receiver's view: it accepts the control stream and the data
// streams the sender opens.
type recvConn interface {
	acceptControl(ctx context.Context) (io.ReadWriteCloser, error)
	// acceptData returns an io.ReadCloser whose Close must unblock any reader
	// parked in Read (for QUIC, via CancelRead), so the receiver can tear down
	// cleanly on cancellation without waiting for the sender.
	acceptData(ctx context.Context) (io.ReadCloser, error)
}

// memPeer is an in-memory transport endpoint used in tests. A stream opened on
// one peer is accepted on the other. Control must be opened before any data
// stream so it is first in the (FIFO) accept queue, mirroring QUIC's separate
// bidi/uni accept queues.
type memPeer struct {
	out chan net.Conn // the other peer's incoming queue
	in  chan net.Conn // this peer's incoming queue
}

func newMemTransportPair() (*memPeer, *memPeer) {
	aIn := make(chan net.Conn, 256)
	bIn := make(chan net.Conn, 256)
	return &memPeer{out: bIn, in: aIn}, &memPeer{out: aIn, in: bIn}
}

func (p *memPeer) open(ctx context.Context) (net.Conn, error) {
	near, far := net.Pipe()
	select {
	case p.out <- far:
		return near, nil
	case <-ctx.Done():
		near.Close()
		far.Close()
		return nil, ctx.Err()
	}
}

func (p *memPeer) accept(ctx context.Context) (net.Conn, error) {
	select {
	case c := <-p.in:
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *memPeer) openControl(ctx context.Context) (io.ReadWriteCloser, error) { return p.open(ctx) }
func (p *memPeer) openData(ctx context.Context) (io.WriteCloser, error)        { return p.open(ctx) }
func (p *memPeer) acceptControl(ctx context.Context) (io.ReadWriteCloser, error) {
	return p.accept(ctx)
}
func (p *memPeer) acceptData(ctx context.Context) (io.ReadCloser, error) { return p.accept(ctx) }

// newMemTransportMesh builds n connected in-memory peer pairs, returning the
// sender-side and receiver-side views index-aligned (pair i links sConns[i] to
// rConns[i]). Used to test multiConn striping.
func newMemTransportMesh(n int) ([]sendConn, []recvConn) {
	return newMemTransportMeshAsym(n, n)
}

// newMemTransportMeshAsym is like newMemTransportMesh but the sender uses only
// ns connections while the receiver listens on nr (ns <= nr); the extra
// receiver peers never see data, modelling an N-mismatch.
func newMemTransportMeshAsym(ns, nr int) ([]sendConn, []recvConn) {
	pairs := max(ns, nr)
	sConns := make([]sendConn, 0, ns)
	rConns := make([]recvConn, 0, nr)
	for i := 0; i < pairs; i++ {
		s, r := newMemTransportPair()
		if i < ns {
			sConns = append(sConns, s)
		}
		if i < nr {
			rConns = append(rConns, r)
		}
	}
	return sConns, rConns
}
