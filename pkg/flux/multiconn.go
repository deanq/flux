package flux

import (
	"context"
	"io"
	"sync"
	"sync/atomic"

	"github.com/quic-go/quic-go"
)

// multiConn spreads data streams across N QUIC connections (each its own
// congestion window) while keeping the control stream on conns[0]. It satisfies
// both sendConn and recvConn; the unused direction's slice is nil.
type multiConn struct {
	conns []*quic.Conn
	rr    atomic.Uint64

	// test seam: in-memory implementations inject these instead of conns.
	send []sendConn
	recv []recvConn

	fanInOnce sync.Once
	in        chan dataResult
}

type dataResult struct {
	rc  io.ReadCloser
	err error
}

func (m *multiConn) sendPeers() []sendConn {
	if m.send != nil {
		return m.send
	}
	peers := make([]sendConn, len(m.conns))
	for i, c := range m.conns {
		peers[i] = quicConn{c}
	}
	return peers
}

func (m *multiConn) recvPeers() []recvConn {
	if m.recv != nil {
		return m.recv
	}
	peers := make([]recvConn, len(m.conns))
	for i, c := range m.conns {
		peers[i] = quicConn{c}
	}
	return peers
}

func (m *multiConn) openControl(ctx context.Context) (io.ReadWriteCloser, error) {
	return m.sendPeers()[0].openControl(ctx)
}

func (m *multiConn) openData(ctx context.Context) (io.WriteCloser, error) {
	peers := m.sendPeers()
	i := int(m.rr.Add(1)-1) % len(peers)
	return peers[i].openData(ctx)
}

func (m *multiConn) acceptControl(ctx context.Context) (io.ReadWriteCloser, error) {
	return m.recvPeers()[0].acceptControl(ctx)
}

// acceptData fans AcceptUniStream from every connection into one channel so the
// receiver drains data streams regardless of which connection carried them.
func (m *multiConn) acceptData(ctx context.Context) (io.ReadCloser, error) {
	m.startFanIn(ctx)
	select {
	case r := <-m.in:
		return r.rc, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// startFanIn launches one accept loop per connection, once. The loops use the
// ctx of the first acceptData call (the receiver's long-lived data context);
// connections the sender never used simply park in acceptData until it ends.
func (m *multiConn) startFanIn(ctx context.Context) {
	m.fanInOnce.Do(func() {
		m.in = make(chan dataResult)
		for _, p := range m.recvPeers() {
			go m.acceptLoop(ctx, p)
		}
	})
}

// acceptLoop forwards streams from one connection. Known behavior (fail-fast):
// a non-ctx AcceptUniStream error on ANY single connection is delivered on
// m.in and ends acceptance for the whole transfer; resume covers the restart.
func (m *multiConn) acceptLoop(ctx context.Context, p recvConn) {
	for {
		rc, err := p.acceptData(ctx)
		select {
		case m.in <- dataResult{rc: rc, err: err}:
		case <-ctx.Done():
			if rc != nil {
				rc.Close()
			}
			return
		}
		if err != nil {
			return
		}
	}
}
