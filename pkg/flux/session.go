package flux

import (
	"context"
	"io"
	"sync"

	"github.com/quic-go/quic-go"
)

// Session runs one transfer over an established QUIC connection. Callers obtain
// the connection elsewhere (SP2: signaling + NAT traversal) and inject it here.
type Session struct {
	cfg  config
	send sendConn
	recv recvConn

	mu  sync.Mutex
	err error
}

// NewSession wraps an established QUIC connection.
func NewSession(conn *quic.Conn, opts ...Option) *Session {
	return NewSessionMulti([]*quic.Conn{conn}, opts...)
}

// NewSessionMulti wraps N established QUIC connections; data streams are striped
// across them for N independent congestion windows. One connection reproduces
// the single-connection behavior exactly.
func NewSessionMulti(conns []*quic.Conn, opts ...Option) *Session {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	mc := &multiConn{conns: conns}
	return &Session{cfg: cfg, send: mc, recv: mc}
}

// Send transfers the given paths (resolved relative to root) to the peer. It
// returns immediately with a progress channel that closes when the transfer
// ends; call Err afterward for the terminal error.
func (s *Session) Send(ctx context.Context, root string, paths []string) (<-chan Progress, error) {
	ch := make(chan Progress, 256)
	go func() {
		defer close(ch)
		s.setErr(runSender(ctx, s.send, root, paths, s.cfg, ch))
	}()
	return ch, nil
}

// Receive accepts a transfer into dest, resuming any partial state found there.
// It returns immediately with a progress channel that closes when the transfer
// ends; call Err afterward for the terminal error.
func (s *Session) Receive(ctx context.Context, dest string) (<-chan Progress, error) {
	ch := make(chan Progress, 256)
	go func() {
		defer close(ch)
		s.setErr(runReceiver(ctx, s.recv, dest, s.cfg, ch))
	}()
	return ch, nil
}

// Err returns the terminal error of the transfer, valid once the progress
// channel has closed. It is nil on success.
func (s *Session) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Session) setErr(err error) {
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
}

// quicConn adapts *quic.Conn to the sendConn/recvConn seams.
type quicConn struct{ c *quic.Conn }

func (q quicConn) openControl(ctx context.Context) (io.ReadWriteCloser, error) {
	return q.c.OpenStreamSync(ctx)
}
func (q quicConn) openData(ctx context.Context) (io.WriteCloser, error) {
	return q.c.OpenUniStreamSync(ctx)
}
func (q quicConn) acceptControl(ctx context.Context) (io.ReadWriteCloser, error) {
	return q.c.AcceptStream(ctx)
}
func (q quicConn) acceptData(ctx context.Context) (io.ReadCloser, error) {
	rs, err := q.c.AcceptUniStream(ctx)
	if err != nil {
		return nil, err
	}
	return recvStream{rs}, nil
}

// recvStream adapts a *quic.ReceiveStream (which has no Close) to io.ReadCloser;
// Close cancels the read so a parked reader unblocks on teardown.
type recvStream struct{ rs *quic.ReceiveStream }

func (r recvStream) Read(p []byte) (int, error) { return r.rs.Read(p) }
func (r recvStream) Close() error {
	r.rs.CancelRead(0)
	return nil
}
