package connect

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// switchReadBuf bounds a single datagram read from an underlying path; it
	// exceeds any QUIC packet we send (path MTU is ~1.2-1.5 KiB).
	switchReadBuf = 4096
	// switchInboxDepth is how many datagrams may queue between path readers
	// and QUIC's read loop before readers apply backpressure.
	switchInboxDepth = 256
)

// switchPath is one candidate transport. Paths are point-to-point: the address
// passed to WriteTo is the virtual remote and must be ignored by the path.
type switchPath struct {
	pc       net.PacketConn
	isDirect bool
	lastRead atomic.Int64 // unix nanos of last datagram received, via switchConn.now
}

type switchDatagram struct {
	data []byte
	path *switchPath
}

// switchConn is a net.PacketConn for QUIC that starts on a relay path (the
// floor) and can atomically swap its write path to a direct one, reverting to
// relay when the direct path goes silent. ReadFrom merges every registered
// path into one stream and always reports the same virtual remote, so QUIC
// never observes an address change and never triggers path migration.
type switchConn struct {
	remote net.Addr
	relay  *switchPath
	active atomic.Pointer[switchPath]
	now    func() time.Time // injectable for deterministic silence tests

	inbox chan switchDatagram
	done  chan struct{}
	once  sync.Once

	mu     sync.Mutex
	paths  []*switchPath
	direct *switchPath

	deadlineMu   sync.Mutex
	readDeadline time.Time
	deadlineWake chan struct{} // closed and replaced whenever the read deadline changes
}

var _ net.PacketConn = (*switchConn)(nil)

// newSwitchConn returns a switchConn that is immediately active on relay.
// remote is the stable virtual peer address QUIC will see.
func newSwitchConn(relay net.PacketConn, remote net.Addr) *switchConn {
	s := &switchConn{
		remote:       remote,
		now:          time.Now,
		inbox:        make(chan switchDatagram, switchInboxDepth),
		done:         make(chan struct{}),
		deadlineWake: make(chan struct{}),
	}
	s.relay = &switchPath{pc: relay}
	s.active.Store(s.relay)
	s.register(s.relay)
	return s
}

func (s *switchConn) register(p *switchPath) {
	p.lastRead.Store(s.now().UnixNano())
	s.mu.Lock()
	s.paths = append(s.paths, p)
	s.mu.Unlock()
	go s.readLoop(p)
}

// addDirect registers a candidate direct path and starts reading from it. The
// path stays passive (reads only) until promote is called. A second call
// replaces the candidate; the previous one keeps being read until Close.
func (s *switchConn) addDirect(direct net.PacketConn) {
	p := &switchPath{pc: direct, isDirect: true}
	s.mu.Lock()
	s.direct = p
	s.mu.Unlock()
	s.register(p)
}

// promote swaps the active write path to the direct path. No-op without one.
func (s *switchConn) promote() {
	s.mu.Lock()
	d := s.direct
	s.mu.Unlock()
	if d == nil {
		return
	}
	d.lastRead.Store(s.now().UnixNano()) // start the silence window at promotion
	s.active.Store(d)
}

// revertOnSilence swaps back to relay if the active path is direct and has
// received nothing for at least d. It reports whether it reverted. Callers
// drive it from a ticker (see watchSilence) or directly in tests.
func (s *switchConn) revertOnSilence(d time.Duration) bool {
	cur := s.active.Load()
	if !cur.isDirect {
		return false
	}
	idle := s.now().Sub(time.Unix(0, cur.lastRead.Load()))
	if idle < d {
		return false
	}
	return s.active.CompareAndSwap(cur, s.relay)
}

// watchSilence calls revertOnSilence(d) every d/2 until the conn is closed.
func (s *switchConn) watchSilence(d time.Duration) {
	t := time.NewTicker(d / 2)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
			s.revertOnSilence(d)
		}
	}
}

// onDirect reports whether the active write path is the direct one.
func (s *switchConn) onDirect() bool { return s.active.Load().isDirect }

func (s *switchConn) readLoop(p *switchPath) {
	buf := make([]byte, switchReadBuf)
	for {
		n, _, err := p.pc.ReadFrom(buf)
		if err != nil {
			select {
			case <-s.done:
				return
			default:
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			return // path is dead; the others keep serving
		}
		p.lastRead.Store(s.now().UnixNano())
		select {
		case s.inbox <- switchDatagram{data: append([]byte(nil), buf[:n]...), path: p}:
		case <-s.done:
			return
		}
	}
}

// ReadFrom returns the next datagram from any live path. The source address is
// always the virtual remote, never the underlying path's address.
func (s *switchConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		s.deadlineMu.Lock()
		deadline, wake := s.readDeadline, s.deadlineWake
		s.deadlineMu.Unlock()

		var timeout <-chan time.Time
		if !deadline.IsZero() {
			d := time.Until(deadline)
			if d <= 0 {
				return 0, nil, errDeadline{}
			}
			t := time.NewTimer(d)
			timeout = t.C
			defer t.Stop()
		}
		select {
		case dg := <-s.inbox:
			return copy(b, dg.data), s.remote, nil
		case <-timeout:
			return 0, nil, errDeadline{}
		case <-wake:
			// deadline changed; re-evaluate
		case <-s.done:
			return 0, nil, net.ErrClosed
		}
	}
}

// WriteTo writes to the currently active path. addr is ignored.
func (s *switchConn) WriteTo(b []byte, _ net.Addr) (int, error) {
	select {
	case <-s.done:
		return 0, net.ErrClosed
	default:
	}
	return s.active.Load().pc.WriteTo(b, s.remote)
}

// Close closes every registered path.
func (s *switchConn) Close() error {
	var first error
	s.once.Do(func() {
		close(s.done)
		s.mu.Lock()
		paths := append([]*switchPath(nil), s.paths...)
		s.mu.Unlock()
		for _, p := range paths {
			if err := p.pc.Close(); err != nil && first == nil {
				first = err
			}
		}
	})
	return first
}

// LocalAddr reports the relay path's local address (stable for the conn's life).
func (s *switchConn) LocalAddr() net.Addr { return s.relay.pc.LocalAddr() }

func (s *switchConn) SetDeadline(t time.Time) error {
	_ = s.SetReadDeadline(t)
	return s.SetWriteDeadline(t)
}

func (s *switchConn) SetReadDeadline(t time.Time) error {
	s.deadlineMu.Lock()
	s.readDeadline = t
	close(s.deadlineWake)
	s.deadlineWake = make(chan struct{})
	s.deadlineMu.Unlock()
	return nil
}

func (s *switchConn) SetWriteDeadline(t time.Time) error {
	s.deadlineMu.Lock()
	s.deadlineMu.Unlock()
	s.mu.Lock()
	paths := append([]*switchPath(nil), s.paths...)
	s.mu.Unlock()
	for _, p := range paths {
		_ = p.pc.SetWriteDeadline(t)
	}
	return nil
}

// errDeadline satisfies net.Error with Timeout()==true, matching os.ErrDeadlineExceeded semantics.
type errDeadline struct{}

func (errDeadline) Error() string   { return "switchconn: read deadline exceeded" }
func (errDeadline) Timeout() bool   { return true }
func (errDeadline) Temporary() bool { return true }
