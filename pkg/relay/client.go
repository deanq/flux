package relay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/runpod/flux/pkg/signalproto"
)

const (
	connIDLen = 2
	// pathQueueLen bounds per-path inbound packets; overflow is dropped.
	pathQueueLen = 256
)

// Client is one relay WebSocket shared by every Path.
type Client struct {
	conn *websocket.Conn
	send chan []byte // outbound frames; owned by writeLoop

	mu     sync.Mutex
	paths  map[uint16]*relayPath
	closed bool
	done   chan struct{}
}

// Dial connects to the relay, authenticates, joins the room, and waits for the
// server's ready ack. It returns an error if auth or the room join is rejected.
func Dial(ctx context.Context, relayURL, apiKey, code string, role signalproto.Role) (*Client, error) {
	u, err := url.Parse(relayURL)
	if err != nil {
		return nil, fmt.Errorf("relay: parse url %q: %w", relayURL, err)
	}
	q := u.Query()
	q.Set("code", code)
	q.Set("role", string(role))
	u.RawQuery = q.Encode()

	conn, _, err := websocket.Dial(ctx, u.String(), &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + apiKey}},
	})
	if err != nil {
		return nil, fmt.Errorf("relay: dial %s: %w", relayURL, err)
	}
	conn.SetReadLimit(maxFrameBytes)

	typ, b, err := conn.Read(ctx)
	if err != nil {
		conn.CloseNow()
		return nil, fmt.Errorf("relay: waiting for ready: %w", err)
	}
	if typ != websocket.MessageText || string(b) != msgReady {
		conn.CloseNow()
		reason := strings.TrimPrefix(string(b), msgErrorPrefix)
		return nil, fmt.Errorf("relay: join rejected: %s", reason)
	}

	c := &Client{conn: conn, paths: map[uint16]*relayPath{}, done: make(chan struct{}), send: make(chan []byte, sendQueueLen)}
	go c.readPump()
	go c.writeLoop()
	return c, nil
}

// Path returns the packet path for one connection ID, creating it on first use.
func (c *Client) Path(connID uint16) net.PacketConn {
	return c.path(connID)
}

func (c *Client) path(connID uint16) *relayPath {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p, ok := c.paths[connID]; ok {
		return p
	}
	p := &relayPath{
		client:   c,
		id:       connID,
		in:       make(chan []byte, pathQueueLen),
		readWake: make(chan struct{}),
	}
	c.paths[connID] = p
	return p
}

// Close tears down the WebSocket and unblocks every path.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.done)
	c.mu.Unlock()
	return c.conn.Close(websocket.StatusNormalClosure, "")
}

// writeLoop is the only goroutine that writes to the WebSocket, so a stuck
// write can never block WriteTo callers. Any write/ping error closes the
// Client. No per-write context timeout: canceling a Read/Write ctx makes
// coder/websocket close the whole conn.
func (c *Client) writeLoop() {
	defer func() { _ = c.Close() }()
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case frame := <-c.send:
			if err := c.conn.Write(context.Background(), websocket.MessageBinary, frame); err != nil {
				return
			}
		case <-ticker.C:
			if err := ping(c.conn); err != nil {
				return
			}
		case <-c.done:
			return
		}
	}
}

func (c *Client) readPump() {
	defer func() { _ = c.Close() }()
	for {
		typ, b, err := c.conn.Read(context.Background())
		if err != nil {
			return
		}
		if typ != websocket.MessageBinary || len(b) < connIDLen {
			continue
		}
		p := c.path(binary.BigEndian.Uint16(b))
		select {
		case p.in <- b[connIDLen:]:
		default: // path queue full: drop; QUIC retransmits
		}
	}
}

// dummyAddr is the stable remote address QUIC sees for every relay path.
type dummyAddr struct{}

func (dummyAddr) Network() string { return "flux-relay" }
func (dummyAddr) String() string  { return "relay" }

var errClosed = errors.New("relay: client closed")

type timeoutError struct{}

func (timeoutError) Error() string   { return "relay: i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// relayPath is a net.PacketConn bound to one connID on a shared Client.
type relayPath struct {
	client *Client
	id     uint16
	in     chan []byte

	mu       sync.Mutex
	deadline time.Time
	readWake chan struct{} // closed and replaced when the deadline changes
}

func (p *relayPath) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		p.mu.Lock()
		deadline, wake := p.deadline, p.readWake
		p.mu.Unlock()

		var timer <-chan time.Time
		var t *time.Timer
		if !deadline.IsZero() {
			d := time.Until(deadline)
			if d <= 0 {
				return 0, nil, timeoutError{}
			}
			t = time.NewTimer(d)
			timer = t.C
		}

		select {
		case pkt := <-p.in:
			stopTimer(t)
			return copy(b, pkt), dummyAddr{}, nil
		case <-timer:
			return 0, nil, timeoutError{}
		case <-wake: // deadline changed; re-evaluate
			stopTimer(t)
		case <-p.client.done:
			stopTimer(t)
			return 0, nil, errClosed
		}
	}
}

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

func (p *relayPath) WriteTo(b []byte, _ net.Addr) (int, error) {
	if len(b)+connIDLen > maxFrameBytes {
		return 0, fmt.Errorf("relay: datagram of %d bytes exceeds frame limit", len(b))
	}
	select {
	case <-p.client.done:
		return 0, errClosed
	default:
	}
	frame := make([]byte, connIDLen+len(b))
	binary.BigEndian.PutUint16(frame, p.id)
	copy(frame[connIDLen:], b)
	// Non-blocking, UDP-like: a full queue drops the datagram (QUIC retransmits).
	select {
	case p.client.send <- frame:
	default:
	}
	return len(b), nil
}

// Close is a no-op: paths share the Client's socket, which Client.Close owns.
func (p *relayPath) Close() error        { return nil }
func (p *relayPath) LocalAddr() net.Addr { return dummyAddr{} }

func (p *relayPath) SetDeadline(t time.Time) error { return p.SetReadDeadline(t) }

// SetWriteDeadline is accepted and ignored: WriteTo never blocks (it enqueues
// or drops), so there is nothing to bound.
func (p *relayPath) SetWriteDeadline(time.Time) error { return nil }

func (p *relayPath) SetReadDeadline(t time.Time) error {
	p.mu.Lock()
	p.deadline = t
	close(p.readWake)
	p.readWake = make(chan struct{})
	p.mu.Unlock()
	return nil
}
