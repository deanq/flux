// Package signalserver implements the Flux signaling server: it authenticates
// peers by their Runpod API key, pairs same-account peers into code-keyed
// rooms, brokers their QUIC cert fingerprints, and relays ICE candidates.
package signalserver

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/runpod/flux/pkg/runpodauth"
	"github.com/runpod/flux/pkg/signalproto"
)

var errNotHello = errors.New("signalserver: first message was not a hello")

// Server pairs and relays between Flux peers.
type Server struct {
	validator runpodauth.Validator

	mu    sync.Mutex
	rooms map[string]*room
}

type peer struct {
	role        signalproto.Role
	fingerprint string
	ufrag       string
	pwd         string

	mu     sync.Mutex
	send   chan []byte
	closed bool
}

func (p *peer) paired() signalproto.Paired {
	return signalproto.Paired{Fingerprint: p.fingerprint, Ufrag: p.ufrag, Pwd: p.pwd}
}

type room struct {
	peers map[signalproto.Role]*peer
}

// New returns a Server that authenticates peers with the given validator.
func New(v runpodauth.Validator) *Server {
	return &Server{validator: v, rooms: map[string]*room{}}
}

// Handler returns the HTTP handler serving the signaling WebSocket.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.serveWS)
	mux.HandleFunc("/", s.serveWS) // accept root too for convenience
	return mux
}

func (s *Server) serveWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	// A single transfer handshake should not run forever.
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	defer conn.Close(websocket.StatusNormalClosure, "")

	apiKey := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	accountID, err := s.validator.Validate(ctx, apiKey)
	if err != nil {
		writeMsg(ctx, conn, signalproto.Error{Reason: "authentication failed"})
		return
	}

	hello, err := readHello(ctx, conn)
	if err != nil {
		writeMsg(ctx, conn, signalproto.Error{Reason: "expected hello"})
		return
	}

	self := &peer{role: hello.Role, fingerprint: hello.Fingerprint, ufrag: hello.Ufrag, pwd: hello.Pwd, send: make(chan []byte, 16)}
	roomKey := accountID + "\x00" + hello.Code

	other, errReason := s.join(roomKey, self)
	if errReason != "" {
		writeMsg(ctx, conn, signalproto.Error{Reason: errReason})
		return
	}
	defer s.leave(roomKey, self)

	// Writer pump.
	go func() {
		for b := range self.send {
			if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
				return
			}
		}
	}()

	// If the partner is already present, broker fingerprints both ways now.
	if other != nil {
		self.enqueue(other.paired())
		other.enqueue(self.paired())
	}

	// Relay loop: forward candidates/ready to the current partner.
	for {
		_, b, err := conn.Read(ctx)
		if err != nil {
			return // connection closed or broken
		}
		msg, derr := signalproto.Decode(b)
		if derr != nil {
			continue // skip an unknown/undecodable frame rather than drop the peer
		}
		partner := s.partner(roomKey, self)
		if partner == nil {
			continue
		}
		switch msg.(type) {
		case signalproto.Candidate, signalproto.Ready:
			partner.enqueue(msg)
		}
	}
}

// join adds self to a room. It returns the already-present partner (if any) and
// an error reason string (empty on success).
func (s *Server) join(key string, self *peer) (*peer, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[key]
	if rm == nil {
		rm = &room{peers: map[signalproto.Role]*peer{}}
		s.rooms[key] = rm
	}
	if len(rm.peers) >= 2 {
		return nil, "room full"
	}
	if _, exists := rm.peers[self.role]; exists {
		return nil, "role already taken"
	}
	var other *peer
	for _, p := range rm.peers {
		other = p
	}
	rm.peers[self.role] = self
	return other, ""
}

func (s *Server) partner(key string, self *peer) *peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[key]
	if rm == nil {
		return nil
	}
	for role, p := range rm.peers {
		if role != self.role {
			return p
		}
	}
	return nil
}

func (s *Server) leave(key string, self *peer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	self.close()
	rm := s.rooms[key]
	if rm == nil {
		return
	}
	if rm.peers[self.role] == self {
		delete(rm.peers, self.role)
	}
	if len(rm.peers) == 0 {
		delete(s.rooms, key)
	}
}

func (p *peer) enqueue(msg any) {
	b, err := signalproto.Encode(msg)
	if err != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return // partner already left; nothing to deliver to
	}
	select {
	case p.send <- b:
	default: // drop if the peer's buffer is full; it will retry/gather again
	}
}

// close stops the peer's writer pump. It is idempotent and safe to race with
// enqueue: both take p.mu, so a send never hits a closed channel.
func (p *peer) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	close(p.send)
}

func readHello(ctx context.Context, conn *websocket.Conn) (signalproto.Hello, error) {
	msg, err := readMsg(ctx, conn)
	if err != nil {
		return signalproto.Hello{}, err
	}
	h, ok := msg.(signalproto.Hello)
	if !ok {
		return signalproto.Hello{}, errNotHello
	}
	return h, nil
}

func readMsg(ctx context.Context, conn *websocket.Conn) (any, error) {
	_, b, err := conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	return signalproto.Decode(b)
}

// writeMsg writes on the handler's connection-scoped context. We never derive a
// shorter per-write context: coder/websocket closes the connection when a
// context passed to Read/Write is canceled, so a per-op timeout's deferred
// cancel would tear down a healthy connection.
func writeMsg(ctx context.Context, conn *websocket.Conn, msg any) {
	b, err := signalproto.Encode(msg)
	if err != nil {
		return
	}
	_ = conn.Write(ctx, websocket.MessageText, b)
}
