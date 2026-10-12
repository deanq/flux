// Package relay implements a DERP-like datagram relay. Both peers of a room
// connect OUTBOUND over WebSocket (which NAT/DNAT always permits) and the
// server forwards opaque, already-encrypted frames between them. The relay
// never decodes payloads and holds no key material; QUIC/TLS stays end-to-end.
//
// Wire framing: each binary WebSocket message is connID (2 bytes big-endian)
// followed by the payload. The server forwards the whole frame unchanged; the
// receiving client demuxes on connID. Text messages are control only:
// "ready" (server -> client, join accepted) and "error: <reason>".
package relay

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/runpod/flux/pkg/runpodauth"
	"github.com/runpod/flux/pkg/signalproto"
)

const (
	msgReady       = "ready"
	msgErrorPrefix = "error: "

	// maxFrameBytes bounds one relayed frame (2-byte connID + datagram).
	maxFrameBytes = 64 * 1024
	// sendQueueLen bounds per-peer buffered frames; overflow is dropped,
	// which is safe because the layer above (QUIC) retransmits.
	sendQueueLen = 256
	// sessionLimit bounds one relay session's lifetime.
	sessionLimit = 2 * time.Hour
	// pingInterval/pingTimeout detect a dead or flapped transport in seconds
	// instead of waiting for TCP keepalive.
	pingInterval = 10 * time.Second
	pingTimeout  = 5 * time.Second
)

// Server pairs same-account peers into code-keyed rooms and forwards frames.
type Server struct {
	validator runpodauth.Validator

	mu    sync.Mutex
	rooms map[string]*room
}

type room struct {
	peers map[signalproto.Role]*peer
}

type peer struct {
	role signalproto.Role

	mu     sync.Mutex
	send   chan []byte
	closed bool
}

// New returns a Server that authenticates peers with the given validator.
func New(v runpodauth.Validator) *Server {
	return &Server{validator: v, rooms: map[string]*room{}}
}

// Handler returns the HTTP handler serving the relay WebSocket.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/relay", s.serve)
	mux.HandleFunc("/", s.serve)
	return mux
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(maxFrameBytes)
	// Background-derived contexts only: coder/websocket closes the conn when a
	// ctx passed to Read/Write is canceled, so no per-op cancels.
	ctx, cancel := context.WithTimeout(r.Context(), sessionLimit)
	defer cancel()
	defer conn.Close(websocket.StatusNormalClosure, "")

	apiKey := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	accountID, err := s.validator.Validate(ctx, apiKey)
	if err != nil {
		writeControl(ctx, conn, msgErrorPrefix+"authentication failed")
		return
	}

	role := signalproto.Role(r.URL.Query().Get("role"))
	code := r.URL.Query().Get("code")
	if code == "" || (role != signalproto.RoleSender && role != signalproto.RoleReceiver) {
		writeControl(ctx, conn, msgErrorPrefix+"missing code or invalid role")
		return
	}

	self := &peer{role: role, send: make(chan []byte, sendQueueLen)}
	roomKey := accountID + "\x00" + code
	if reason := s.join(roomKey, self); reason != "" {
		writeControl(ctx, conn, msgErrorPrefix+reason)
		return
	}
	defer s.leave(roomKey, self)

	if err := conn.Write(ctx, websocket.MessageText, []byte(msgReady)); err != nil {
		return
	}

	go func() {
		defer cancel() // writer failure or dead peer ends the session
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case b, ok := <-self.send:
				if !ok {
					return
				}
				if err := conn.Write(ctx, websocket.MessageBinary, b); err != nil {
					return
				}
			case <-ticker.C:
				if err := ping(conn); err != nil {
					return
				}
			}
		}
	}()

	for {
		typ, b, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageBinary {
			continue
		}
		if partner := s.partner(roomKey, self); partner != nil {
			partner.enqueue(b)
		}
	}
}

// join adds self to a room, returning an error reason (empty on success).
func (s *Server) join(key string, self *peer) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[key]
	if rm == nil {
		rm = &room{peers: map[signalproto.Role]*peer{}}
		s.rooms[key] = rm
	}
	if _, exists := rm.peers[self.role]; exists {
		return "role already taken"
	}
	rm.peers[self.role] = self
	return ""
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

// enqueue never blocks: a full or closed peer drops the frame.
func (p *peer) enqueue(frame []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	select {
	case p.send <- frame:
	default:
	}
}

func (p *peer) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	close(p.send)
}

func writeControl(ctx context.Context, conn *websocket.Conn, msg string) {
	_ = conn.Write(ctx, websocket.MessageText, []byte(msg))
}

// ping sends a keepalive ping and waits for the pong. The timeout context is
// scoped to Ping only; a failed ping means the transport is dead and the
// caller closes the session.
func ping(conn *websocket.Conn) error {
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	return conn.Ping(ctx)
}
