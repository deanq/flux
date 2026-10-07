// Package signalproto defines the message types exchanged between Flux peers
// and the signaling server, and their JSON envelope codec.
package signalproto

import (
	"encoding/json"
	"fmt"
)

// Role identifies which side of a transfer a peer is.
type Role string

const (
	RoleSender   Role = "sender"
	RoleReceiver Role = "receiver"
)

// Hello is the first message a peer sends: the transfer code, its role, and its
// own QUIC cert fingerprint (to be brokered to the other peer). The API key
// travels in the Authorization header, not in this message.
type Hello struct {
	Code        string `json:"code"`
	Role        Role   `json:"role"`
	Fingerprint string `json:"fingerprint"`
	Ufrag       string `json:"ufrag"` // ICE local username fragment
	Pwd         string `json:"pwd"`   // ICE local password
}

// Paired tells a peer its partner has joined, carrying the partner's cert
// fingerprint (for TLS pinning) and ICE credentials (for the agent handshake).
type Paired struct {
	Fingerprint string `json:"fingerprint"`
	Ufrag       string `json:"ufrag"`
	Pwd         string `json:"pwd"`
}

// Candidate relays one ICE candidate (as an SDP candidate line) to the peer.
type Candidate struct {
	SDP string `json:"sdp"`
}

// Ready signals a peer has finished gathering candidates.
type Ready struct{}

// Error reports a signaling failure to a peer.
type Error struct {
	Reason string `json:"reason"`
}

type envelope struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

const (
	typeHello     = "hello"
	typePaired    = "paired"
	typeCandidate = "candidate"
	typeReady     = "ready"
	typeError     = "error"
)

func typeOf(msg any) (string, error) {
	switch msg.(type) {
	case Hello:
		return typeHello, nil
	case Paired:
		return typePaired, nil
	case Candidate:
		return typeCandidate, nil
	case Ready:
		return typeReady, nil
	case Error:
		return typeError, nil
	default:
		return "", fmt.Errorf("signalproto: unknown message type %T", msg)
	}
}

// Encode serializes a message into its envelope form.
func Encode(msg any) ([]byte, error) {
	t, err := typeOf(msg)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("signalproto: marshaling payload: %w", err)
	}
	return json.Marshal(envelope{Type: t, Payload: payload})
}

// Decode parses an envelope and returns the concrete message value.
func Decode(data []byte) (any, error) {
	var env envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("signalproto: decoding envelope: %w", err)
	}
	var dst any
	switch env.Type {
	case typeHello:
		dst = &Hello{}
	case typePaired:
		dst = &Paired{}
	case typeCandidate:
		dst = &Candidate{}
	case typeReady:
		dst = &Ready{}
	case typeError:
		dst = &Error{}
	default:
		return nil, fmt.Errorf("signalproto: unknown message type %q", env.Type)
	}
	if err := json.Unmarshal(env.Payload, dst); err != nil {
		return nil, fmt.Errorf("signalproto: decoding %s payload: %w", env.Type, err)
	}
	// Return by value for ergonomic type switches.
	switch m := dst.(type) {
	case *Hello:
		return *m, nil
	case *Paired:
		return *m, nil
	case *Candidate:
		return *m, nil
	case *Ready:
		return *m, nil
	case *Error:
		return *m, nil
	default:
		return nil, fmt.Errorf("signalproto: unhandled type %q", env.Type)
	}
}
