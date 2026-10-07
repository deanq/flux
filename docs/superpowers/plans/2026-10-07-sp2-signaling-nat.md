# Flux SP2 — Signaling + NAT Traversal Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans. Steps use `- [ ]`.

**Goal:** Given (signaling URL, Runpod API key, transfer code, role), establish a NAT-traversed, mutually-authenticated `*quic.Conn` ready for SP1's `NewSession`.

**Architecture:** A WebSocket signaling server authenticates each peer by its Runpod API key (validated via GraphQL `myself`), pairs same-account peers in a code-keyed room, and relays ICE candidates + each peer's QUIC-cert fingerprint. Peers run a pion/ice agent to hole-punch (host/srflx/relay candidates) to one connected UDP path, wrap it as a net.PacketConn, and run QUIC over it with TLS pinned to the brokered fingerprint.

**Tech Stack:** `github.com/pion/ice/v4`, `github.com/pion/turn/v4`, `github.com/coder/websocket`, `github.com/quic-go/quic-go`, stdlib crypto/tls+x509.

**Spec:** `docs/superpowers/specs/2026-10-07-flux-design.md` (SP2 section)

## Global Constraints
- Module `github.com/runpod/flux`, Go 1.27+.
- API key travels only to the signaling server over TLS; never peer-to-peer.
- Errors are values, wrapped with context.
- Same-account pairing policy enforced server-side.

## Review Focus
- Two peers with different accounts must be rejected (not paired). → Task 3 test.
- A second joiner to a full room (already 2 peers) must be rejected. → Task 3 test.
- A peer presenting the wrong/expired fingerprint must fail the QUIC handshake. → Task 4 test.
- Candidate relay must not cross rooms (peer A's candidate never reaches room B). → Task 3 test.
- Connect must honor ctx cancellation/timeout at every blocking stage (ws dial, auth, ICE, QUIC). → Task 4 test.

## Tasks

### Task 1: signalproto — message types + codec
**Files:** `pkg/signalproto/signalproto.go`, `pkg/signalproto/signalproto_test.go`
- Messages: `Hello{Code, Role}` (role=sender|receiver), `Paired{Fingerprint string}` (peer's cert fp), `Candidate{SDP string}`, `Ready{}`, `Error{Reason}`. Envelope `{Type string, Payload json.RawMessage}`.
- `Encode(msg) ([]byte, error)`, `Decode([]byte) (any, error)`.
- TDD: round-trip each type; unknown type → error.

### Task 2: runpodauth — API key → account id
**Files:** `pkg/runpodauth/runpodauth.go`, `pkg/runpodauth/runpodauth_test.go`
- `type Validator interface { Validate(ctx, apiKey string) (accountID string, err error) }`
- `type GraphQLValidator struct { Endpoint string; HTTP *http.Client }` — POSTs `{"query":"query{myself{id}}"}` with header `Authorization: <apiKey>`; parses `data.myself.id`; non-200 or missing id → error.
- TDD: httptest server returning a valid id → accountID; 401 → error; malformed → error.

### Task 3: signalserver — rooms + pairing + relay
**Files:** `pkg/signalserver/server.go`, `pkg/signalserver/server_test.go`
- `type Server struct { ... }`, `New(v runpodauth.Validator) *Server`, `http.Handler` on `/ws`.
- Peer connects, sends `Hello` with `Authorization` header carrying the API key; server validates → accountID. Room key = accountID + code (same-account only). Max 2 peers/room; exactly one sender + one receiver.
- On pairing, send each peer a `Paired{Fingerprint}` with the *other* peer's fingerprint (carried in Hello). Relay `Candidate` messages between the two peers in a room only.
- TDD (in-process httptest + ws client): same-account sender+receiver pair and exchange a candidate; different accounts → second peer gets `Error`; third joiner → `Error`; candidate from room A never seen in room B.

### Task 4: connect — ICE + QUIC-over-ICE + fingerprint pinning
**Files:** `pkg/connect/packetconn.go`, `pkg/connect/connect.go`, `pkg/connect/connect_test.go`
- `icePacketConn` adapts a pion `*ice.Conn` (net.Conn) to `net.PacketConn` (single remote). TDD the adapter with a net.Pipe-backed fake.
- `genCert() (tls.Certificate, fingerprint string)`; fingerprint = SHA-256 of cert DER, hex.
- `Connect(ctx, Config) (*quic.Conn, error)` where `Config{SignalURL, APIKey, Code, Role, STUN []string, TURN []TURNServer}`: dial ws, send Hello (with own fingerprint + Authorization), gather ICE candidates, trickle via signaling, agent.Dial/Accept → ice.Conn, wrap as PacketConn, QUIC dial (sender) / listen+accept (receiver) with TLS `VerifyPeerCertificate` pinned to the brokered fingerprint.
- TDD integration: in-process signalserver (fake validator, both peers same account) + two Connect calls over loopback host candidates (no STUN/TURN needed on loopback) → establish QUIC both directions → run a 1-file `pkg/flux` transfer → bytes match. Wrong-fingerprint variant → handshake fails. ctx timeout at ICE stage → error.

### Task 5: flux-signal binary
**Files:** `cmd/flux-signal/main.go`
- Flags: `-addr`, `-turn-addr` (optional embedded pion/turn), `-tls-cert`/`-tls-key` (optional). Uses GraphQLValidator with `RUNPOD_GRAPHQL_URL` (default prod). Smoke-tested via `go build` + `go vet`; functional coverage via Task 3/4.
