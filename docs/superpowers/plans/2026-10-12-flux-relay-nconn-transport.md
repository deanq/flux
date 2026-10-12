# Flux relay-first, N-connection, batched transport — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make flux complete transfers through Runpod NAT/DNAT and survive lossy cross-DC paths by adding a relay-first connectivity floor, N independent QUIC connections, and a batched UDP datapath.

**Architecture:** flux stays the QUIC/TLS reliability layer. A new `pkg/relay` forwards opaque encrypted datagrams between two outbound-connected peers (the connectivity floor). A `switchConn` net.PacketConn starts on the relay path and transparently upgrades to a direct UDP path. `multiConn` holds N QUIC connections (N congestion windows) behind the existing `sendConn`/`recvConn` seam, so the scheduler, framing, and need-bitmap protocol are untouched.

**Tech Stack:** Go 1.27.1; `github.com/quic-go/quic-go v0.63.0`; `github.com/coder/websocket`; `github.com/pion/ice/v4`; `golang.org/x/net/ipv4` (already an indirect dep) for `recvmmsg`/`sendmmsg`.

**Spec:** `docs/superpowers/specs/2026-10-12-flux-relay-nconn-transport-design.md`

## Global Constraints

- Module `github.com/runpod/flux`; do **not** raise the Go version floor (go 1.27.1).
- End-to-end QUIC/TLS 1.3 with peer-certificate **fingerprint pinning** on every path. The relay forwards only opaque, already-encrypted bytes; it never holds a key or sees plaintext.
- Runpod API key is sent **only** to the signaling/relay server (Authorization header), never peer-to-peer.
- `QUIC_GO_DISABLE_GSO` remains the middlebox escape hatch; GSO on by default, independent of batching.
- Never print key material or secret values. Credentials come from `bench/.env`; the harness must not scan the filesystem for secrets.
- Every paid benchmark path tears pods down in a `finally` plus the `make bench-down` safety net.
- `go test -race ./...` must stay green after every task.
- Match house style: table-driven-ish unit tests with `t.Helper()` helpers; `httptest.NewServer` + `coder/websocket` for WS servers (background contexts only — a canceled ctx closes a coder/websocket conn); loopback QUIC via `GenerateSharedCert` + `ListenDirect`/`DialDirect`.

## Review Focus

- **Relay partner leaves mid-transfer:** sender frames must not block or panic; the relay drops to a partnerless peer and QUIC/switchConn tolerate it. → pinned in Task 2 (`TestRelayDropsWhenPartnerAbsent`).
- **Direct path validates then goes silent (flaps):** `switchConn` must revert to the relay path without killing the QUIC conn. → pinned in Task 3 (`TestSwitchConnRevertsOnDirectSilence`).
- **N mismatch between peers** (`--conns 8` vs `4`): the effective connection count is negotiated to the min; no deadlock when one side opens fewer data conns. → pinned in Task 1 (`TestMultiConnReceiverToleratesFewerSenderConns`) and Task 4 (negotiation).
- **Relay auth failure / wrong room:** client surfaces an actionable error; never falls through to an unauthenticated transfer. → pinned in Task 2 (`TestRelayClientAuthFailure`).
- **GSO-disable with batching active:** `QUIC_GO_DISABLE_GSO=true` still takes effect when `batchConn` wraps the socket (the two are independent). → pinned in Task 5 (`TestBatchConnHonorsGSODisableIndependently`).

---

## File Structure

- `pkg/flux/multiconn.go` + `multiconn_test.go` — N-connection striping behind the existing seam; `NewSessionMulti`.
- `pkg/flux/session.go` — add `NewSessionMulti`; keep `NewSession(*quic.Conn,…)` delegating (no caller churn).
- `pkg/flux/transport.go` — extend the in-mem transport to N peers for tests.
- `pkg/relay/server.go` + `server_test.go` — DERP-like datagram forwarder.
- `pkg/relay/client.go` + `client_test.go` — peer-side relay dialer exposing per-connID packet paths.
- `pkg/connect/switchconn.go` + `switchconn_test.go` — relay-first switchable net.PacketConn.
- `pkg/connect/connect.go` — `ConnectMulti`; relay-first `Config` fields.
- `pkg/connect/batchconn.go` + `batchconn_test.go` — batched UDP datapath.
- `cmd/flux/transfer.go`, `cmd/flux/signal.go`, `cmd/flux/main.go` — flags, `flux relay` subcommand, wiring.
- `bench/run_xorb.py`, `bench/run_local.py` — relay-first + `--conns` modes; keep single-conn baseline.

---

## Task 1: multiConn — N QUIC connections behind the existing seam

**Files:**
- Create: `pkg/flux/multiconn.go`
- Create: `pkg/flux/multiconn_test.go`
- Modify: `pkg/flux/session.go` (add `NewSessionMulti`, internal `newSession`)
- Modify: `pkg/flux/transport.go` (add `newMemTransportMesh(n)` for N-peer tests)

**Interfaces:**
- Consumes: existing `sendConn`/`recvConn` interfaces (`transport.go`), `config`/`Option` (`config.go`).
- Produces:
  - `func NewSessionMulti(conns []*quic.Conn, opts ...Option) *Session`
  - `multiConn` implementing `sendConn` + `recvConn`: control on `conns[0]`, data uni-streams round-robin across all conns; receiver fans `AcceptUniStream` from every conn into one channel.
  - `NewSession(conn *quic.Conn, opts ...Option) *Session` unchanged in signature (delegates to the same internals with a 1-element slice).

- [ ] **Step 1: Write the failing test — striping across N in-mem conns reassembles byte-identically**

Extend the in-mem transport to N sender/receiver pairs that share one accept fan-in, then assert a multi-stream transfer reassembles. Add to `pkg/flux/multiconn_test.go`:

```go
package flux

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestMultiConnStripesAndReassembles(t *testing.T) {
	const n = 4
	sConns, rConns := newMemTransportMesh(n) // []sendConn, []recvConn

	s := &Session{cfg: defaultConfig()}
	r := &Session{cfg: defaultConfig()}
	s.send = &multiConn{send: sConns}
	r.recv = &multiConn{recv: rConns}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	root := t.TempDir()
	content := bytes.Repeat([]byte("stripe-me!"), 50000) // ~500 KB → many chunks
	writeFile(t, root, "big.bin", content)
	dest := t.TempDir()

	runPair(t, ctx, s, r, root, []string{"big.bin"}, dest)
	assertFileEqual(t, dest, "big.bin", content)
}
```

(`newMemTransportMesh`, `writeFile`, `runPair`, `assertFileEqual` are helpers added in this step; model `runPair` on the drive loop in `direct_test.go`. `Session` gains unexported `send sendConn` / `recv recvConn` fields that `newSession` populates — this is the seam multiConn plugs into.)

- [ ] **Step 2: Run it — must fail**

Run: `go test ./pkg/flux/ -run TestMultiConnStripesAndReassembles -v`
Expected: FAIL — `multiConn`, `newMemTransportMesh`, `Session.send/recv` undefined.

- [ ] **Step 3: Implement `multiConn` and the Session seam**

`pkg/flux/multiconn.go`:

```go
package flux

import (
	"context"
	"io"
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
	case s := <-m.in:
		return s.rc, s.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
```

(Include the fan-in machinery: `type dataResult struct{ rc io.ReadCloser; err error }`, `in chan dataResult`, a `sync.Once` guard `startFanIn` that launches one goroutine per `recvPeers()` entry calling `acceptData` in a loop and pushing results; context cancel stops them. Keep control-first ordering by only starting fan-in after `acceptControl`.)

In `session.go`, refactor to an internal constructor and add the N-conn entry point:

```go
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
```

Update `Send`/`Receive` to use `s.send`/`s.recv` instead of `quicConn{s.conn}`; delete the now-unused `conn` field.

- [ ] **Step 4: Run it — must pass**

Run: `go test ./pkg/flux/ -run TestMultiConnStripesAndReassembles -v`
Expected: PASS.

- [ ] **Step 5: Write the failing test — receiver tolerates a sender opening fewer conns (N-mismatch floor)**

```go
func TestMultiConnReceiverToleratesFewerSenderConns(t *testing.T) {
	// Sender uses 2 conns, receiver has 4. Transfer must still complete:
	// data arrives only on the 2 live conns; the idle fan-in goroutines park.
	sConns, rConns := newMemTransportMeshAsym(2, 4)
	s := &Session{cfg: defaultConfig(), send: &multiConn{send: sConns}}
	r := &Session{cfg: defaultConfig(), recv: &multiConn{recv: rConns}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	content := bytes.Repeat([]byte("asym"), 40000)
	writeFile(t, root, "a.bin", content)
	dest := t.TempDir()
	runPair(t, ctx, s, r, root, []string{"a.bin"}, dest)
	assertFileEqual(t, dest, "a.bin", content)
}
```

- [ ] **Step 6: Run it — must fail, then make it pass**

Run: `go test ./pkg/flux/ -run TestMultiConnReceiverToleratesFewerSenderConns -v`
Expected: first FAIL (`newMemTransportMeshAsym` undefined); add the asymmetric mesh helper and ensure fan-in goroutines that never receive simply block on ctx (no deadlock in `done`). Re-run → PASS.

- [ ] **Step 7: Full package + race**

Run: `go test -race ./pkg/flux/`
Expected: PASS (all existing tests still green — single-conn path is unchanged behavior).

- [ ] **Step 8: Commit**

```bash
git add pkg/flux/multiconn.go pkg/flux/multiconn_test.go pkg/flux/session.go pkg/flux/transport.go
git commit -m "feat(flux): multiConn N-connection striping behind existing seam"
```

---

## Task 2: pkg/relay — the connectivity floor

**Files:**
- Create: `pkg/relay/server.go`
- Create: `pkg/relay/server_test.go`
- Create: `pkg/relay/client.go`
- Create: `pkg/relay/client_test.go`

**Interfaces:**
- Consumes: `runpodauth.Validator`, `signalproto.Role`, `coder/websocket`.
- Produces:
  - `func New(v runpodauth.Validator) *Server`; `func (s *Server) Handler() http.Handler` (serves `/relay` and `/`).
  - `func Dial(ctx context.Context, url, apiKey, code string, role signalproto.Role) (*Client, error)`.
  - `func (c *Client) Path(connID uint16) net.PacketConn` — a point-to-point packet path for one QUIC connection; writes frame `{connID,payload}` to the partner, reads payloads addressed to that connID. All paths share the one WebSocket.
  - `func (c *Client) Close() error`.
- Wire framing: binary WebSocket message = `connID` (2 bytes big-endian) ++ payload. The server forwards the whole frame opaquely to the room partner; the receiving client demuxes by `connID`.

- [ ] **Step 1: Write the failing test — two peers forward opaque datagrams by room + connID**

`pkg/relay/server_test.go` (mirror `signalserver_test.go` helpers: `fakeValidator`, `httptest.NewServer(New(...).Handler())`, background contexts):

```go
func TestRelayForwardsBetweenPairedPeers(t *testing.T) {
	url := startRelay(t, map[string]string{"k1": "acct", "k2": "acct"})
	a, err := Dial(context.Background(), url, "k1", "room", signalproto.RoleSender)
	if err != nil { t.Fatal(err) }
	b, err := Dial(context.Background(), url, "k2", "room", signalproto.RoleReceiver)
	if err != nil { t.Fatal(err) }
	defer a.Close(); defer b.Close()

	pa := a.Path(7)
	pb := b.Path(7)
	if _, err := pa.WriteTo([]byte("hello-floor"), nil); err != nil { t.Fatal(err) }

	buf := make([]byte, 64)
	pb.SetReadDeadline(time.Now().Add(3 * time.Second))
	n, _, err := pb.ReadFrom(buf)
	if err != nil { t.Fatalf("read: %v", err) }
	if string(buf[:n]) != "hello-floor" { t.Fatalf("got %q", buf[:n]) }
}
```

- [ ] **Step 2: Run it — must fail**

Run: `go test ./pkg/relay/ -run TestRelayForwardsBetweenPairedPeers -v`
Expected: FAIL — package/symbols undefined.

- [ ] **Step 3: Implement server + client**

Server: reuse the room/pairing shape from `signalserver` (room key `accountID\x00code`, two peers max, same-account only). The read loop forwards each inbound binary frame to the current partner's bounded send channel (drop-oldest on overflow, like `signalserver.peer.enqueue`). Auth via `Validator.Validate` on the `Authorization` header before the first frame. No `signalproto` decoding — frames are opaque.

Client: one `*websocket.Conn`; a read pump demuxes frames by `connID` into per-path buffered channels; `Path(id)` lazily creates a `relayPath` (a `net.PacketConn` whose `WriteTo` prepends the 2-byte id and writes to the WS, `ReadFrom` pulls from that id's channel, with deadline support via a timer). Return a stable dummy `net.Addr` so QUIC has a fixed remote.

- [ ] **Step 4: Run it — must pass**

Run: `go test ./pkg/relay/ -run TestRelayForwardsBetweenPairedPeers -v`
Expected: PASS.

- [ ] **Step 5: Failing tests — partner-absent drop, cross-room isolation, auth failure**

```go
func TestRelayDropsWhenPartnerAbsent(t *testing.T) {
	// One peer, no partner: WriteTo must not block or error; frame is dropped.
	url := startRelay(t, map[string]string{"k": "acct"})
	a, err := Dial(context.Background(), url, "k", "lonely", signalproto.RoleSender)
	if err != nil { t.Fatal(err) }
	defer a.Close()
	done := make(chan error, 1)
	go func() { _, e := a.Path(1).WriteTo([]byte("x"), nil); done <- e }()
	select {
	case e := <-done:
		if e != nil { t.Fatalf("write to absent partner should not error: %v", e) }
	case <-time.After(2 * time.Second):
		t.Fatal("WriteTo blocked with no partner")
	}
}

func TestRelayDoesNotCrossRooms(t *testing.T) { /* two rooms; frame from r1 never reaches r2 peer (400ms read deadline → timeout) */ }

func TestRelayClientAuthFailure(t *testing.T) {
	url := startRelay(t, map[string]string{"good": "acct"})
	if _, err := Dial(context.Background(), url, "bad-key", "room", signalproto.RoleSender); err == nil {
		t.Fatal("Dial with an invalid API key must return an actionable error, not a usable client")
	}
}
```

- [ ] **Step 6: Run → fail → implement → pass**

Run: `go test ./pkg/relay/ -v`
Expected: implement partner-absent drop (bounded-channel default case), room isolation (route only within room), and surface an auth error on Dial (server sends an error frame / closes before ready; Dial waits for a ready ack and returns the error). Re-run → PASS.

- [ ] **Step 7: Race**

Run: `go test -race ./pkg/relay/`
Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add pkg/relay/
git commit -m "feat(relay): DERP-like opaque datagram forwarder + client paths"
```

---

## Task 3: switchConn — relay-first switchable PacketConn

**Files:**
- Create: `pkg/connect/switchconn.go`
- Create: `pkg/connect/switchconn_test.go`

**Interfaces:**
- Consumes: `net.PacketConn` paths (relay path from `relay.Client.Path`, direct UDP path).
- Produces:
  - `func newSwitchConn(relay net.PacketConn, remote net.Addr) *switchConn` — starts active on `relay`.
  - `func (s *switchConn) addDirect(direct net.PacketConn)` — registers a candidate direct path and begins probing it.
  - `func (s *switchConn) promote()` / internal auto-promote on first validated direct read; `revertOnSilence(d time.Duration)`.
  - implements `net.PacketConn` (ReadFrom merges live paths; WriteTo goes to the active path; a stable virtual `remote` is returned from ReadFrom).

- [ ] **Step 1: Failing test — QUIC transfer survives a mid-stream relay→direct promote**

Build a switchConn over two in-process UDP pipes (a "relay" pipe and a "direct" pipe both reaching the same server socket), run a flux transfer, trigger `promote()` partway, assert the transfer still completes byte-identically. Deterministic: use an in-test packet pump with a controllable switch, not timing.

```go
func TestSwitchConnSurvivesPromote(t *testing.T) {
	// relayPC and directPC both forward to the same server UDP addr.
	// QUIC(client) runs over switchConn{active:relay}; after the handshake we
	// call sc.promote() and the transfer must still finish.
	// ... assemble with GenerateSharedCert + a quic.Transport over sc ...
}
```

- [ ] **Step 2: Run → fail**

Run: `go test ./pkg/connect/ -run TestSwitchConnSurvivesPromote -v`
Expected: FAIL — `switchConn` undefined.

- [ ] **Step 3: Implement switchConn**

An `active atomic.Pointer[pathState]`; `ReadFrom` runs one reader goroutine per registered path feeding a merged channel (tagged with which path), returns the virtual remote; `WriteTo` writes to `active`. `promote` swaps active to the direct path. `revertOnSilence` watches a per-path last-read timestamp and swaps back to relay if the direct path is quiet for `d`. All swaps are atomic pointer stores; QUIC never sees the remote change.

- [ ] **Step 4: Run → pass**

Run: `go test ./pkg/connect/ -run TestSwitchConnSurvivesPromote -v`
Expected: PASS.

- [ ] **Step 5: Failing test — revert on direct silence (flap tolerance)**

```go
func TestSwitchConnRevertsOnDirectSilence(t *testing.T) {
	// promote to direct, then stop the direct pump; after the silence window
	// WriteTo must target relay again and an in-flight transfer must complete.
}
```

- [ ] **Step 6: Run → fail → implement revert → pass**

Run: `go test ./pkg/connect/ -run TestSwitchConnRevertsOnDirectSilence -v`
Expected: PASS after implementing `revertOnSilence`.

- [ ] **Step 7: Race**

Run: `go test -race ./pkg/connect/ -run TestSwitchConn`
Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add pkg/connect/switchconn.go pkg/connect/switchconn_test.go
git commit -m "feat(connect): relay-first switchConn with direct upgrade + flap revert"
```

---

## Task 4: ConnectMulti — relay-first establishment of N QUIC conns

**Files:**
- Modify: `pkg/connect/connect.go` (add `RelayURL`, `Conns` to `Config`; add `ConnectMulti`)
- Create: `pkg/connect/connectmulti_test.go`

**Interfaces:**
- Consumes: `relay.Dial`/`relay.Client.Path` (Task 2), `newSwitchConn`/`addDirect` (Task 3), `multiConn`/`NewSessionMulti` indirectly (caller side), existing `quicConfig`, `clientTLS`/`serverTLS`, fingerprint brokering via the signaling server.
- Produces:
  - `Config` gains `RelayURL string` and `Conns int`.
  - `func ConnectMulti(ctx context.Context, cfg Config, n int) ([]*quic.Conn, error)` — brings up `n` switchConn-backed QUIC conns (relay-first; each probes a direct path in the background). Effective `n` is negotiated to the min of both peers via the control channel; if `n<=1` returns a single conn (today's path).
  - `func DialDirectMulti(ctx, addr string, cert tls.Certificate, peerFP string, n int) ([]*quic.Conn, error)` and `func ListenDirectMulti(ctx, udpAddr string, cert tls.Certificate, peerFP string, n int) ([]*quic.Conn, error)` for `--direct` mode (consecutive UDP ports `addr+i`).

- [ ] **Step 1: Failing test — DialDirectMulti/ListenDirectMulti carry a striped transfer over N loopback conns**

```go
func TestDirectMultiTransfers(t *testing.T) {
	const n = 3
	cert, fp, _ := GenerateSharedCert()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	base := "127.0.0.1:39100"
	srvCh := make(chan []*quic.Conn, 1)
	go func() { c, _ := ListenDirectMulti(ctx, base, cert, fp, n); srvCh <- c }()
	time.Sleep(150 * time.Millisecond)
	cli, err := DialDirectMulti(ctx, base, cert, fp, n)
	if err != nil { t.Fatal(err) }
	srv := <-srvCh
	// NewSessionMulti(cli) ↔ NewSessionMulti(srv): transfer a multi-chunk file,
	// assert byte-identical. (Reuses the direct_test transfer drive loop.)
}
```

- [ ] **Step 2: Run → fail**

Run: `go test ./pkg/connect/ -run TestDirectMultiTransfers -v`
Expected: FAIL — `DialDirectMulti`/`ListenDirectMulti` undefined.

- [ ] **Step 3: Implement the `*Multi` direct entry points**

Open `n` QUIC conns over `n` consecutive UDP ports (each its own `quic.Transport` + `quicConfig`), pinning the same shared cert/fingerprint on every conn. Return `[]*quic.Conn` in a stable order. Tear every conn/transport down on ctx done.

- [ ] **Step 4: Run → pass**

Run: `go test ./pkg/connect/ -run TestDirectMultiTransfers -v`
Expected: PASS.

- [ ] **Step 5: Failing test — relay-first ConnectMulti completes with NO direct path (the NAT floor)**

Stand up an in-process `relay.Server` (httptest) + the existing `signalserver` for fingerprint brokering, give both peers only the relay URL (no reachable direct addr), and assert `ConnectMulti` returns usable conns that carry a full transfer purely over the relay.

```go
func TestConnectMultiCompletesOverRelayOnly(t *testing.T) {
	// relay + signaling in-process; both peers behind "no inbound" (direct probe
	// never validates). Transfer must still complete — proves the hang is fixed.
}
```

- [ ] **Step 6: Run → fail → implement ConnectMulti → pass**

Run: `go test ./pkg/connect/ -run TestConnectMultiCompletesOverRelayOnly -v`
Expected: implement relay-first `ConnectMulti` (dial relay, broker fingerprints via signaling, build `n` switchConns on relay paths, start background direct probes, bring up QUIC on each, negotiate effective `n` to the min). Re-run → PASS.

- [ ] **Step 7: Race + full connect package**

Run: `go test -race ./pkg/connect/`
Expected: PASS (existing `connect`/`direct`/`packetconn` tests unaffected; WANSIM stays skipped).

- [ ] **Step 8: Commit**

```bash
git add pkg/connect/connect.go pkg/connect/connectmulti_test.go
git commit -m "feat(connect): ConnectMulti relay-first N-conn establishment"
```

---

## Task 5: batchConn — batched UDP datapath

**Files:**
- Create: `pkg/connect/batchconn.go`
- Create: `pkg/connect/batchconn_test.go`

**Interfaces:**
- Consumes: `*net.UDPConn`, `golang.org/x/net/ipv4`.
- Produces:
  - `func newBatchConn(pc *net.UDPConn, batch int) net.PacketConn` — `ReadFrom`/`WriteTo` backed by `ipv4.PacketConn` `ReadBatch`/`WriteBatch` with a reused message ring; falls back to plain `pc` methods when batch size is 1 or the platform rejects batching.
  - `func gsoDisabled() bool` — reads `QUIC_GO_DISABLE_GSO`; exported seam so the test asserts independence.

- [ ] **Step 1: Failing test — batchConn round-trips datagrams preserving boundaries and order**

```go
func TestBatchConnRoundTrip(t *testing.T) {
	// two UDP sockets wrapped in newBatchConn(…, 16); send 100 distinct-size
	// datagrams one way; assert each arrives intact and in order on a single flow.
}
```

- [ ] **Step 2: Run → fail**

Run: `go test ./pkg/connect/ -run TestBatchConnRoundTrip -v`
Expected: FAIL — `newBatchConn` undefined.

- [ ] **Step 3: Implement batchConn**

Wrap with `ipv4.NewPacketConn`; `WriteTo` buffers into a `[]ipv4.Message` and flushes via `WriteBatch`; `ReadFrom` drains a batch then hands out messages one call at a time. Reuse buffers. `batch<=1` → delegate to the raw `*net.UDPConn`.

- [ ] **Step 4: Run → pass**

Run: `go test ./pkg/connect/ -run TestBatchConnRoundTrip -v`
Expected: PASS.

- [ ] **Step 5: Failing test — GSO-disable is independent of batching**

```go
func TestBatchConnHonorsGSODisableIndependently(t *testing.T) {
	t.Setenv("QUIC_GO_DISABLE_GSO", "true")
	if !gsoDisabled() { t.Fatal("QUIC_GO_DISABLE_GSO=true must be observed even with batching active") }
	// and a batchConn still round-trips with the var set
}
```

- [ ] **Step 6: Run → fail → implement `gsoDisabled` → pass**

Run: `go test ./pkg/connect/ -run TestBatchConnHonorsGSODisableIndependently -v`
Expected: PASS.

- [ ] **Step 7: Race**

Run: `go test -race ./pkg/connect/ -run TestBatchConn`
Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add pkg/connect/batchconn.go pkg/connect/batchconn_test.go
git commit -m "feat(connect): batched UDP datapath (sendmmsg/recvmmsg)"
```

---

## Task 6: CLI wiring — flags, `flux relay`, relay-first transfers

**Files:**
- Modify: `cmd/flux/transfer.go` (flags + wire to `ConnectMulti`/`*Multi`/`NewSessionMulti`)
- Modify: `cmd/flux/main.go` (register `relay` subcommand)
- Create: `cmd/flux/relay.go` (`flux relay --listen …`, analogous to `signal.go`)
- Create: `cmd/flux/transfer_test.go` (flag→config mapping)

**Interfaces:**
- Consumes: `connect.ConnectMulti`, `connect.DialDirectMulti`/`ListenDirectMulti`, `flux.NewSessionMulti`, `relay.New`.
- Produces: flags `--relay-url` (env `FLUX_RELAY_URL`), `--conns N` (env `FLUX_CONNS`, default 4), `--udp-buffer-bytes` (default 8<<20, matching Thruflux), `--max-streams-per-conn`; subcommand `flux relay`.

- [ ] **Step 1: Failing test — flags populate the multi-conn config**

```go
func TestTransferFlagsConns(t *testing.T) {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	tf := bindTransferFlags(fs)
	must(fs.Parse([]string{"--relay-url", "wss://r/relay", "--conns", "6", "--code", "x"}))
	if tf.conns != 6 { t.Fatalf("conns=%d", tf.conns) }
	if tf.relayURL != "wss://r/relay" { t.Fatalf("relayURL=%q", tf.relayURL) }
}
```

- [ ] **Step 2: Run → fail**

Run: `go test ./cmd/flux/ -run TestTransferFlags -v`
Expected: FAIL — fields/flags undefined.

- [ ] **Step 3: Implement flags, config mapping, `flux relay` subcommand, and wiring**

Add fields to `transferFlags`; extend `config()` to set `connect.Config.RelayURL`/`Conns`; change `senderConn`/`receiverConn` to return `[]*quic.Conn` via `ConnectMulti`/`*Multi`; change `runSend`/`runRecv` to `flux.NewSessionMulti(conns)` and close every conn. Add `cmd/flux/relay.go` mirroring `signal.go` (`--dev` accepts any key via a fake validator; real mode uses `runpodauth.GraphQLValidator`).

- [ ] **Step 4: Run → pass; build the binary**

Run: `go test ./cmd/flux/ -v && go build ./cmd/flux`
Expected: PASS and a clean build.

- [ ] **Step 5: Commit**

```bash
git add cmd/flux/
git commit -m "feat(cmd): --relay-url/--conns flags, flux relay subcommand, N-conn transfers"
```

---

## Task 7: Benchmark wiring — relay-first + N-conn modes (prep for the paid gate)

**Files:**
- Modify: `bench/run_xorb.py` (add `flux-relay` and `flux-nconn` modes; keep single-conn `flux-batch` baseline)
- Modify: `bench/run_local.py` (download via relay-first flux; `--conns`; keep runpodctl/http-ntcp baselines)
- Modify: `docs/benchmarks/README.md` (document the new modes + knobs)

**Interfaces:**
- Consumes: the new `flux relay`, `--relay-url`, `--conns` CLI.
- Produces: runner modes that start a `flux relay` on a public-IP pod, run N-conn relay-first transfers both directions, and record completion + MiB/s next to the existing baselines; a cheap `--smoke` path.

- [ ] **Step 1: Failing test — result-parsing/assertion helper**

Add a small pure helper (e.g. `within_factor(flux_mibps, ntcp_mibps, factor)` and a completion assertion) and a unit test for it, so the pass/fail logic of the paid gate is itself tested.

Run: `uv run python -m pytest bench/` (or the repo's Python test entry) → FAIL first.

- [ ] **Step 2: Implement helpers + runner modes; make them pass**

Expected: PASS. Keep disk-backed payloads, sha256 verification, median-of-reps, always-teardown + `make bench-down` safety net.

- [ ] **Step 3: Smoke (cheap, real pods) — de-risk before the full paid run**

Run: `make bench-local-smoke` (tiny payload, relay-first flux + runpodctl baseline, one pod).
Expected: flux download to this NAT'd Mac **completes** over the relay (the previously-hanging case), teardown clean.

- [ ] **Step 4: Commit**

```bash
git add bench/ docs/benchmarks/README.md
git commit -m "bench: relay-first + N-conn flux modes alongside baselines"
```

---

## Acceptance / proof gate (run after the branch is assembled and reviewed)

Not a TDD task — a paid, external run that requires operator judgment and user-visible results, so it runs after final review rather than inside a subagent task:

1. `make bench-xorb` — cross-DC EU-RO-1 ↔ US-KS-2, N-conn relay-first flux vs single-conn flux vs N-TCP HTTP. **Assert:** flux **completes** (was 0/6) and throughput is **within ~2× of N-TCP HTTP** (was 13–18× slower).
2. `make bench-local` — this Mac ↔ pod, both directions. **Assert:** **download to the NAT'd Mac completes** (was a 150s hang); upload unaffected.
3. Write results to `docs/benchmarks/relay-nconn-report.md`, update the memory file, and present the numbers. Always tear down (`make bench-down` safety net).

If any assertion fails, that is a Phase-1 systematic-debugging investigation, not a plan step to paper over.
