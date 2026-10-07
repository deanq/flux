# Flux — Internal P2P File Transfer Toolkit (Design)

**Date:** 2026-10-07
**Status:** Approved for implementation
**Module:** `github.com/runpod/flux`

## Purpose

An internally-owned Go replacement for `github.com/schollz/croc/v9`: a
throughput-maximized peer-to-peer file/folder transfer toolkit, delivered as an
**embeddable Go library** plus a **CLI**. Inspired by Thruflux
(https://github.com/samsungplay/Thruflux) but reimplemented in Go for internal
Runpod use.

### Drivers (all four confirmed)
1. **Control** — own the code and relay infra; no third-party dependency on an
   external maintainer's roadmap/relay.
2. **Throughput** — beat croc on large payloads (e.g. model weights) via QUIC
   multi-stream transfer.
3. **Embedding** — consumable as a Go library by other Runpod tooling.
4. **Features** — resumable transfers, multi-file/folder, integrity, progress,
   NAT traversal.

### Topology
Peers are across the internet behind NATs → requires a **signaling server +
ICE hole-punching + TURN relay fallback** (the Thruflux model, not croc's
always-relay model).

### Non-goals
Desktop GUI, Android/mobile, cross-account transfers, multipath/bonded
connections (deferred — additive later if measurement demands it).

## Decomposition

Three sub-projects, each independently testable, built in dependency order:

- **SP1 — Transport core (library):** chunked multi-file transfer over an
  already-established QUIC connection; parallel streams, resume, integrity,
  progress. No rendezvous/NAT/auth.
- **SP2 — Signaling + NAT traversal:** signaling server (API-key auth,
  same-account policy, rendezvous rooms), ICE hole-punching, TURN fallback,
  QUIC cert brokering. Produces an established `*quic.Conn` for SP1.
- **SP3 — CLI + feature layer:** `flux send` / `flux recv`, multi-receiver,
  progress UI, config, deploy scripts for the signaling+TURN server.

## Key design decisions (settled)

| Decision | Choice | Rationale |
|---|---|---|
| QUIC library | `github.com/quic-go/quic-go` | De-facto Go QUIC. |
| ICE/STUN/TURN | `github.com/pion/ice`, `pion/turn`, `pion/stun` | De-facto Go WebRTC/ICE stack. |
| Concurrency model | Multi-stream over **one** QUIC connection (Approach A) | Throughput via stream parallelism; single hole-punched path keeps SP2 tractable. Bonding (B) is additive later. |
| Transfer direction | Push with receiver need-bitmap | Sender streams continuously; resume without per-chunk RPC. |
| Hash | BLAKE3 (`lukechampine.com/blake3`) | Won't bottleneck at high throughput; swappable via `hashAlgo` field. |
| Chunk size | 4 MiB default, configurable | Amortizes framing/syscalls; granular enough resume. |
| Chunk integrity | CRC32C (Castagnoli) per frame | Cheap disk/resume corruption guard; QUIC/TLS covers the wire. |
| Auth/pairing | Runpod API key → signaling server only; server validates via GraphQL `myself`, enforces same-account, brokers peer cert fingerprints | Leverages existing identity; API key never goes peer-to-peer; replaces PAKE. |
| Pairing scope | Same account only (policy-gated) | Simplest; reversible — widening to org is a policy change. |

---

## SP1 — Transport core

### Seam to SP2
The library entry point takes an **established `*quic.Conn`** plus the peer's
role. Session setup (dial, TLS certs, hole-punching) is injected by the caller.
SP1's own tests supply a trivial direct dialer with self-signed certs over
localhost.

### Public API (illustrative)
```go
package flux

func NewSession(conn *quic.Conn, opts ...Option) *Session
func (s *Session) Send(ctx context.Context, paths []string) (<-chan Progress, error)
func (s *Session) Receive(ctx context.Context, dest string) (<-chan Progress, error)

type Progress struct {
    File       string
    BytesDone  int64
    BytesTotal int64
    FilesDone  int
    FilesTotal int
}
type Option func(*config) // chunk size, stream count, hash algo, resume dir
```
One side calls `Send`, the other `Receive`; they negotiate over a control
stream. Progress is a channel the embedder consumes. Blocking ops respect `ctx`.

### Wire protocol
Streams over the one QUIC connection:
- **1 control stream** (bidirectional): negotiation + lifecycle.
- **N data streams** (unidirectional, sender→receiver): chunk frames.

Control exchange:
1. Sender → `Manifest`: ordered `{index, relPath, size, mode, fileHash}` +
   `chunkSize`, `hashAlgo`, 1-byte protocol version.
2. Receiver builds a **need-bitmap** per file from its resume dir, replies
   `NeedList`.
3. Transfer runs on data streams.
4. Receiver → per-file and overall `Complete`/`Error` after whole-file hash
   verification.

Control messages: length-prefixed, versioned.

Data frame (length-prefixed, little-endian):
```
{ fileIndex uint32, chunkIndex uint64, dataLen uint32, crc32c uint32, data[dataLen] }
```
`chunkIndex * chunkSize` = byte offset; receiver `pwrite`s there.

### Data flow (push with need-bitmap)
- **Scheduler** holds a work queue of `{fileIndex, chunkIndex}` seeded from the
  NeedList. N worker goroutines each own a data stream, pull work, `ReadAt` the
  chunk, frame it, write it. Overlaps disk reads, hashing, network.
- **Receiver** has N reader goroutines (one per data stream), decoding frames,
  `pwrite`-ing at the offset, updating the resume bitmap, emitting Progress.
- Back-pressure = QUIC stream flow control (no custom windowing).

### Resume
Receiver persists a resume record next to the destination:
```
{ protocolVersion, chunkSize, hashAlgo, files: [{ relPath, size, fileHash, receivedBitmap }] }
```
On restart: load it, validate the sender's `fileHash` still matches per file
(changed file → restart that file; unchanged → resume from bitmap). Delete the
record on overall completion. Partial files live as `.part` (preallocated).

### Integrity
- **Per-chunk CRC32C** on arrival; mismatch → chunk discarded (not marked),
  scheduler re-sends.
- **Whole-file BLAKE3** on the receiver, compared to the manifest `fileHash`.
- Files written to `.part`, atomically renamed into place only after the
  whole-file hash passes. A consumer never sees a corrupt/partial final file.

### Error handling (errors as values)
- Transient data-stream failure → in-flight chunks requeued, fresh stream,
  bounded retries. Control-stream drop is fatal to the session.
- Context cancellation → goroutines unwind, resume record flushed, `.part`
  files remain. No corruption.
- Hash/size mismatch → typed `*TransferError` (file, chunk, peer role), never
  swallowed.
- Connection-fatal → `Send`/`Receive` return wrapped error; Progress channel
  closes; caller decides whether to re-dial and resume.

### Testing
- **Unit:** chunker (offset math, last partial), need-bitmap diff, resume-record
  round-trip, frame encode/decode (incl. truncated/corrupt), CRC + hash.
- **Integration** (two in-process Sessions over real localhost QUIC,
  self-signed certs):
  - Happy path: transfer a directory tree → byte-identical + hashes match.
  - Kill mid-transfer, restart → only missing chunks re-sent, tree correct.
  - Corrupt a chunk in flight → CRC catches, re-sent.
  - Change a source file between runs → that file restarts, others resume.
  - Cancel via context → clean shutdown, valid resume record, no `.part`
    promoted.
  - Truncated/garbage frame → typed error, no panic.

---

## SP2 — Signaling + NAT traversal

### Components
- **Signaling server** (`cmd/flux-signal`): WebSocket endpoint. Peers connect,
  authenticate with a Runpod API key (validated server-side via GraphQL
  `myself`), join a **room** keyed by a short transfer code scoped to the
  account. Enforces same-account pairing policy. Relays ICE candidates and each
  peer's QUIC/TLS **cert fingerprint** between the two paired peers.
- **ICE agent** (library, `pkg/signal`): uses `pion/ice` to gather candidates
  (host, srflx via STUN, relay via TURN) and perform connectivity checks /
  hole-punching, yielding a single connected UDP path.
- **TURN fallback**: `pion/turn` relay (co-located with signaling or separate),
  used when direct hole-punching fails.
- **Cert brokering**: each peer generates an ephemeral self-signed cert; the
  signaling server conveys the peer's fingerprint to the other over the
  authenticated channel. QUIC TLS config verifies the remote cert against the
  brokered fingerprint → mutual authentication without PAKE or a CA.

### Flow
1. Both peers → signaling server with API key + transfer code.
2. Server validates keys (same account), pairs them in a room, exchanges
   fingerprints.
3. ICE gathers candidates, exchanges via server, connectivity checks →
   connected UDP socket (direct or TURN-relayed).
4. QUIC dialed/listened over that socket with fingerprint-pinned TLS → one
   `*quic.Conn`.
5. Hand the conn to SP1 `NewSession`. Sender calls `Send`, receiver `Receive`.

### Output
A function that, given (apiKey, transferCode, role), returns a connected
`*quic.Conn` ready for SP1 — the clean plug into SP1's seam.

### Auth validation
`POST` to Runpod GraphQL with the API key; query `myself { id }` (account id).
Both peers must resolve to the same account id. Key is accepted only over TLS to
the signaling server and never forwarded to the other peer.

### Testing
- Unit: room pairing logic, same-account policy, fingerprint exchange,
  candidate relay (mock transport).
- Integration: in-process signaling server + two ICE agents over loopback →
  establish a real QUIC conn, run a small SP1 transfer end-to-end. TURN path
  exercised against an in-process `pion/turn` server.
- Auth: mock Runpod GraphQL endpoint (httptest) for same-account accept and
  cross-account reject; real endpoint behind an env-gated test.

---

## SP3 — CLI + feature layer

### Commands
- `flux send [paths...] --code <code>` — gather paths, connect via SP2, `Send`.
- `flux recv <dest> --code <code>` — connect via SP2, `Receive` into dest.
- `flux signal` — run the signaling+TURN server (for self-hosting).
- Global config: `--signal-url`, `--stun`, `--turn`, API key via
  `RUNPOD_API_KEY` env (never a flag, to avoid shell history leakage).

### Features
- **Multi-receiver**: one sender, multiple receivers join the same code; sender
  fans out (each receiver is its own SP1 Session over its own conn). Deferred if
  time-constrained; single-receiver is the MVP.
- **Progress UI**: consume the Progress channel → a terminal progress bar
  (bytes, rate, ETA, per-file).
- **Resume**: automatic — re-running `recv` into the same dest resumes.

### Deploy
- `docker-compose.yml` + a one-command script to stand up signaling+TURN on a
  public host.
- `README.md` with the exact commands to run a real cross-NAT transfer and
  collect a report.

### Testing
- Unit: arg parsing, config resolution, env handling.
- Integration: spawn `flux signal`, `flux send`, `flux recv` as real
  subprocesses on localhost → transfer a tree, assert byte-identical + resume.
- E2E harness: a script the user runs to verify on their own machine
  (cross-process) and, with infra, cross-NAT.

## Verification deliverables for the user
1. `go test ./...` — full unit + integration suite (local, no infra).
2. A local cross-process E2E script (`scripts/e2e-local.sh`) they run to see a
   real transfer with progress + resume.
3. A deploy + cross-NAT test script (`scripts/e2e-nat.sh`) requiring a public
   host + `RUNPOD_API_KEY` — the true real-world run.
4. Reports from real runs (local fully; cross-NAT contingent on their infra).
