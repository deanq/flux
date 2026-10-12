# Flux relay-first, N-connection, batched transport — Design

**Status:** Draft for review
**Date:** 2026-10-12
**Author:** dean.quinanola@runpod.io (with Claude)
**Supersedes nothing; extends:** `docs/superpowers/specs/2026-10-07-flux-design.md`

## Motivation

Three live benchmark studies (`docs/benchmarks/report.md`, `xorb-report.md`,
`local-report.md`) found flux's transport failing or losing badly on real
Runpod networks. The failures trace to three architectural choices, each the
opposite of what a robust UDP transport (Tailscale/WireGuard) does:

1. **Direct-or-hang connectivity.** flux's receiver listens and the sender
   dials; if a direct path can't form it falls back to ICE/TURN, which needs
   ephemeral UDP ports that Runpod's static DNAT never forwards. Result:
   `flux recv` to a NAT'd box hangs ~150s then dies (download pod→dev-box is
   impossible on Runpod today; cross-DC completes only ~1/3 of the time).
   Tailscale instead **starts on a relay (DERP) reached outbound over
   HTTPS/443**, is usable immediately, and upgrades to direct in the
   background — connectivity is a floor, not a precondition.

2. **One QUIC connection = one congestion window.** A single reliable QUIC
   stream throttles the whole transfer to `window/RTT` and collapses under
   loss (0.5% loss @100ms took it 39→0.3 MiB/s). xet-dc-cache's incumbent
   N-parallel-TCP transport beat single-conn flux **13–18×** cross-DC
   precisely because it has N independent congestion windows. WireGuard is a
   dumb datagram pipe that carries the application's N flows, so it never has
   this single-window problem.

3. **No UDP datapath engineering.** flux had to disable GSO on Runpod's
   cross-DC DNAT path and sat CPU-bound at ~80 MiB/s on 2 vCPU. Tailscale's
   wireguard-go uses UDP GSO/GRO + `sendmmsg`/`recvmmsg` batching for a
   2.2–4× datapath win (past 10 Gb/s).

This design fixes all three **as an evolution of flux** (not a WireGuard
pivot): flux stays the reliability + crypto layer; we add a relay-first
connectivity floor, N independent QUIC connections, and a batched datapath.

## Guiding principle

**Connectivity is a floor you stand on immediately; speed is an upgrade
layered on top — never a precondition.** Every design choice below follows
from this inversion of flux's current direct-or-hang model.

## Goals

- `flux recv` to a NAT'd client on Runpod **completes** (today: hangs).
- Cross-DC transfers **complete reliably** (today: ~1/3) and survive ≥0.5%
  loss @100ms without collapse.
- Throughput within ~2× of xet's N-parallel-TCP HTTP on the cross-DC xorb
  workload (today: 13–18× slower).
- No regression to the existing `--direct` same-DC/LAN fast path.

## Prior art: relationship to Thruflux

flux was originally inspired by Thruflux
(https://github.com/samsungplay/Thruflux), and the 2026-10-07 design borrowed
its NAT model wholesale. This spec **keeps** what Thruflux got right and
**deliberately diverges** in the two places our benchmarks proved that model
fails on Runpod.

Keep (shared with Thruflux):
- QUIC-over-UDP transport with end-to-end encryption.
- Large, tunable flow-control windows and UDP buffers for high-BDP paths.
- "Prefer direct for throughput; relay when direct is unavailable."

Diverge (this is the point of the work):
- **NAT: Thruflux is hole-punch-first with TURN fallback; we are
  relay-first with background upgrade to direct.** Thruflux assumes
  hole-punching usually succeeds and TURN is a rare exception. On Runpod's
  static DNAT that assumption is false — ICE/TURN ephemeral ports are never
  forwarded, so the "fallback" never arrives and `flux recv` hangs. We make a
  DERP-like relay (reached *outbound* over WSS/443, which DNAT always allows)
  the connectivity floor, and treat direct as the upgrade. We also replace
  **TURN** (same ephemeral-port problem) with an opaque datagram forwarder.
- **Congestion: Thruflux is multi-stream over ONE connection; we use N
  independent connections.** Multiple QUIC streams still share one
  connection's congestion window and loss recovery — which is flux's current
  design and exactly what collapsed 39→0.3 MiB/s at 0.5% loss @100ms.
  Thruflux therefore does *not* solve fix #2; N connections (N windows) is a
  conscious departure.

Adopt from Thruflux (folded into this spec):
- Its tunable surface — `--udp-buffer-bytes`, max-streams-per-conn, and a
  connection-count knob — mapped onto our CLI (see §5) for operator parity.
- Its published relay cost (TURN-relayed 10 GiB in 5m40s vs 2m20s direct,
  ~2.4×) is real-world support for our "relay is correctness, not speed"
  tradeoff (see Tradeoffs).

Note Thruflux is C++ (msquic-class performance); flux is Go, so our datapath
parity comes from batched syscalls (§4) rather than a faster QUIC core.

## Non-goals (YAGNI)

- No WireGuard pivot; flux remains the reliability layer carrying its own
  QUIC streams.
- No N-independent-window speed *over the relay*. The relay is a correctness
  floor; multiple logical conns multiplex over its one WebSocket/TCP and
  share that one window. N independent windows are realized only on the
  direct UDP path (see Tradeoffs).
- No new crypto. Keep fingerprint-pinned TLS 1.3 end-to-end.
- No multipath/path-aggregation across relay + direct simultaneously.

## Global constraints

- Module: `github.com/runpod/flux`; Go toolchain as in `go.mod` (do not raise
  the version floor).
- End-to-end QUIC/TLS 1.3 with peer-certificate **fingerprint pinning** is
  preserved on every path; the relay forwards only opaque, already-encrypted
  datagrams and never holds a key or sees plaintext.
- Runpod API key is sent **only** to the signaling/relay server (never
  peer-to-peer), exactly as today.
- `QUIC_GO_DISABLE_GSO` remains the middlebox escape hatch; GSO stays on by
  default, off for hostile paths (Runpod cross-DC DNAT).
- Never print key material or secret values. Credentials come from
  `bench/.env` (sourced from `xet-dc-cache/runpod_testbed/.env`); the harness
  must not scan the filesystem for secrets.
- Every paid benchmark path tears pods down in a `finally` plus the
  `make bench-down` safety net.

## Architecture overview

```
                 ┌───────────────── relay server (public, HTTPS/443) ────────┐
                 │  pkg/relay: pairs 2 peers by room code (Runpod-auth'd),    │
                 │  forwards opaque encrypted datagrams by destination.       │
                 └───────────▲───────────────────────────────▲───────────────┘
            outbound WS/TLS   │                               │ outbound WS/TLS
                 ┌────────────┴───────────┐       ┌───────────┴────────────┐
                 │ peer A (sender)         │       │ peer B (receiver)      │
                 │ switchConn ×N           │       │ switchConn ×N          │
                 │  relay path  ──────────────────────────────▶ (floor)    │
                 │  direct path ──── STUN + hole-punch ───▶ UDP ×N (upgrade)│
                 │ multiConn: N *quic.Conn (N cwnd on direct)              │
                 │ pkg/flux session: control on conn[0], data striped      │
                 └─────────────────────────┘       └────────────────────────┘
```

A `switchConn` is a `net.PacketConn` that QUIC runs over. It routes datagrams
to the **relay path** first (usable immediately) and flips to the **direct
path** once STUN + hole-punch validates it. QUIC sees one stable virtual
remote address and is oblivious to the swap — the same technique `packetConn`
already uses to hide a pion `*ice.Conn` today.

`multiConn` holds N such QUIC connections and satisfies the existing
`sendConn`/`recvConn` seams in `pkg/flux`, so the scheduler, framing, and
need-bitmap protocol are untouched: data uni-streams round-robin across the
N conns (N congestion windows on the direct path), control rides `conn[0]`.

## Components and file structure

### 1. `pkg/relay` (new) — the connectivity floor

`pkg/relay/server.go`
- `type Server struct{ validator runpodauth.Validator; ... }`
- `func New(v runpodauth.Validator) *Server`
- `func (s *Server) Handler() http.Handler` serving `/relay` over
  `coder/websocket`, mirroring `signalserver`'s auth + room model
  (`accountID\x00code` room key, two peers max, same-account pairing).
- Forwarding: each inbound binary WebSocket message is a framed datagram
  `{dstRole, connID, payload}`; the server looks up the partner peer in the
  room and enqueues `{connID, payload}` to it. The server treats `payload`
  as opaque bytes. No plaintext, no QUIC awareness.
- Backpressure/drop policy mirrors `signalserver.peer.enqueue` (bounded
  channel, drop-oldest on overflow; QUIC's own loss recovery tolerates it).

`pkg/relay/client.go`
- `type Client` — dials the relay over WebSocket with the API key, joins a
  room, and exposes `ReadFrom`/`WriteTo`-style datagram I/O per `connID` so a
  `switchConn` can use it as its relay path. N logical conns share one
  WebSocket, demultiplexed by `connID`.

Reuse: `runpodauth`, `coder/websocket`, and the room/pairing logic are lifted
from `signalserver` (extract a shared `roomset` helper rather than
copy-paste — the two servers are the same pairing with different payload
handling).

### 2. `pkg/connect` — relay-first establishment + switchable path

`pkg/connect/switchconn.go` (new)
- `type switchConn struct` implementing `net.PacketConn`.
- Starts with `active = relayPath`. A background goroutine runs STUN +
  hole-punch (reusing the existing pion ICE agent, but **not** as the gate);
  on the first validated direct datagram it atomically sets
  `active = directPath`. If the direct path is silent for a keepalive
  interval, it reverts to relay.
- `ReadFrom` merges datagrams from whichever path(s) are live; `WriteTo`
  sends on `active`. QUIC's stable virtual remote addr is returned from
  `ReadFrom` regardless of path.

`pkg/connect/connect.go` (modified)
- `Connect` becomes relay-first: bring up the relay path, return the QUIC
  conn as soon as it is usable over relay, and let `switchConn` upgrade in
  the background. ICE failure is no longer fatal — it just means we stay on
  the relay floor.
- Config gains `RelayURL string` (ws(s):// of the relay). STUN stays; TURN
  becomes optional/legacy (the relay supersedes TURN's role).

`pkg/connect` multi-connection entry points (new)
- `func ConnectMulti(ctx, cfg Config, n int) ([]*quic.Conn, error)` — brings
  up N switchConn-backed QUIC conns: N direct 4-tuples once upgraded, all N
  multiplexed over the single relay while on the floor.
- `func DialDirectMulti(ctx, addr, cert, peerFP, n) ([]*quic.Conn, error)`
  and `func ListenDirectMulti(ctx, udpAddr, cert, peerFP, n) ([]*quic.Conn,
  error)` for `--direct` mode (benchmark + reachable peers). `n == 1`
  reproduces today's behavior.

### 3. `pkg/flux` — N connections behind the existing seam

`pkg/flux/multiconn.go` (new)
- `type multiConn struct{ conns []*quic.Conn; rr uint64 }`.
- Implements `sendConn`: `openControl` → `conns[0].OpenStreamSync`;
  `openData` → `conns[atomic rr++ % N].OpenUniStreamSync`.
- Implements `recvConn`: `acceptControl` → `conns[0].AcceptStream`;
  `acceptData` → fan-in goroutines, one per conn calling `AcceptUniStream`,
  funneled into a single channel drained by `acceptData`. Close cancels all.
- Frames already carry `fileIndex`/`chunkIndex` (`pkg/flux/frame.go`), so
  stream arrival order across conns does not matter.

`pkg/flux/session.go` (modified)
- `NewSession(conns []*quic.Conn, opts ...Option)` (single-conn callers pass
  a 1-element slice). Internally builds `quicConn` when `len==1` (unchanged
  path) or `multiConn` when `len>1`. Scheduler/sender/receiver untouched.

### 4. Datapath — batched syscalls (last, smallest)

`pkg/connect/batchconn.go` (new)
- Wrap the direct and relay UDP sockets with `golang.org/x/net/ipv4`
  `ReadBatch`/`WriteBatch` (`recvmmsg`/`sendmmsg`) and reused buffer rings.
- GSO stays delegated to quic-go; `QUIC_GO_DISABLE_GSO` honored. Applied on
  both darwin/arm64 (dev) and linux-amd64 (pods); batch size behind an env
  knob with a safe default.

### 5. `cmd/flux` — wiring

- New flags: `--relay-url`, `--conns N` (default N chosen from a small
  constant, e.g. 4–8, env-overridable `FLUX_CONNS`). For operator parity with
  Thruflux's tunable surface: `--udp-buffer-bytes` (default 8 MiB, matching
  Thruflux) and `--max-streams-per-conn` (streams opened per connection); the
  existing `FLUX_QUIC_{CONN,STREAM}_WINDOW_MB` windows stay. `--conns` is our
  connection-count analog of Thruflux's `--total-streams`, at connection
  granularity so each adds an independent congestion window rather than
  another stream on a shared one.
- New subcommand `flux relay --listen` (runs `pkg/relay.Server`), analogous
  to `flux signal`. `--dev` accepts any API key for local runs.
- `flux send/recv` and `--direct` paths use the `*Multi` entry points.

## Data flow (download pod→NAT'd dev box, the headline fix)

1. Dev box (receiver) and pod (sender) each dial the **relay** outbound over
   WSS/443 and join the same room — both succeed through NAT/DNAT because the
   connection is outbound.
2. N QUIC conns come up **over the relay immediately**; the flux session
   starts transferring. No hang.
3. In the background each `switchConn` tries STUN + hole-punch. On Runpod the
   pod has a mapped public UDP port, so the dev box→pod direction may validate
   and upgrade to direct; if nothing validates, the transfer **completes over
   the relay** anyway (correctness floor holds).

## Tradeoffs (explicit)

- **Relay is correctness, not speed.** On the relay floor, N logical conns
  share one WebSocket/TCP window, so you do *not* get N independent windows
  there. You get them on the direct UDP path. This is deliberate: a completed
  transfer at relay speed beats a 150s hang, and the common Runpod pod↔pod
  case upgrades to direct. A future multipath relay is out of scope.
  Thruflux's own numbers bound the cost: its TURN-relayed 10 GiB transfer ran
  5m40s vs 2m20s direct (~2.4× slower) yet stayed competitive with
  traditional tools — i.e., a relay-speed completion is an acceptable floor,
  and the hang we are replacing is not.
- **Relay bandwidth cost.** Traffic that stays on the relay consumes relay
  egress. Acceptable for a fallback; document that the relay should be placed
  on a fat link and that direct is the expected steady state.
- **N connections cost N handshakes + N sockets.** Bounded by a small default
  N (4–8). Each conn uses the BDP-sized windows already tuned in
  `quicConfig`; N× memory is well within a 4 GB pod at N≤8 (the 256 MiB
  single-window setting that OOM'd is unrelated and stays reverted).

## Testing strategy

Unit + local (free, every task is TDD):
- `multiConn` striping: extend the in-memory transport to N peers; assert
  data streams distribute across conns and a transfer reassembles
  byte-identically. (Pins fix #2 mechanics.)
- `pkg/relay` forwarding: two in-process clients, assert datagrams route by
  room + `connID` and that an unknown/partnerless datagram is dropped, not
  fatal.
- `switchConn` upgrade: loopback test proving a live QUIC transfer **survives
  a mid-stream relay→direct flip** and vice-versa (revert on silence).
- Loopback NAT sim: receiver with **no inbound reachability** completes a
  transfer via relay. (Pins fix #1 — the download-hang fix.)
- `FLUX_WANSIM` loss/delay (existing harness): assert **N-conn completes and
  holds throughput at 0.5% loss @100ms where 1-conn collapsed**. (Pins fix #2
  loss-resilience — the core regression gate.)

Paid Runpod gate (final task, the proof bar chosen for this work):
- `make bench-xorb` + `make bench-local` extended to exercise relay-first +
  `--conns N`, asserting the three previously-failing outcomes now pass:
  - cross-DC transfer **completes** (was 0/6);
  - **download pod→NAT'd box completes** (was a 150s hang);
  - cross-DC xorb throughput **within ~2× of N-TCP HTTP** (was 13–18× slower).
- Keep the **single-conn flux baseline** in the matrix so the N-conn delta is
  measured, not asserted in a vacuum.
- Always tears pods down.

## Review focus (inputs the tests above don't exercise)

- **Relay partner leaves mid-transfer:** sender's datagrams must not block or
  panic; QUIC should see path loss and `switchConn` should hold/retry, not
  wedge. Pinned in the `pkg/relay` forwarding task (partner-absent case).
- **Direct path validates then dies (flaps):** `switchConn` must revert to
  relay without killing the QUIC conn. Pinned in the `switchConn` task
  (revert-on-silence case).
- **N mismatch between peers** (`--conns 8` vs `--conns 4`): the control
  channel negotiates N down to `min`; assert no deadlock when one side opens
  fewer data conns. Pinned in the `multiConn` task.
- **Relay auth failure / wrong room:** client surfaces an actionable error
  and does not fall through to an unauthenticated transfer. Pinned in the
  relay client task.
- **GSO on a hostile middlebox with batching enabled:** `QUIC_GO_DISABLE_GSO`
  still takes effect when `batchconn` is active (batching and GSO-disable are
  independent). Pinned in the `batchconn` task.

## Rollout / reversibility

Each component is independently landable and testable. `--conns 1` with no
`--relay-url` reproduces today's single-conn direct behavior exactly, so the
change is reversible by flag. The relay is an additive public service; not
running one simply means direct-only (today's behavior).
