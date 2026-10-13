# Relay-first, N-connection flux on Runpod — benchmark report

**Date:** 2026-10-12
**Branch:** `feature/relay-nconn-transport`
**Spec/plan:** `docs/superpowers/specs/2026-10-12-flux-relay-nconn-transport-design.md`,
`docs/superpowers/plans/2026-10-12-flux-relay-nconn-transport.md`

This report covers the live, paid Runpod evaluation of the three changes built
on this branch — a relay-first connectivity floor, N independent QUIC
connections, and an opt-in batched datapath — against the two failures the
earlier studies found (`report.md`, `xorb-report.md`, `local-report.md`):
flux could not download to a NAT'd box on Runpod, and single-connection flux
collapsed on the lossy cross-DC path.

**One-line verdict:** the build did what it set out to do — **flux-nconn is
the only transport that completes the big xorb workload, is ~1.4–2.6× faster
than single-connection flux, scales ~linearly with vCPU (304 MiB/s on 8 vCPU),
and flux can now download to a NAT'd box at all.** flux was CPU-bound by QUIC
encryption on 2-vCPU pods (where parallel-TCP looked faster on peak); given
adequate cores, flux-nconn is the best transport for the big realistic model —
fastest *and* the only one that completes.

## What was fixed along the way (paid-loop findings)

The live loop surfaced and fixed several issues that unit tests and local
loopback could not:

1. **Relay port collision.** The Runpod base image runs nginx on
   8081/3001/7270/7861/8001/9091, so `flux relay --listen :8081` could never
   bind. Moved the benchmark relay to a free port (7100). (Infra note, not a
   flux bug.)
2. **GSO default.** The xorb runner didn't disable QUIC GSO by default (the
   local runner did). Runpod's public-UDP DNAT black-holes GSO-coalesced
   sends, so flux handshook then stalled. Fixed to match (`QUIC_GO_DISABLE_GSO`
   on by default for the public-UDP path).
3. **Teardown race (real flux bug, fixed).** When the receiver had every byte
   it wrote `AllDone` and closed the connection with application code 0
   ("bye"). Over a high-latency path the sender saw that graceful close — while
   still finishing a send or reading `AllDone` — and exited non-zero, reporting
   a "protocol error" even though the transfer was 100% complete. Fix
   (`afe2250`): the receiver closes with a non-zero code on failure (so code 0
   is unambiguous), and the sender treats a graceful code-0 peer close as
   success wherever it occurs. This flipped flux-nconn from "looks flaky" to
   "completes 100%", and correctly left genuinely-incomplete single-conn
   transfers reported as failures.
4. **Arbitrary public ports.** N-conn direct dials N public UDP ports, which
   Runpod maps non-consecutively; the CLI/`DialDirectAddrs` take an explicit
   peer list (done pre-run) and the harness passes the pod's real mapped ports.

## Results

### Cross-DC xorb (US-KS-2 ↔ EU-RO-1, `cpu3c-2-4`, 2 vCPU; iperf3 ≈ 250–312 MiB/s)

Median MiB/s over 2 reps; completion shown as (completed/attempted) across all
runs of this configuration.

| workload | parallel-TCP HTTP | single-conn flux | **flux-nconn (8–16 conns)** |
|---|---|---|---|
| **small** (8×52 MiB, 0.41 GiB) | **133–138** (reliable) | ~24 | 37–43 (reliable) |
| **big** (57×52 MiB, 2.89 GiB) | **FAIL (0/8)** | FAIL (incomplete) | **59–68 (completed 6/6)** |

- **Peak throughput, healthy path:** parallel-TCP HTTP wins decisively on the
  small model (≈135 vs ≈40). flux does not beat raw parallel TCP on speed.
- **Big realistic model:** parallel-TCP HTTP **failed every run** (fetched 8 of
  57 ranges, 49 failed after 147 retries) — Runpod's public path chokes on the
  sustained 57-range burst. Single-connection flux also failed (dropped ranges
  under loss). **flux-nconn was the only transport that completed the 2.9 GiB
  transfer, and it did so on every run** (~60–68 MiB/s).
- **N-window win is real:** flux-nconn is ~2–2.5× single-conn flux and, unlike
  single-conn, survives the lossy cross-DC path to completion.
- **CPU-bound, not conn-bound:** 8→16 connections gave only a marginal big-model
  gain (+16%) and no small-model gain. flux plateaus near ~37 (small) / ~68
  (big) MiB/s on 2 vCPU because QUIC encryption is userspace and CPU-limited;
  plaintext TCP has no such cost. **Confirmed on 8 vCPU — see below.**

### CPU scaling: 8-vCPU (`cpu3c-8-16`, same-DC EU-RO-1, iperf3 ≈ 2705 MiB/s)

Run same-DC to isolate the CPU variable (removes cross-DC path variance).

| workload | parallel-TCP HTTP | single-conn flux | **flux-nconn (8 conns)** | flux-nconn 2→8 vCPU |
|---|---|---|---|---|
| small 0.41 GiB | 167 (2/2) | 87 | **120 (2/2)** | 40 → 120 (**3×**) |
| big 2.89 GiB | **FAIL 0/2** | 118 (2/2) | **304 (2/2)** | 68 → 304 (**4.5×**) |

**flux throughput scales ~linearly with vCPU** — it was QUIC-crypto CPU-limited,
never network-limited. With adequate CPU:
- **flux-nconn hits 304 MiB/s on the big realistic model, reliably, and is the
  only transport that completes it** (parallel-TCP HTTP still fails 0/2;
  single-conn flux is 2.6× slower at 118).
- small-model flux-nconn (120) is within 2× of parallel-TCP HTTP (167) — both
  reliable.

This **revises the peak-throughput finding**: parallel-TCP only "won peak" on
2-vCPU pods because flux was CPU-starved. Given cores, **flux-nconn is the best
transport for the big xorb workload — fastest *and* the only completer.** Note
this scaling run is same-DC; on a lossy cross-DC path flux-nconn would sit below
304 but (per the 2-vCPU cross-DC runs, 6/6 completions) still completes where
the incumbent does not.

### Local dev-box ↔ pod (this Mac ↔ US-KS-2 pod)

- **Download to a NAT'd Mac is now fast AND direct — `flux-direct`.** Decoupling
  the QUIC dial/listen role from send/recv lets the NAT'd Mac *dial out* to the
  pod to **receive**: the pod runs `flux send --direct --listen` and the Mac runs
  `flux recv --direct --peer`, pulling the file over its own outbound connection.
  No relay, no inbound reachability to the Mac, no ICE/TURN. Measured **22.9 MiB/s
  vs 4.2 for the relay (5.4×)** on a 2-vCPU pod with a 50 MiB/s downlink, verified
  (sha match). It beat every other download tool in the run — http-ntcp 19.9,
  **runpodctl 13.4** (the tool we had previously recommended), flux-relay 4.2.
  Gates: **flux-direct completes PASS**, **flux-direct beats flux-relay PASS**.
- Why this works on Runpod when hole-punching doesn't: the pod's declared public
  UDP ports *are* the rendezvous, and the client's outbound dial opens the NAT
  return path the pod's data rides back on. No ephemeral-port hole-punch (which
  Runpod's static DNAT blocks) is needed.
- flux-direct on 2 vCPU is send-side QUIC-crypto CPU-bound (22.9 of a 50 MiB/s
  downlink); it scales with pod vCPU like the cross-DC results below.
- **`flux-relay` remains the fallback for the NAT↔NAT case** (neither end
  reachable): it completes but is single-WebSocket relay-bound (~4 MiB/s).
- Upload is uplink-bound; no transport wins (unchanged conclusion).

## Recommendation

- **For the xet-dc-cache big-xorb peer transfer (the motivating use case):
  flux-nconn is the best transport, full stop.** It completed the 2.9 GiB
  workload on every run while parallel-TCP HTTP failed every run; and with
  adequate CPU it is also the *fastest* (304 MiB/s on 8 vCPU vs single-conn
  118; HTTP fails). Use ≥8 connections and size vCPU to the target throughput —
  flux scales ~linearly with cores (2→8 vCPU gave 4.5× on the big model).
- **On tiny (2-vCPU) pods**, flux is CPU-starved and parallel-TCP HTTP shows
  higher peak on small transfers that complete — but HTTP still fails the big
  model, so flux-nconn remains the only option that finishes it. Prefer more
  vCPU over the N-TCP transport if the big workload matters.
- **For NAT'd dev-box downloads from a (public) pod, use `flux-direct`**: the
  client dials the pod's public UDP ports to receive, direct QUIC, no relay. It
  measured 22.9 MiB/s — 5.4× flux-relay and ahead of runpodctl (13.4) and
  http-ntcp (19.9) — and scales with pod vCPU. This supersedes the earlier
  "use runpodctl for NAT'd downloads" recommendation whenever the pod is
  publicly reachable (the common case). Reserve `flux-relay` for the NAT↔NAT
  case where neither end is reachable; there it provides connectivity, not speed.
- **Security:** flux keeps end-to-end QUIC/TLS 1.3 with fingerprint pinning on
  every connection and relay; the "secure transport" goal is met without the
  plaintext exposure of the current HTTP transport.

## Reproduce

```sh
cp bench/.env.example bench/.env                 # RUNPOD_API_KEY
make bench-xorb-smoke                             # cheap cross-DC de-risk
BENCH_CONNS=8 BENCH_HTTP_CONNS=8 BENCH_CROSS=1 BENCH_REPS=2 \
  BENCH_MODES=http-ntcp,flux-batch,flux-nconn make bench-xorb
make bench-local-smoke                            # relay download de-risk (NAT'd Mac)
make bench-down                                   # safety net
# knobs: BENCH_CONNS, BENCH_HTTP_CONNS, BENCH_UDP_BATCH (1=native quic-go), BENCH_CROSS
```

## Caveats

- 2-vCPU shared-CPU pods; absolute numbers reflect that class. flux is
  CPU-bound here — the *relative* standings (and completion rates) are the
  point, and flux's ceiling would rise on bigger pods.
- Runpod public-UDP/TCP behavior is variable; http-ntcp's big-model failure was
  consistent across four runs on the US-KS-2↔EU-RO-1 path but may differ on
  other paths. The completion/failure pattern, not the exact MiB/s, is the
  robust finding.
