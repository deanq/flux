# Flux transfer benchmark — results

Live Runpod benchmark, 2026-10-08. Two `cpu3c-2-4` public-IP CPU pods, payloads
RAM-backed (`/dev/shm`) to isolate network + CPU from the pods' ~85 MiB/s
container disk. Methodology and reproduction: [`README.md`](README.md). Raw data:
`bench/results/samedc.json`, `bench/results/crossdc.json`.

## TL;DR (honest)

This benchmark set out to show Flux's multi-stream QUIC beating single-stream
tools. **It did not** — and that is the useful result:

- **Flux is currently slower and less reliable than scp/rsync/rclone over a real
  network**, even same-datacenter. When its connection holds it moves ~80 MiB/s;
  it also fails outright on a significant fraction of transfers.
- **scp/rsync/rclone are fast and 100% reliable** here (rclone led at ~187 MiB/s
  same-DC).
- Over a **transatlantic** path, scp/rsync/rclone plateau at ~13 MiB/s — not a
  network limit (raw TCP hit 231 MiB/s) but **OpenSSH's own channel window**.
  Flux *should* win this case; instead it was too unreliable over Runpod's
  public-UDP path to complete the matrix.

The benchmark caught real Flux gaps that the localhost test suite cannot: a
throughput ceiling around 80 MiB/s on a small CPU pod and intermittent QUIC
connection failures under sustained real-network load. See
[What this means for Flux](#what-this-means-for-flux).

## Same datacenter (US-KS-2 ↔ US-KS-2)

Low-RTT, RAM-backed. iperf3 raw-TCP ceiling: **316 MiB/s**.

| tool | 512 MiB (MiB/s) | 1 GiB (MiB/s) | completed | notes |
|------|-----------------|---------------|-----------|-------|
| rclone | **156.7** | **187.3** | 6/6 | SFTP, fastest & reliable |
| scp | 110.9 | 129.8 | 6/6 | reliable |
| rsync | 99.9 | 114.8 | 6/6 | reliable |
| **flux** | 76.7 | 81.7 | **3/6** | slowest; failed half the reps |
| croc | — | — | 0/6 | self-relay unreachable through DNAT (see findings) |

(Medians of the completed reps.)

## Cross datacenter (EU-RO-1 ↔ US-KS-2, transatlantic)

~100 ms RTT, RAM-backed. iperf3 raw-TCP ceiling: **231 MiB/s**.

| tool | 512 MiB (MiB/s) | 1 GiB (MiB/s) | completed | notes |
|------|-----------------|---------------|-----------|-------|
| scp | 12.8 | 13.5 | 6/6 | SSH-window-capped, not network-capped |
| rsync | 12.5 | 13.4 | 6/6 | same |
| rclone | 12.8 | 12.5 | 6/6 | same |
| **flux** | — | — | **0/6** | QUIC unreliable over Runpod public-UDP DNAT* |
| croc | — | — | 0/6 | self-relay unreachable through DNAT |

\* In separate 2-rep validation runs flux completed 1/2 at **28.1 MiB/s** — i.e.
~2× scp when it works — but it could not complete a single rep of the 3-rep
matrix. Treat flux cross-DC as "occasionally ~2× scp, mostly fails."

## Why scp is slow on the WAN (and raw TCP isn't)

Cross-DC, `iperf3` (one raw TCP stream) reached 231 MiB/s on the exact path where
`scp`/`rsync`/`rclone` plateaued at ~13 MiB/s. The bottleneck is **OpenSSH's
internal channel flow-control window**, which is small and RTT-bound — not TCP,
not the network. This ~18× gap between raw TCP and SSH-tunnelled tools is the
headroom a large-window / multi-stream transport is meant to capture. Flux is
architected to capture it but, in its current state, can't do so reliably over
this path.

## Reliability

| tool | attempts | completed | failed |
|------|----------|-----------|--------|
| scp | 12 | 12 | 0 |
| rsync | 12 | 12 | 0 |
| rclone | 12 | 12 | 0 |
| flux | 12 | 3 | 9 |
| croc | 12 | 0 | 12 |

All *completed* transfers were verified byte-identical (sha256). Failed and
unverified transfers are excluded from the medians.

## Runpod networking findings

Driving a UDP/QUIC tool between Runpod pods surfaced several non-obvious facts
(also in [`README.md`](README.md)):

- **Public UDP exists via DNAT.** `support_public_ip=True` + an `N/udp` port
  yields a public `ip:port` that DNATs to the container (`isIpPublic`).
- **QUIC GSO must be disabled cross-DC** (`QUIC_GO_DISABLE_GSO=true`) — coalesced
  UDP sends get black-holed through the DNAT; without it the handshake succeeds
  then the connection stalls.
- **The public-UDP path is lossy/policed** relative to TCP. Even with GSO off,
  Flux's QUIC was unreliable cross-DC while TCP tools were rock-solid — consistent
  with UDP being treated differently from TCP across Runpod public IPs.
- **croc's self-hosted relay doesn't work through the DNAT**: the relay advertises
  its *container* ports, which the peer can't reach via the public mapping, so the
  client falls back / fails. croc's normal mode (its public relay) wasn't used to
  keep the path comparable.
- **scp's limiter is the SSH window, not TCP** (see above).

## What this means for Flux

The benchmark is more valuable for what it exposed than for a headline win:

1. **Throughput ceiling (~80 MiB/s) on a 2-vCPU pod, same-DC, RAM-to-RAM.** scp
   (130) and rclone (187) on the same hardware show the ceiling is Flux's
   software, not the machine — likely per-chunk overhead in the
   scheduler/framing/CRC/hashing path. Worth profiling.
2. **Intermittent connection failures under load** (9/12 overall). The localhost
   test suite never sees real loss/reordering; these only appear on the wire. The
   failing reps start at 2–8 MiB/s and die — a stalled/collapsed QUIC connection,
   not a clean error. Needs root-causing (congestion/loss handling, the single
   shared connection, or an app-level stall under backpressure).
3. **WAN window tuning needs care.** Naively raising QUIC receive windows to
   256 MB *regressed* reliability on lossy paths (it was reverted). A measured,
   auto-tuned approach — validated against loss — is the right follow-up.
4. **Direct QUIC needs a clean UDP path.** On Runpod cross-DC, that means Flux's
   ICE/TURN path (not benchmarked here — it would add relay hops), or a network
   where UDP isn't policed.

Until (1) and (2) are addressed, Flux does not beat the incumbents on throughput
or reliability in this environment. That is the honest state today.

## Reproduce

```sh
cp bench/.env.example bench/.env           # add RUNPOD_API_KEY
make bench-smoke                           # cheap same-DC flux+scp sanity
make bench                                 # full matrix (tears down automatically)
make bench-down                            # safety net
# knobs: BENCH_CROSS=0/1, BENCH_DCS=..., BENCH_SIZES_MIB=512,1024,
#        BENCH_TOOLS=flux,scp,..., BENCH_REPS=3, BENCH_DISABLE_GSO=1
uv run python bench/report.py              # regenerate a single-run table
```
