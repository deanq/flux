# Flux transfer benchmark — results

Live Runpod benchmark + a controlled local WAN simulation, 2026-10-08. Runpod
pods are `cpu3c-2-4` public-IP CPU pods; payloads are RAM-backed (`/dev/shm`) to
isolate network + CPU from the pods' ~85 MiB/s container disk. Methodology and
reproduction: [`README.md`](README.md). Raw data: `bench/results/samedc.json`,
`bench/results/crossdc.json`.

## TL;DR

- **Flux's transport is sound and, when its connection holds, ~2× faster than the
  SSH-based tools on a WAN.** On a clean 100 ms path (local sim) it does
  **38 MiB/s**; across Runpod datacenters it hit **21–28 MiB/s vs scp/rsync/rclone's
  ~13**.
- **But a single QUIC connection is very loss-sensitive, and Runpod's public-UDP
  path is lossy, so flux only completed ~1/3 of cross-DC transfers.** Controlled
  sim: 0.5% loss at 100 ms collapses flux from 38 → 0.3 MiB/s.
- **scp/rsync/rclone are 100% reliable but capped at ~13 MiB/s on the WAN** — by
  OpenSSH's channel window, not the network (raw TCP ceiling was 337 MiB/s).
- **Same datacenter, flux moves ~80 MiB/s**; rclone/scp lead (~130–187) because
  flux's per-chunk path is CPU-heavier on a 2-vCPU pod.

Net: flux is faster when it works and architecturally right for the WAN gap SSH
tools leave on the table, but its single-connection loss-resilience needs work
before it's dependable on a lossy path. Concrete next steps at the bottom.

## 1. Controlled WAN simulation (local, `TestWANSim`)

Real QUIC through an order-preserving UDP relay that injects RTT and loss — no
pods, fully repeatable. This isolates the transport from Runpod's path quirks.

| condition | flux throughput |
|-----------|-----------------|
| 1 ms RTT, 0 loss | 66 MiB/s |
| 100 ms RTT, 0 loss, 2 MiB window | 11 MiB/s |
| **100 ms RTT, 0 loss, 32 MiB window** | **39 MiB/s** |
| 200 ms RTT, 0 loss | 13 MiB/s |
| **100 ms RTT, 0.5% loss** | **0.3 MiB/s** |

Two findings: (a) throughput is set by the QUIC receive window vs the
bandwidth-delay product — the default windows throttled a single connection to
<1 MiB/s at 100 ms; BDP-sized windows (now the default, `pkg/connect`) fixed it.
(b) A single connection collapses under even light loss — the loss-recovery
behavior, not the window, is the remaining limiter.

## 2. Same datacenter (US-KS-2 ↔ US-KS-2)

Low-RTT, RAM-backed. iperf3 raw-TCP ceiling: **316 MiB/s**.

| tool | 512 MiB | 1 GiB | completed |
|------|---------|-------|-----------|
| rclone | 156.7 | 187.3 | 6/6 |
| scp | 110.9 | 129.8 | 6/6 |
| rsync | 99.9 | 114.8 | 6/6 |
| **flux** | 76.7 | 81.7 | **3/6** |
| croc | — | — | 0/6 (unverifiable through DNAT) |

Medians of completed reps (MiB/s). Flux's ~80 MiB/s ceiling here is its own
software (per-chunk scheduler/framing/CRC/hash) on 2 vCPUs, not the machine —
scp and rclone go 1.5–2× faster on the same pods.

## 3. Cross datacenter (EU-RO-1 ↔ US-KS-2, transatlantic)

~100 ms RTT, RAM-backed, BDP-sized windows + GSO disabled. iperf3 raw-TCP
ceiling: **337 MiB/s**.

| tool | 512 MiB | 1 GiB | completed |
|------|---------|-------|-----------|
| **flux** | **21.2** | **27.8** | **2/6** |
| scp | 11.8 | 13.0 | 6/6 |
| rsync | 12.3 | 13.2 | 6/6 |
| rclone | 12.3 | 13.0 | 6/6 |
| croc | — | — | 0/6 (unverifiable through DNAT) |

Medians of completed reps (MiB/s). **Flux is ~2× the SSH tools when it
completes** — the multi-stream/large-window transport capturing the WAN gap — but
it fails ~2/3 of the time because the single QUIC connection collapses on the
path's loss/reordering (the 0.5%-loss sim result made concrete). The failing reps
all start at 1–4 MiB/s and die; the surviving reps run at 21–28.

## Reliability

| tool | attempts | completed |
|------|----------|-----------|
| scp | 24 | 24 |
| rsync | 24 | 24 |
| rclone | 24 | 24 |
| flux | 24 | 5 |
| croc | 24 | 0 |

All *completed* transfers verified byte-identical (sha256). croc moved bytes in
<2.5 s (impossibly fast for the path) but never produced a matching file — its
self-hosted relay advertises container ports unreachable through Runpod's DNAT,
so it falls back/fails; excluded rather than reported as a bogus win.

## Why scp is capped at ~13 MiB/s on the WAN

`iperf3` (one raw TCP stream) hit 337 MiB/s on the exact path where
scp/rsync/rclone plateaued at ~13. The limiter is **OpenSSH's internal channel
flow-control window**, RTT-bound and small — not TCP, not the network. This ~25×
headroom between raw TCP and SSH-tunnelled tools is precisely what a
large-window/multi-stream transport is meant to capture; flux does, when its
connection survives.

## Runpod networking findings

- **Public UDP via DNAT:** `support_public_ip=True` + an `N/udp` port yields a
  public `ip:port` DNAT'd to the container (`isIpPublic`). Flux `--direct` dials it.
- **Disable QUIC GSO cross-DC** (`QUIC_GO_DISABLE_GSO=true`): coalesced UDP sends
  get black-holed through the DNAT; without it the handshake succeeds then stalls.
- **The public-UDP path is lossy/reordering**, far more than TCP on the same path.
  This is what collapses flux's single QUIC connection cross-DC. (It also fooled an
  early version of the local relay, which reordered packets and mismeasured flux at
  0.1 MiB/s until the relay was made order-preserving — a good reminder that the
  measurement tool must be verified too.)
- **croc's self-relay is unreachable through the DNAT** (advertises container ports).

## What this means for Flux

1. **Window tuning: done.** BDP-sized QUIC receive windows (`pkg/connect`,
   env-tunable via `FLUX_QUIC_CONN_WINDOW_MB` / `FLUX_QUIC_STREAM_WINDOW_MB`) took
   a clean 100 ms path from <1 to 39 MiB/s. Keep.
2. **Loss resilience is the real gap.** A single QUIC connection with the default
   (Reno/Cubic-style) recovery collapses on ~0.5% loss. Options to evaluate:
   multiple parallel QUIC connections (stripe chunks, independent congestion
   control), a BBR-style controller, or application-level FEC on the chunk stream.
   This is what stands between "2× faster when it works" and "dependably 2× faster".
3. **Same-DC CPU ceiling (~80 MiB/s on 2 vCPU).** Profile the per-chunk hot path
   (scheduler/framing/CRC/BLAKE3); scp/rclone show 1.5–2× headroom on identical pods.
4. **On Runpod specifically**, direct QUIC needs the GSO workaround and still faces
   a lossy UDP path; the production answer for hostile paths is Flux's ICE/TURN path
   or a network where UDP isn't policed.

Honest status: flux is faster than the incumbents on the WAN when its connection
holds, and the throughput bug is fixed — but until loss-resilience (#2) is
addressed it is not yet *dependable* on a lossy path, and it trails on same-DC CPU.

## Reproduce

```sh
# Controlled transport characterization (no pods):
FLUX_WANSIM=1 WAN_RTT_MS=100 WAN_LOSS=0 WAN_MIB=64 go test -run TestWANSim -v ./pkg/connect/

# Live Runpod matrix (provisions pods, tears down automatically):
cp bench/.env.example bench/.env           # add RUNPOD_API_KEY
make bench                                 # full matrix
make bench-down                            # safety net
# knobs: BENCH_CROSS=0/1, BENCH_DCS=..., BENCH_SIZES_MIB=512,1024,
#        BENCH_TOOLS=flux,scp,..., BENCH_REPS=3, BENCH_DISABLE_GSO=1
```
