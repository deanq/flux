# Flux for xet-dc-cache peer sharing — xorb-workload benchmark

**Question.** Could Flux serve as the (secure) transport for xet-dc-cache's
peer cache sharing, moving Hugging Face model xorbs between pods in **separate
datacenters**?

**Short answer: not as built.** On the real transfer unit — `(xorb_hash,
byte-range)` blobs, ~52 MiB each — the transport the cache already uses
(plaintext HTTP/1.1, N byte-ranges across N parallel TCP connections) moved a
2.9 GiB model at **159–359 MiB/s** cross-DC, reliably. Flux's single
multi-stream QUIC connection managed **~19 MiB/s** and collapsed outright on the
large model. That's a 13–18× gap, and it is the direct, measured consequence of
the architectural choice the xet team already documented: **N independent
congestion windows beat one**, and single-connection QUIC cannot provide them.

Methodology and reproduction: [`README.md`](README.md). Raw data:
`bench/results/xorb-main.json` (full matrix), `bench/results/xorb-confirm.json`
(big-model HTTP at 8 connections).

## What the workload actually is

From `xet-dc-cache` (`docs/xet-cache-shim-design.md`, `shim-go/peer_fetch.go`):
the cache operates at **`(hash, byte-range)` granularity** — not whole files,
not chunks. Each fetch is an HTTP `Range` GET of a xorb sub-slice, capped at
≤64 MiB; a 2.78 GiB model = **57 such range fetches** (~52 MiB each). Peer
sharing moves these same units peer→peer. So the benchmark models a "model" as
N × 52 MiB range files and transfers the whole set.

The incumbent transport is faithfully reproduced by `cmd/httpntcp` (see
`pkg/ntcp`): plaintext HTTP/1.1, HTTP/2 disabled, N ranges pulled over N parallel
TCP connections with retry — mirroring `shim-go/peer_transport.go`.

## Results (cross-DC: EU-RO-1 ↔ US-KS-2, public-IP DNAT, disk-backed)

Effective whole-model throughput (total bytes ÷ wall time), medians of the
reps that completed and verified byte-identical (sha256):

| mode | small — 416 MiB (8 ranges) | big — 2.9 GiB (57 ranges) | reliability |
|------|----------------------------|---------------------------|-------------|
| **http-ntcp** (N parallel TCP) | **131–138** | **159–359** (8 conns) | complete at ≤8–16 conns |
| flux-batch (1 QUIC conn, streams) | ~19 | collapsed | 2/3 small; 0/1 big |
| flux-range (fresh conn/range + retry) | 4.2–5.5 | 4.6 | **57/57**, via retries |
| scp (single reference) | 11.8 | 13.2 | 57/57 |

Network context (single-stream iperf3 ceiling) was **43.8 MiB/s** on the first
run and **152.9 MiB/s** on the second — the cross-DC public path is noisy. The
point stands across that noise: http-ntcp at 8 parallel connections hit 359
MiB/s against a 153 MiB/s single-stream ceiling — **2.3× the single stream**,
because it runs eight congestion windows at once.

## Reading the numbers

1. **N parallel connections is the whole game on the WAN.** The incumbent beats
   a single stream by 2–3× purely by parallelism, and beats single-connection
   Flux by 13–18×. This is not a tuning gap; it is the architecture. xet-dc-cache
   evaluated QUIC/HTTP3 and **deliberately did not build it** for exactly this
   reason (`docs/network-transport-feasibility.md`): warm pools already erase the
   handshake, and they want N independent windows, which one QUIC connection
   cannot give. This benchmark is that decision, measured from the other side.

2. **Flux's single connection is both slower and flakier here.** ~19 MiB/s on
   the small model, and on the 2.9 GiB model it collapsed to <1 MiB/s and died —
   the same single-connection loss-sensitivity documented in the general WAN
   study ([`report.md`](report.md)), now shown on the xorb workload.

3. **Per-range + retry buys reliability, not speed.** `flux-range` completed
   every range (57/57, with 28–5 retries) because no short-lived connection
   lives long enough to collapse — but serializing one ~52 MiB transfer at a time
   is latency-bound at ~4.6 MiB/s. Reliable and slowest; not a win.

4. **Concurrency has a ceiling on the DNAT path.** http-ntcp at **32**
   connections failed the big model (8/57); at **8** it completed at 159–359.
   Runpod's public-IP DNAT polices bursty parallelism — a real operational
   constraint for any parallel-connection transport here, tune concurrency to
   ~8–16.

## Recommendation

**For xet-dc-cache xorb peer sharing: keep and extend the N-parallel-TCP HTTP
transport. Do not adopt Flux as-is for this.** It is 13–18× slower and
unreliable on the large-model case that matters, and the gap is architectural.

On the two drivers that motivated the question:

- **Throughput / cross-DC:** the incumbent already wins; nothing to gain from
  Flux's single connection. If anything, cross-DC wants *more* parallelism (tuned
  to ~8–16 connections for the DNAT path), not less.
- **Security (the "secure transport layer" hope):** the peer channel is
  plaintext HTTP/1.1 today. The low-risk, high-reward fix is **TLS on the
  existing transport** (HTTPS + pinned certs / the existing `SHIM_AUTH_TOKEN`),
  which keeps the N-connection parallelism *and* adds encryption + auth. Swapping
  to single-connection Flux would buy encryption at a 13–18× throughput cost —
  the wrong trade.

**If Flux must be the transport** (e.g. to reuse its Runpod-account auth and
fingerprint pinning), the prerequisite is **N parallel QUIC connections** —
striping ranges across independent connections with independent congestion
control, i.e. rebuilding in QUIC what the HTTP transport already has in TCP. That
is a real project, and it can be prototyped and measured for free against the
local WAN simulation (`pkg/connect/wansim_test.go`) before any pod spend. Until
then, single-connection Flux is not the right tool for this workload.

## Reproduce

```sh
cp bench/.env.example bench/.env           # add RUNPOD_API_KEY
make bench-xorb                            # full cross-DC xorb matrix, auto-teardown
make bench-down                            # safety net

# knobs: BENCH_CROSS=0/1, BENCH_HTTP_CONNS=8, BENCH_MODELS=small,big,
#        BENCH_MODES=http-ntcp,flux-batch,flux-range,scp, BENCH_REPS=2,
#        BENCH_DISABLE_GSO=1 (cross-DC public UDP)

# Local, free: the N-parallel-TCP transport unit tests
go test ./pkg/ntcp/
```
