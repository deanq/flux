# Flux transfer benchmark (Runpod)

A live, reproducible benchmark that transfers a large random file between two
Runpod CPU pods and compares **Flux** against the common alternatives, plus an
`iperf3` network ceiling. The harness provisions the pods, runs the matrix,
verifies byte-identity, and **always tears the pods down**.

> Results from the latest run are in [`report.md`](report.md). This page is the
> methodology and the instructions to reproduce it.
>
> **Xorb / peer-cache study:** for the specific question "could Flux be the
> transport for xet-dc-cache peer sharing?", see [`xorb-report.md`](xorb-report.md).
> It models the real transfer unit (≤64 MiB `(hash, byte-range)` blobs) and pits
> Flux against the cache's actual N-parallel-TCP HTTP transport (`cmd/httpntcp`,
> `make bench-xorb`). Short version: the incumbent wins 13–18×, and the gap is
> architectural (N independent congestion windows vs one). Read that report
> before considering Flux for that workload.
>
> **Relay-first / N-connection study (2026-10-12):** for the outcome of the
> relay + N-QUIC-connection rebuild, see
> [`relay-nconn-report.md`](relay-nconn-report.md). Short version: flux-nconn is
> ~2–2.5× faster and far more reliable than single-conn flux and is the *only*
> transport that completes the big cross-DC xorb workload (parallel-TCP HTTP and
> single-conn flux both fail it); flux can now download to a NAT'd box at all;
> but parallel-TCP HTTP still wins *peak* throughput on a healthy path, and flux
> is CPU-bound by QUIC crypto on small pods.
>
> **Local dev box ↔ pod study:** for "how does Flux compare for moving files
> between my machine and a pod?", see [`local-report.md`](local-report.md)
> (`make bench-local`). Short version: upload is uplink-bound (no winner),
> download should use **runpodctl** (line rate, NAT-agnostic), and Flux *cannot
> download* to a NAT'd dev box on Runpod (ICE/TURN can't traverse the static DNAT).

## What it compares

| Tool | How it's invoked | Path |
|------|------------------|------|
| **flux** | `flux send --direct --peer IP:UDP` → `flux recv --direct --listen :7000` | direct QUIC, multi-stream, over the pod's public UDP port |
| **scp** | `scp` over SSH | single TCP stream (SSH) |
| **rsync** | `rsync -W -e ssh` (whole-file, no delta) | single TCP stream (SSH) |
| **rclone** | `rclone copy` via the SFTP backend | SSH/SFTP |
| **croc** | self-hosted `croc relay` on the receiver | TCP via croc's relay protocol |
| **iperf3** | `iperf3 -c` for 10s | memory-to-memory TCP ceiling (not a file transfer) |

All file-transfer tools move the **same** random payload between the **same two
pods** over each pod's public IP, so they share the network path. `croc` is run
as it is normally used (through a relay); the relay is self-hosted on the
receiver so no third-party relay skews the numbers.

## Topology

Two **public-IP CPU pods** (`cpu3c-2-4`), one sender and one receiver. Each pod
exposes (via Runpod's public-IP port mapping, `isIpPublic`):

- `22/tcp` — SSH (scp, rsync, rclone/SFTP, and harness orchestration)
- `7000/udp` — Flux QUIC
- `9009/tcp` — self-hosted croc relay
- `5201/tcp` — iperf3

The harness prefers to place the two pods in **different datacenters**
(transatlantic WAN) to exercise the high-latency case where multi-stream QUIC
pulls ahead of single-stream TCP; it falls back to same-DC if capacity forces
it. The actual DCs used are recorded in `report.md` and `bench/results/latest.json`.

Why direct QUIC (not the signaling/ICE path): the benchmark measures *transport
throughput*, so it uses Flux's `--direct` mode to avoid adding ICE/TURN latency
and relay hops that would only add noise. NAT traversal is a separate capability
(demonstrated by `scripts/e2e-nat.sh`); here both pods are directly reachable.

## Method

- Payload: `dd if=/dev/urandom` of each size, generated once on the sender.
- Each (tool, size) runs **N repetitions**; the report uses the **median**
  throughput. The destination is removed between repetitions.
- Integrity: every transfer's received file is `sha256sum`-compared to the
  source; a transfer that doesn't match is marked `ok=false` and excluded from
  the median.
- Throughput = payload bytes / wall-clock seconds, in MiB/s.

## Run it yourself

Prerequisites: Go toolchain, `uv`, and a `RUNPOD_API_KEY`.

```sh
cp bench/.env.example bench/.env     # put your RUNPOD_API_KEY in it
make bench-smoke                     # cheap de-risk: tiny payload, flux+scp, same-DC
make bench                           # full matrix (1 GiB + 5 GiB, all tools, 3 reps)
make bench-down                      # safety net: kill any leftover flux-bench-* pods
```

`make bench` writes `bench/results/latest.json` and prints a median table. The
driver refuses to run without `RUNPOD_API_KEY`, provisions only two pods, and
tears them down in a `finally` block (and on exception). If a run is
interrupted, `make bench-down` removes any `flux-bench-*` pods left on the
account.

### Knobs (environment)

| Var | Default | Meaning |
|-----|---------|---------|
| `BENCH_DCS` | `EU-RO-1,US-KS-2,…` | datacenter candidates, in preference order |
| `BENCH_INSTANCE` | `cpu3c-2-4` | Runpod CPU flavor |
| `BENCH_IMAGE` | `runpod/base:0.6.2-cpu` | pod image |

## Relay-first / N-connection modes

Added for the relay + N-conn transport work. Existing baselines are unchanged.

| Runner | Mode | What it does |
|--------|------|--------------|
| `bench/run_xorb.py` | `flux-nconn` | cross-DC, both pods public: `flux send/recv --direct --conns N`. N container UDP ports `7000..7000+N-1` are mapped on each pod; the sender passes `--peer` as an explicit comma-separated list of their (arbitrary) mapped public ports, in container-port order. Compare with single-conn `flux-batch` (N-vs-1) and `http-ntcp`. |
| `bench/run_local.py` | down `flux-relay` | pod -> NAT'd Mac. Pod runs `flux signal --addr :8080 --dev`, `flux relay --listen :8081 --dev`, and `flux send --relay-url ws://127.0.0.1:8081 --signal ws://127.0.0.1:8080/ws`. Mac runs `flux recv --relay-url ws://POD:RELAYPORT --signal ws://POD:SIGPORT/ws --conns N`. Must **complete** (sha256 match); the old ICE/TURN `flux` mode hangs here. Plain `ws://` (the dev servers have no TLS). |
| `bench/run_local.py` | up `flux-nconn` | Mac -> pod direct upload with `--conns N`. |

Env knobs: `BENCH_CONNS` (default 4), `BENCH_UDP_BATCH` (-> `FLUX_UDP_BATCH`,
default 1 = native UDP), plus the existing `BENCH_MODELS/MODES/REPS`,
`BENCH_UP_TOOLS/DOWN_TOOLS`, `BENCH_HTTP_CONNS`. `flux-relay` also exists in `run_xorb.py` (opt-in via `BENCH_MODES`) as the
cross-DC fallback: signal+relay on the server pod, receiver dials its mapped TCP ports.

Each runner prints gate lines at the end: flux completes, and flux within 2x of
N-TCP HTTP (`bench/_util.py`: `within_factor`, `assert_completed`,
`median_mibps`). Those helpers are unit-tested without pods:

```sh
uv run --with pytest python -m pytest bench/ -q
```

```sh
make bench-xorb-smoke                                    # cheap: includes flux-nconn
BENCH_CONNS=4 make bench-xorb                            # paid
BENCH_MODES=http-ntcp,flux-batch,flux-nconn make bench-xorb
make bench-local-smoke ; make bench-local                # includes flux-relay
make bench-down                                          # safety net
```

## Cost

Two `cpu3c-2-4` pods for the length of a run (~15–30 min including setup) is a
few cents to well under a dollar at CPU-pod rates. The harness tears down
promptly; check the Runpod console if a run was killed uncleanly.

## Runpod networking notes (learned from this benchmark)

Running a UDP/QUIC tool between Runpod pods surfaced several non-obvious facts
worth recording:

- **Public UDP works, via DNAT.** A pod created with `support_public_ip=True` and
  a `N/udp` port gets a public `ip:publicPort` that DNATs to the container port
  (`isIpPublic=true`). Flux `--direct` dials it; no TURN needed.
- **Disable QUIC GSO on the cross-DC path.** quic-go's UDP generic segmentation
  offload (coalesced sends) gets black-holed through the public-UDP DNAT between
  datacenters — the handshake succeeds then the connection stalls with "no recent
  network activity". The harness sets `QUIC_GO_DISABLE_GSO=true`; with it, QUIC
  traverses the NAT reliably. (GSO is fine same-DC/LAN, so Flux leaves it on by
  default and the benchmark disables it only for this path.)
- **Large QUIC receive windows are essential for WAN.** A single QUIC connection
  is throughput-limited to `window / RTT`. quic-go's default windows (a few MB)
  cap a ~100ms path to single-digit MiB/s. Flux now sets large auto-tuning
  windows (`pkg/connect`), which is what lets one connection fill a fat long-haul
  link. This is a real Flux improvement that came out of the benchmark.
- **scp is limited by SSH's own window, not TCP.** Cross-DC, `iperf3` (raw TCP)
  reaches ~130–260 MiB/s on the same path where `scp`/`rsync` plateau near
  ~13 MiB/s — the bottleneck is OpenSSH's internal channel flow-control window
  over RTT, not the network. This is the gap a multi-stream/large-window transport
  is designed to close.
- **The public-UDP path is lossier than TCP.** Even tuned, Flux's cross-DC QUIC
  is less consistent than TCP tools on this path (occasional connection failures,
  throughput below the raw-TCP ceiling), consistent with UDP being policed/lossier
  than TCP across Runpod's public IPs. See the reliability column in `report.md`.

## Caveats

- CPU pods cap container disk at 20 GB, so payloads are ≤5 GiB (source +
  destination must coexist).
- `cpu3c-2-4` is a small shared-CPU flavor; absolute numbers reflect that class,
  not a dedicated NIC. The **relative** standings between tools are the point.
- Runpod's public UDP mapping is a static DNAT; Flux `--direct` dials it. Not all
  hosts offer public IPs — the harness requests `support_public_ip=True` and
  fails fast if ports aren't mapped.
