# Local dev box ↔ Runpod pod — transfer benchmark

**Question.** For moving a file between a developer's machine and a Runpod pod —
the everyday "push my data up / pull my results down" workflow — how does Flux
compare to scp, rsync, rclone, and **runpodctl** (Runpod's own croc-based tool)?

**Short answer: Flux is not the right tool for this on Runpod.** Upload is
capped by the dev box's uplink, so no transport wins. Download is where it
matters — and Flux **cannot download to a NAT'd laptop at all** on Runpod, while
**runpodctl saturates the link**. Use runpodctl.

Single run from one dev machine (asymmetric residential/office link) to one pod
(`cpu3c-2-4`, US-KS-2). Payloads auto-sized from an iperf3 probe. Absolute
numbers are specific to this link; the **relative** story generalizes. Raw data:
`bench/results/local.json`. Reproduce: [`README.md`](README.md), `make bench-local`.

## Link under test

iperf3 single-stream: **up 8.3 MiB/s** (~66 Mbit), **down 57.9 MiB/s** (~464
Mbit). Classic asymmetric consumer/office link — the uplink is ~7× slower than
the downlink, which decides everything below.

## Upload (local → pod, 166 MiB)

| tool | MiB/s (median of 2) |
|------|---------------------|
| scp | 7.8 |
| rsync | 6.6 |
| flux (`--direct`) | 5.8 |
| rclone | 5.3 |
| runpodctl | 4.1 |

**Everything is pinned to the 8.3 MiB/s uplink.** The spread (4–8) is just
per-tool overhead, not transport quality; at this bandwidth there is nothing for
a large-window/multi-stream transport to win. Flux's `--direct` upload *works*
(the pod is a fixed listener on its one mapped UDP port, and UDP egress from the
dev network is open) but carries slightly more overhead than plain TCP at low
bandwidth, so it sits mid-pack. **On a fast symmetric uplink Flux's window
advantage could show** — but that is not the common dev-box case.

## Download (pod → local, 512 MiB)

| tool | MiB/s (median of 2) | note |
|------|---------------------|------|
| **runpodctl** | **57.9** | saturates the downlink; NAT-agnostic relay |
| http-ntcp | 57.3 | saturates the downlink |
| rclone | 41.3 | |
| scp | 26.2 | SSH channel-window capped |
| rsync | 22.6 | SSH channel-window capped |
| **flux** | **—** | **fails: cannot download to a NAT'd client (see below)** |

Here the transport matters, and two things stand out: **runpodctl and the
plain-HTTP fetch both hit the ~58 MiB/s line rate**, while **scp/rsync cap at
~25** — OpenSSH's channel window again, the same ceiling seen cross-DC. rclone's
SFTP backend does better (~41) but still trails. runpodctl — a croc relay — is
the standout: line-rate *and* it needs no open ports or public IP on the dev box.

## Why Flux cannot download to a dev box on Runpod

Flux is **push-model**: the receiver listens, the sender dials it. For a
download the dev box is the receiver, but it is behind NAT, so the pod cannot
dial it. Flux's answer to that is its **ICE/TURN signaling path** — and that path
**cannot traverse Runpod's networking**:

- Runpod exposes a pod via **static DNAT of explicitly-declared ports only**
  (`support_public_ip=True` + a fixed port list). The one mapped UDP port works
  for `--direct` upload (pod = fixed listener).
- **ICE and TURN use ephemeral/dynamically-allocated UDP ports** for host
  candidates and relay allocations. Those ports are **not in the DNAT table**, so
  neither a direct ICE path nor a TURN relay can form. In the run, `flux recv`
  sat at "connecting…" and timed out (150 s) both attempts.

This is the same class of limitation that makes croc's self-hosted relay
unreachable through Runpod DNAT. It is a property of Runpod's static
port-mapping, not a Flux bug — but the practical effect is that **Flux download
pod→dev-box does not work on Runpod today.**

## Recommendation

- **Download from a pod: use `runpodctl`.** It hit line rate, needs no open
  ports or public IP on the dev box, works through NAT, and is already the
  official tool. Flux can't do this job here at all; scp/rsync are ~2× slower.
- **Upload to a pod: use whatever is convenient** (scp is simplest and fastest
  here). The uplink is the bottleneck; Flux offers no advantage and adds QUIC
  overhead at low bandwidth.
- **Flux's niche is elsewhere** — pod↔pod where both ends have a fixed mapped
  port. For dev-box↔pod, it is the wrong tool on Runpod's network.

## Reproduce

```sh
cp bench/.env.example bench/.env           # add RUNPOD_API_KEY
make bench-local                           # provisions 1 pod, runs both directions, tears down
make bench-local-smoke                     # cheap 32 MiB de-risk
make bench-down                            # safety net

# needs local: scp, rsync, rclone, runpodctl, iperf3, go  (brew install rclone runpod/runpodctl/runpodctl)
# knobs: BENCH_UP_TOOLS=, BENCH_DOWN_TOOLS=, BENCH_REPS=2, BENCH_DISABLE_GSO=1
```
