# Flux

An internally-owned Go replacement for [`croc`](https://github.com/schollz/croc):
a throughput-maximized peer-to-peer file/folder transfer toolkit, inspired by
[Thruflux](https://github.com/samsungplay/Thruflux). Delivered as an embeddable
Go **library** plus a **CLI**.

- **Transport:** QUIC over UDP, multiple parallel streams for throughput.
- **NAT traversal:** ICE hole-punching (pion) with TURN relay fallback.
- **Auth:** peers present a Runpod API key to the signaling server only; the
  server validates it (GraphQL `myself`), enforces **same-account** pairing, and
  brokers each peer's QUIC cert fingerprint so the two peers mutually
  authenticate. No PAKE; the API key never travels peer-to-peer.
- **Features:** resumable transfers, multi-file/folder, per-chunk CRC32C +
  whole-file BLAKE3 integrity, atomic `.part` promotion, progress reporting.

## Layout

| Path | Responsibility |
|------|----------------|
| `pkg/flux` | SP1 — transport core: chunked transfer over an established `*quic.Conn` |
| `pkg/signalproto` | signaling message types + codec |
| `pkg/runpodauth` | API-key → account-id validation (GraphQL `myself`) |
| `pkg/signalserver` | SP2 — rooms, same-account pairing, candidate/fingerprint relay |
| `pkg/connect` | SP2 — ICE + QUIC-over-ICE + fingerprint-pinned TLS → `*quic.Conn` |
| `cmd/flux` | SP3 — CLI: `send` / `recv` / `signal` |
| `deploy/` | Dockerfile + docker-compose for the signaling+TURN server |
| `scripts/` | `e2e-local.sh` (local proof) and `e2e-nat.sh` (cross-NAT runbook) |

Design & plans live under `docs/superpowers/`.

## Build & test

```sh
go build ./...
go test -race ./...          # full unit + integration suite (no infra needed)
```

## Verify it yourself (local, no infra)

```sh
./scripts/e2e-local.sh       # starts signaling + transfers a 20 MB file, verifies bytes
```

This runs the whole stack (signaling, ICE, QUIC, resume, integrity) across two
processes over loopback, using a mock validator so no real API key is needed.

## Verify cross-internet NAT (needs your infra)

The one thing that can't run unattended: a real transfer between two NAT'd
hosts needs (a) a publicly reachable signaling+TURN server and (b) real Runpod
API keys. See `scripts/e2e-nat.sh` for the exact commands, and `deploy/` to
stand up the server:

```sh
TURN_PUBLIC_IP=<public ip> docker compose -f deploy/docker-compose.yml up --build
```

## Library usage

```go
conn, err := connect.Connect(ctx, connect.Config{
    SignalURL: "wss://signal.internal/ws",
    APIKey:    os.Getenv("RUNPOD_API_KEY"),
    Code:      "shared-code",
    Role:      signalproto.RoleSender, // or RoleReceiver
})
// ...
sess := flux.NewSession(conn)
prog, _ := sess.Send(ctx, root, []string{"dir"})   // or sess.Receive(ctx, dest)
for range prog { /* render */ }
if err := sess.Err(); err != nil { /* handle */ }
```

## Benchmarks

A live Runpod benchmark comparing Flux against scp/rsync/rclone/croc for large
transfers lives in [`docs/benchmarks/`](docs/benchmarks/README.md) (methodology +
reproduce) and [`docs/benchmarks/report.md`](docs/benchmarks/report.md) (results).
Harness: `bench/` (`make bench`). The current results are candid — they surfaced
real throughput/reliability gaps in Flux's transport versus mature tools; see the
report's "What this means for Flux".

## Notes

- quic-go logs `connection doesn't allow setting of receive buffer size` because
  Flux runs QUIC over an ICE connection (not a raw UDP socket). It's a benign
  warning; throughput is unaffected for typical transfers.
- Same-account pairing is a server-side policy; widening it to org/team is a
  policy change, not a rearchitecture.
