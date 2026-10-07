#!/usr/bin/env bash
# e2e-local.sh — prove a real Flux transfer on this machine, cross-process.
#
# Starts a signaling server (with a mock GraphQL validator so no real Runpod
# key is needed), then sends a generated file to a receiver over loopback ICE +
# QUIC and verifies the bytes match. This exercises the entire stack except
# real cross-internet NAT traversal (see e2e-nat.sh for that).
set -euo pipefail

cd "$(dirname "$0")/.."
WORK="$(mktemp -d)"
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$WORK"' EXIT

echo "==> building flux"
go build -o "$WORK/flux" ./cmd/flux

echo "==> starting signaling server on :18080 (--dev: no real API key needed)"
"$WORK/flux" signal --addr 127.0.0.1:18080 --dev &
sleep 1

SRC="$WORK/src"; DST="$WORK/dst"; mkdir -p "$SRC" "$DST"
head -c 20000000 /dev/urandom > "$SRC/bigfile.bin"   # 20 MB
echo "==> transferring 20 MB bigfile.bin"

export RUNPOD_API_KEY="local-test-key"
SIG="ws://127.0.0.1:18080/ws"
"$WORK/flux" recv "$DST" --code demo --signal "$SIG" &
RECV_PID=$!
sleep 1
"$WORK/flux" send "$SRC/bigfile.bin" --code demo --signal "$SIG"
wait $RECV_PID

echo "==> verifying"
if cmp -s "$SRC/bigfile.bin" "$DST/bigfile.bin"; then
  echo "PASS: transferred file is byte-identical"
else
  echo "FAIL: files differ"; exit 1
fi
