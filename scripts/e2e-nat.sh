#!/usr/bin/env bash
# e2e-nat.sh — real cross-internet-NAT transfer between two hosts.
#
# This is the "last mile" test that needs infrastructure only you can provide:
#   1. A publicly-reachable host running the signaling (+ TURN) server.
#   2. A real Runpod API key on each peer (same account).
#
# On the PUBLIC host:
#     export RUNPOD_GRAPHQL_URL=https://api.runpod.io/graphql   # default
#     flux signal --addr :8080 \
#                 --turn-addr :3478 --turn-public-ip <PUBLIC_IP>
#   (opens TCP :8080 for signaling and UDP :3478 for TURN relay)
#
# On the RECEIVER host:
#     export RUNPOD_API_KEY=<your key>
#     flux recv ./incoming --code mysecret \
#          --signal wss://<PUBLIC_HOST>:8080/ws \
#          --stun stun:stun.l.google.com:19302 \
#          --turn 'turn:<PUBLIC_IP>:3478?flux:flux'
#
# On the SENDER host:
#     export RUNPOD_API_KEY=<your key>
#     flux send ./bigdir --code mysecret \
#          --signal wss://<PUBLIC_HOST>:8080/ws \
#          --stun stun:stun.l.google.com:19302 \
#          --turn 'turn:<PUBLIC_IP>:3478?flux:flux'
#
# The --code must match on both peers; both keys must belong to the same
# Runpod account (same-account pairing policy). Direct hole-punching is tried
# first; the TURN relay is the fallback when a direct path can't be formed.
echo "This script is documentation for the cross-NAT run; see the comments."
echo "It cannot be executed unattended — it needs a public host + API keys."
