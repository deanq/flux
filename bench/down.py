"""Safety net: terminate any leftover flux-bench-* pods on the account.

    uv run --with 'runpod>=1.12.0' python bench/down.py
"""
from __future__ import annotations

import os

import runpod
from runpod.api.graphql import run_graphql_query

PREFIX = os.environ.get("BENCH_PREFIX", "flux-bench")


def main() -> int:
    runpod.api_key = os.environ["RUNPOD_API_KEY"]
    data = run_graphql_query("query { myself { pods { id name } } }", runpod.api_key)
    pods = ((data.get("data", {}).get("myself") or {}).get("pods")) or []
    victims = [p for p in pods if (p.get("name") or "").startswith(PREFIX)]
    if not victims:
        print("no flux-bench pods found")
        return 0
    for p in victims:
        try:
            runpod.terminate_pod(p["id"])
            print(f"terminated {p['name']} ({p['id']})")
        except Exception as e:
            print(f"WARN: {p['id']}: {e}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
