"""Feasibility spike: does a Runpod CPU pod expose a PUBLIC UDP port?

Flux needs UDP (QUIC) reachability. This provisions ONE cheap CPU pod asking
for a public IP + a TCP and a UDP port, prints the runtime port mapping, then
tears the pod down. Read-only intent: it creates exactly one short-lived pod
and always terminates it (finally).

Run: uv run --with 'runpod>=1.12.0' python bench/spike_ports.py
Needs RUNPOD_API_KEY in the environment.
"""
from __future__ import annotations

import os
import sys
import time

import runpod

DCS = os.environ.get("SPIKE_DCS", "EU-RO-1,US-KS-2,US-CA-2,CA-MTL-1").split(",")
INSTANCE = os.environ.get("SPIKE_INSTANCE", "cpu3c-2-4")
IMAGE = os.environ.get("SPIKE_IMAGE", "runpod/base:0.6.2-cpu")


def ports_of(pod_id: str) -> list[dict]:
    from runpod.api.graphql import run_graphql_query

    q = ('query { pod(input:{podId:"%s"}) { desiredStatus runtime { ports '
         '{ ip isIpPublic privatePort publicPort type } } } }' % pod_id)
    data = run_graphql_query(q, runpod.api_key)
    pod = (data.get("data", {}).get("pod") or {})
    rt = pod.get("runtime")
    return (rt or {}).get("ports") or []


def main() -> int:
    runpod.api_key = os.environ["RUNPOD_API_KEY"]
    pod = None
    created_dc = None
    for dc in DCS:
        try:
            print(f"trying CPU pod in {dc} ...", flush=True)
            pod = runpod.create_pod(
                name=f"flux-spike-{int(time.time())}",
                image_name=IMAGE,
                instance_id=INSTANCE,
                container_disk_in_gb=10,
                ports="22/tcp,7000/udp,8080/http",
                support_public_ip=True,
                cloud_type="SECURE",
                data_center_id=dc,
                env={},
            )
            created_dc = dc
            break
        except Exception as e:  # capacity / availability — try next DC
            print(f"  {dc}: {e}", flush=True)
    if not pod:
        print("SPIKE RESULT: could not place a CPU pod in any DC tried", flush=True)
        return 1

    pid = pod["id"]
    print(f"created pod {pid} in {created_dc}; polling for runtime ports ...", flush=True)
    try:
        ports = []
        for _ in range(60):  # up to ~4 min
            ports = ports_of(pid)
            if ports:
                break
            time.sleep(4)
        print("\n=== RUNTIME PORTS ===", flush=True)
        for p in ports:
            print(f"  type={p.get('type'):4} priv={p.get('privatePort')} "
                  f"pub={p.get('publicPort')} ip={p.get('ip')} "
                  f"public={p.get('isIpPublic')}", flush=True)
        udp_public = [p for p in ports if p.get("type") == "udp" and p.get("isIpPublic")]
        print("\nSPIKE RESULT:",
              "PUBLIC UDP AVAILABLE" if udp_public else "NO PUBLIC UDP",
              flush=True)
    finally:
        print(f"terminating {pid} ...", flush=True)
        try:
            runpod.terminate_pod(pid)
            print("terminated", flush=True)
        except Exception as e:
            print(f"WARN: terminate failed for {pid}: {e} — CHECK CONSOLE", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
