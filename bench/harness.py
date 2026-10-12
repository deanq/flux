"""Runpod provisioning + SSH orchestration for the Flux transfer benchmark.

Provisions two public-IP CPU pods (a receiver and a sender), gives SSH access
via an ephemeral key, and exposes helpers to run commands / copy files. Always
tear pods down with Fleet.terminate_all (the orchestrator calls it in finally).
"""
from __future__ import annotations

import dataclasses
import os
import subprocess
import tempfile
import time
from pathlib import Path

import runpod
from runpod.api.graphql import run_graphql_query

# Datacenter candidates. The orchestrator picks a cross-DC pair when possible
# (WAN story) and falls back to same-DC on capacity limits.
DC_CANDIDATES = os.environ.get(
    "BENCH_DCS", "EU-RO-1,US-KS-2,US-CA-2,CA-MTL-1,US-GA-1,US-TX-3"
).split(",")
INSTANCE = os.environ.get("BENCH_INSTANCE", "cpu3c-2-4")
IMAGE = os.environ.get("BENCH_IMAGE", "runpod/base:0.6.2-cpu")
# Ports: 22 ssh, 7000 flux-udp(QUIC), 9009 croc relay, 5201 iperf3.
PORTS = "22/tcp,7000/udp,9009/tcp,5201/tcp"


@dataclasses.dataclass
class Pod:
    pod_id: str
    dc: str
    name: str
    public_ip: str = ""
    ssh_port: int = 0       # external port -> container 22
    udp_port: int = 0       # external port -> container 7000 (Flux QUIC)
    croc_port: int = 0      # external port -> container 9009
    iperf_port: int = 0     # external port -> container 5201
    # Generic map of container port -> external public port, for callers that
    # expose ports beyond the four named above (e.g. signaling, TURN).
    pub: dict = dataclasses.field(default_factory=dict)


class Fleet:
    def __init__(self) -> None:
        runpod.api_key = os.environ["RUNPOD_API_KEY"]
        self.pods: list[Pod] = []
        self._keydir = Path(tempfile.mkdtemp(prefix="flux-bench-ssh-"))
        self.key_path = self._keydir / "id_ed25519"
        self.pub_path = self._keydir / "id_ed25519.pub"
        subprocess.run(
            ["ssh-keygen", "-t", "ed25519", "-N", "", "-q", "-f", str(self.key_path)],
            check=True,
        )
        self.public_key = self.pub_path.read_text().strip()

    # -- provisioning -------------------------------------------------------
    def create(self, name: str, dc: str, disk_gb: int = 20,
               ports: str | None = None) -> Pod:
        pod = runpod.create_pod(
            name=name,
            image_name=IMAGE,
            instance_id=INSTANCE,
            container_disk_in_gb=disk_gb,
            ports=ports or PORTS,
            support_public_ip=True,
            cloud_type="SECURE",
            data_center_id=dc,
            env={"PUBLIC_KEY": self.public_key},
        )
        p = Pod(pod_id=pod["id"], dc=dc, name=name)
        self.pods.append(p)
        return p

    def create_pair(self, prefix: str, want_cross_dc: bool,
                    ports: str | None = None) -> tuple[Pod, Pod]:
        """Place two pods, preferring different DCs for a WAN comparison."""
        placed: list[Pod] = []
        roles = ["recv", "send"]
        used_dcs: list[str] = []
        for role in roles:
            last_err = None
            for dc in DC_CANDIDATES:
                if want_cross_dc and placed and dc in used_dcs:
                    continue
                try:
                    p = self.create(f"{prefix}-{role}", dc, ports=ports)
                    placed.append(p)
                    used_dcs.append(dc)
                    break
                except Exception as e:  # capacity → next DC
                    last_err = e
                    print(f"  {role}@{dc}: {e}", flush=True)
            else:
                raise RuntimeError(f"could not place {role} pod: {last_err}")
        return placed[0], placed[1]

    def _ports(self, pod_id: str) -> tuple[str, list[dict]]:
        q = ('query { pod(input:{podId:"%s"}) { desiredStatus runtime { ports '
             '{ ip isIpPublic privatePort publicPort type } } } }' % pod_id)
        data = run_graphql_query(q, runpod.api_key)
        pod = data.get("data", {}).get("pod") or {}
        rt = pod.get("runtime")
        return pod.get("desiredStatus", ""), ((rt or {}).get("ports") or [])

    def wait_ready(self, pod: Pod, timeout_s: int = 420) -> None:
        """Wait for public ports to be assigned, then for SSH to answer."""
        end = time.time() + timeout_s
        while time.time() < end:
            _status, ports = self._ports(pod.pod_id)
            pub = {}
            for p in ports:
                if not p.get("isIpPublic"):
                    continue
                pub[p["privatePort"]] = (p["ip"], p["publicPort"])
            if 22 in pub:
                pod.public_ip = pub[22][0]
                pod.ssh_port = pub[22][1]
                pod.udp_port = pub.get(7000, ("", 0))[1]
                pod.croc_port = pub.get(9009, ("", 0))[1]
                pod.iperf_port = pub.get(5201, ("", 0))[1]
                pod.pub = pub
                if self._ssh_ok(pod):
                    return
            time.sleep(5)
        raise TimeoutError(f"pod {pod.name} ({pod.pod_id}) never became SSH-ready")

    # -- ssh/scp ------------------------------------------------------------
    def _ssh_base(self, pod: Pod) -> list[str]:
        return [
            "ssh", "-i", str(self.key_path),
            "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
            "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=10",
            "-p", str(pod.ssh_port), f"root@{pod.public_ip}",
        ]

    def _ssh_ok(self, pod: Pod) -> bool:
        try:
            r = subprocess.run(self._ssh_base(pod) + ["true"],
                               capture_output=True, timeout=15)
            return r.returncode == 0
        except Exception:
            return False

    def ssh(self, pod: Pod, cmd: str, timeout: int = 1800, check: bool = True,
            tty: bool = False) -> subprocess.CompletedProcess:
        base = self._ssh_base(pod)
        if tty:
            base = base[:1] + ["-tt"] + base[1:]  # force a pty (e.g. croc file-mode)
        r = subprocess.run(base + [cmd], capture_output=True, text=True, timeout=timeout,
                           stdin=subprocess.DEVNULL)
        if check and r.returncode != 0:
            raise RuntimeError(f"ssh {pod.name} `{cmd[:60]}` failed:\n{r.stderr}")
        return r

    def ssh_bg(self, pod: Pod, cmd: str) -> subprocess.Popen:
        """Run cmd on the pod via a PERSISTENT ssh channel, returning the Popen.

        The remote process lives as long as the returned Popen is alive; killing
        the Popen closes the channel and SIGHUPs the remote process. Use this for
        receiver-side servers (flux recv, iperf3 -s, croc relay) so they don't die
        the instant a short-lived ssh session ends.

        Local stdout/stderr are discarded: a long-running server's output must not
        fill an unread pipe, or channel backpressure stalls the remote process
        (and with it the transfer). Redirect the remote command to a pod-side file
        if you need its log.
        """
        return subprocess.Popen(
            self._ssh_base(pod) + [cmd],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    def scp_to(self, pod: Pod, local: str, remote: str) -> None:
        cmd = [
            "scp", "-i", str(self.key_path),
            "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
            "-o", "LogLevel=ERROR",
            "-P", str(pod.ssh_port), local, f"root@{pod.public_ip}:{remote}",
        ]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if r.returncode != 0:
            raise RuntimeError(f"scp to {pod.name} failed:\n{r.stderr}")

    # -- teardown -----------------------------------------------------------
    def terminate_all(self) -> None:
        for p in self.pods:
            try:
                runpod.terminate_pod(p.pod_id)
                print(f"terminated {p.name} ({p.pod_id})", flush=True)
            except Exception as e:
                print(f"WARN: terminate {p.pod_id} failed: {e} — CHECK CONSOLE", flush=True)
