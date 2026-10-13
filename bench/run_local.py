"""Local-machine <-> Runpod-pod transfer benchmark.

Measures moving a file between THIS machine (a dev box behind NAT) and a single
public-IP Runpod pod, in both directions, comparing Flux against the tools people
actually use for this — scp, rsync, rclone, and runpodctl (Runpod's own
croc-based transfer) — plus an iperf3 ceiling.

Two directions, and NAT makes them asymmetric for Flux:

  * UPLOAD (local -> pod): Flux `--direct` dials the pod's public UDP port. Clean.
  * DOWNLOAD (pod -> local): the pod cannot dial a NAT'd laptop, so the Mac
    dials out instead. `flux-direct` (new) is the fast path: the pod runs
    `flux send --direct --listen` and the Mac runs `flux recv --direct --peer`,
    dialing the pod's public UDP ports and pulling the file over its own
    outbound connection — direct QUIC, no relay (the dial/listen role is
    decoupled from send/recv). `flux-relay` runs `flux signal` + `flux relay`
    on the pod and the Mac dials out over TCP; it completes but is relay-bound.
    `flux` is the old ICE/TURN baseline (hangs on Runpod's static DNAT).
  * `flux-nconn` (upload): --direct --conns N; container ports 7000..7000+N-1,
    dialed via an explicit --peer list of their (arbitrary) mapped public ports.
  Env: BENCH_CONNS=4, BENCH_UDP_BATCH=1, BENCH_UP_TOOLS, BENCH_DOWN_TOOLS.
    The TCP tools and runpodctl have no such constraint.

The payload size is chosen from an iperf3 probe so each transfer runs ~20s
regardless of the local link. Always tears the pod down (finally); `make
bench-down` is the safety net.

    uv run --with 'runpod>=1.12.0' python bench/run_local.py
    uv run --with 'runpod>=1.12.0' python bench/run_local.py --smoke
"""
from __future__ import annotations

import json
import os
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

from _util import BenchFailure, assert_completed, median_mibps, within_factor
from harness import Fleet, Pod

REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "bench" / "results"
SCRATCH = Path(os.environ.get("BENCH_SCRATCH", "/tmp/flux-local-bench"))
CERT = "/root/flux-cert.pem"
KEY = "/root/flux-key.pem"
SSHKEY = "/root/.ssh/bench_id"  # not used locally; local uses Fleet.key_path
FLUX_CONNS = int(os.environ.get("BENCH_CONNS", "4"))
BASE_UDP = 7000
RELAY_PORT = 7100  # `flux relay --listen :7100` on the pod (tcp); 8081 is taken by nginx on the base image
# ssh(22), flux-direct(7000..7000+N-1/udp), signaling(8080), relay(8081), TURN(3478/udp),
# http+runpodctl(9009), iperf(5201)
PORTS_LOCAL = ",".join(["22/tcp"] + [f"{BASE_UDP + i}/udp" for i in range(FLUX_CONNS)]
                       + ["8080/tcp", f"{RELAY_PORT}/tcp", "3478/udp", "9009/tcp", "5201/tcp"])
FLUX_ENV = ("QUIC_GO_DISABLE_RECEIVE_BUFFER_WARNING=true RUNPOD_API_KEY=x "
            f"FLUX_UDP_BATCH={os.environ.get('BENCH_UDP_BATCH', '1')}")
if os.environ.get("BENCH_DISABLE_GSO", "1") == "1":  # cross-internet public UDP: GSO off by default
    FLUX_ENV += " QUIC_GO_DISABLE_GSO=true"
CODE_RE = re.compile(r"code is:\s*([0-9a-z-]+)", re.IGNORECASE)


def build(goos: str | None, pkg: str, name: str) -> Path:
    out = RESULTS / name
    RESULTS.mkdir(parents=True, exist_ok=True)
    env = {**os.environ}
    if goos:
        env |= {"GOOS": goos, "GOARCH": "amd64", "CGO_ENABLED": "0"}
    subprocess.run(["go", "build", "-o", str(out), pkg], cwd=REPO, env=env, check=True)
    return out


def loc(cmd: str, timeout: int = 3600, check: bool = True, env: dict | None = None) -> subprocess.CompletedProcess:
    """Run a shell command on THIS machine."""
    e = {**os.environ, **(env or {})}
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout, env=e)
    if check and r.returncode != 0:
        raise RuntimeError(f"local `{cmd[:70]}` rc={r.returncode}: {r.stderr.strip()[:160]}")
    return r


def loc_bg(cmd: str, logfile: Path, env: dict | None = None) -> subprocess.Popen:
    e = {**os.environ, **(env or {})}
    f = open(logfile, "wb")
    return subprocess.Popen(cmd, shell=True, stdout=f, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL, env=e)


def ssh_opts(pod: Pod, fleet: Fleet) -> str:
    return (f"-i {fleet.key_path} -o StrictHostKeyChecking=no "
            f"-o UserKnownHostsFile=/dev/null -o LogLevel=ERROR")


def sha_local(path: Path) -> str:
    return loc(f"shasum -a 256 {path} | cut -d' ' -f1").stdout.strip()


def sha_pod(fleet: Fleet, pod: Pod, path: str) -> str:
    return fleet.ssh(pod, f"sha256sum {path} 2>/dev/null | cut -d' ' -f1", check=False).stdout.strip()


def _kill(proc) -> None:
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=5)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def setup_pod(fleet: Fleet, pod: Pod, flux_bin: Path, http_bin: Path, cert: Path, key: Path) -> None:
    print(f"setup pod ({pod.dc}) ...", flush=True)
    fleet.ssh(pod, "export DEBIAN_FRONTEND=noninteractive; "
                   "apt-get update -qq && apt-get install -y -qq rsync iperf3 curl >/dev/null 2>&1 || true",
              timeout=600, check=False)
    fleet.ssh(pod, "curl -sS https://rclone.org/install.sh | bash >/dev/null 2>&1 || true",
              timeout=300, check=False)
    fleet.ssh(pod, "curl -sSL cli.runpod.net | bash >/dev/null 2>&1 || "
                   "(wget -qO- cli.runpod.net | bash) >/dev/null 2>&1 || true",
              timeout=300, check=False)
    fleet.ssh(pod, "mkdir -p /root/src /root/dst")
    fleet.scp_to(pod, str(flux_bin), "/usr/local/bin/flux")
    fleet.scp_to(pod, str(http_bin), "/usr/local/bin/httpntcp")
    fleet.ssh(pod, "chmod +x /usr/local/bin/flux /usr/local/bin/httpntcp")
    fleet.scp_to(pod, str(cert), CERT)
    fleet.scp_to(pod, str(key), KEY)
    have = fleet.ssh(pod, "for t in flux httpntcp scp rsync rclone runpodctl iperf3; do "
                          "printf '%s=%s ' \"$t\" \"$(command -v $t || echo MISSING)\"; done",
                     check=False).stdout.strip()
    print(f"  pod tools: {have}", flush=True)


def iperf(fleet: Fleet, pod: Pod, reverse: bool) -> float:
    srv = fleet.ssh_bg(pod, "iperf3 -s -p 5201 -1")
    try:
        time.sleep(1.5)
        flag = "-R" if reverse else ""
        out = loc(f"iperf3 -c {pod.public_ip} -p {pod.iperf_port} -t 8 {flag} -J").stdout
        return json.loads(out)["end"]["sum_received"]["bits_per_second"] / 8 / (1024 * 1024)
    finally:
        _kill(srv)


# ---------------------------------------------------------------- UPLOAD modes
# local is the source; pod receives.

def up_flux(fleet, pod, src: Path, name: str) -> float:
    recv = fleet.ssh_bg(pod, f"{FLUX_ENV} flux recv /root/dst --direct --listen :7000 "
                             f"--cert {CERT} --key {KEY} >/root/flux_recv.log 2>&1")
    try:
        time.sleep(3)
        t0 = time.monotonic()
        loc(f"{FLUX_ENV} {FLUX} send {src} --direct --peer {pod.public_ip}:{pod.udp_port} "
            f"--cert {LCERT} --key {LKEY}")
        return time.monotonic() - t0
    finally:
        _kill(recv)


def up_flux_nconn(fleet, pod, src: Path, name: str) -> float:
    """Direct upload over FLUX_CONNS UDP ports (same --conns both ends)."""
    # Public ports are mapped arbitrarily: pass an explicit list in
    # container-port order (index-aligned with the listener's 7000, 7001, ...).
    missing = [BASE_UDP + i for i in range(FLUX_CONNS) if BASE_UDP + i not in pod.pub]
    if missing:
        raise RuntimeError(f"container UDP ports not mapped on pod: {missing}")
    peers = ",".join(f"{pod.public_ip}:{pod.pub[BASE_UDP + i][1]}" for i in range(FLUX_CONNS))
    recv = fleet.ssh_bg(pod, f"{FLUX_ENV} flux recv /root/dst --direct --listen :{BASE_UDP} "
                             f"--conns {FLUX_CONNS} --cert {CERT} --key {KEY} "
                             f">/root/flux_recv.log 2>&1")
    try:
        time.sleep(3)
        t0 = time.monotonic()
        loc(f"{FLUX_ENV} {FLUX} send {src} --direct --peer {peers} "
            f"--conns {FLUX_CONNS} --cert {LCERT} --key {LKEY}")
        return time.monotonic() - t0
    finally:
        _kill(recv)


def up_scp(fleet, pod, src: Path, name: str) -> float:
    o = ssh_opts(pod, fleet)
    t0 = time.monotonic()
    loc(f"scp {o} -P {pod.ssh_port} {src} root@{pod.public_ip}:/root/dst/{name}")
    return time.monotonic() - t0


def up_rsync(fleet, pod, src: Path, name: str) -> float:
    o = ssh_opts(pod, fleet)
    t0 = time.monotonic()
    loc(f"rsync -W -e 'ssh {o} -p {pod.ssh_port}' {src} root@{pod.public_ip}:/root/dst/{name}")
    return time.monotonic() - t0


def up_rclone(fleet, pod, src: Path, name: str) -> float:
    remote = (f":sftp,host={pod.public_ip},port={pod.ssh_port},user=root,"
              f"key_file={fleet.key_path},set_modtime=false:")
    t0 = time.monotonic()
    loc(f"rclone copyto {src} '{remote}/root/dst/{name}' --sftp-disable-hashcheck --no-check-dest")
    return time.monotonic() - t0


def up_runpodctl(fleet, pod, src: Path, name: str) -> float:
    log = SCRATCH / "rpctl_send.log"
    log.unlink(missing_ok=True)
    send = loc_bg(f"runpodctl send {src}", log)
    try:
        code = _await_code(lambda: log.read_text() if log.exists() else "")
        t0 = time.monotonic()
        fleet.ssh(pod, f"cd /root/dst && mv {name} {name}.bak 2>/dev/null; runpodctl receive {code}",
                  timeout=3600)
        # runpodctl writes the source basename; normalize to `name`.
        fleet.ssh(pod, f"cd /root/dst && [ -f {src.name} ] && mv -f {src.name} {name} || true", check=False)
        return time.monotonic() - t0
    finally:
        _kill(send)


# -------------------------------------------------------------- DOWNLOAD modes
# pod is the source; local receives.

def down_flux(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    sig_port = pod.pub.get(8080, ("", 0))[1]
    turn_port = pod.pub.get(3478, ("", 0))[1]
    if not sig_port or not turn_port:
        raise RuntimeError("signaling/TURN ports not mapped")
    signal = fleet.ssh_bg(pod, f"{FLUX_ENV} flux signal --addr :8080 --dev "
                               f"--turn-addr :3478 --turn-public-ip {pod.public_ip} "
                               f">/root/flux_signal.log 2>&1")
    code = "localdl"
    stun = "stun:stun.l.google.com:19302"
    turn = f"turn:{pod.public_ip}:{turn_port}?flux:flux"
    sig = f"ws://{pod.public_ip}:{sig_port}/ws"
    try:
        time.sleep(3)
        # pod sends; local receives.
        send = fleet.ssh_bg(pod, f"{FLUX_ENV} flux send {podsrc} --code {code} --signal {sig} "
                                 f"--stun {stun} --turn '{turn}' >/root/flux_send.log 2>&1")
        try:
            time.sleep(1)
            t0 = time.monotonic()
            try:
                loc(f"{FLUX_ENV} {FLUX} recv {dst} --code {code} --signal {sig} "
                    f"--stun {stun} --turn '{turn}'", timeout=150)
            except Exception as e:
                # Capture pod-side evidence before the pod is torn down: on Runpod,
                # ICE/TURN need ephemeral UDP ports the static DNAT doesn't forward.
                slog = fleet.ssh(pod, "tail -3 /root/flux_send.log", check=False).stdout.strip()
                raise RuntimeError(f"{e} | pod send: {slog[:200]}")
            return time.monotonic() - t0
        finally:
            _kill(send)
    finally:
        _kill(signal)


def down_flux_direct(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    """Direct download: the NAT'd Mac DIALS the pod's public UDP ports to receive.

    The pod runs `flux send --direct --listen` (QUIC server) and pushes once the
    Mac connects; the Mac runs `flux recv --direct --peer` (QUIC client), dialing
    out through its own NAT. No relay, no inbound reachability to the Mac — the
    capability unlocked by decoupling the dial/listen role from send/recv. Mapped
    public ports are arbitrary, so pass an explicit --peer list in container-port
    order (index-aligned with the pod's 7000, 7001, ... listeners).
    """
    missing = [BASE_UDP + i for i in range(FLUX_CONNS) if BASE_UDP + i not in pod.pub]
    if missing:
        raise RuntimeError(f"container UDP ports not mapped on pod: {missing}")
    peers = ",".join(f"{pod.public_ip}:{pod.pub[BASE_UDP + i][1]}" for i in range(FLUX_CONNS))
    send = fleet.ssh_bg(pod, f"{FLUX_ENV} flux send {podsrc} --direct --listen :{BASE_UDP} "
                             f"--conns {FLUX_CONNS} --cert {CERT} --key {KEY} "
                             f">/root/flux_send.log 2>&1")
    try:
        time.sleep(3)  # let the pod bind its UDP listeners before the Mac dials
        t0 = time.monotonic()
        try:
            loc(f"{FLUX_ENV} {FLUX} recv {dst} --direct --peer {peers} "
                f"--conns {FLUX_CONNS} --cert {LCERT} --key {LKEY}", timeout=600)
        except Exception as e:
            slog = fleet.ssh(pod, "tail -5 /root/flux_send.log", check=False).stdout.strip()
            raise RuntimeError(f"{e} | pod send: {slog[:300]}")
        return time.monotonic() - t0
    finally:
        _kill(send)


def down_flux_relay(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    """Relay-first download: pod -> NAT'd Mac, no ICE/TURN, no inbound UDP.

    Pod: `flux signal --dev` (:8080) + `flux relay --dev` (:8081) + `flux send`
    (dials both over loopback). Mac: `flux recv` dials the pod's mapped public
    TCP ports with N relay connections. The servers speak plain HTTP, so ws://.
    """
    sig_port = pod.pub.get(8080, ("", 0))[1]
    relay_port = pod.pub.get(RELAY_PORT, ("", 0))[1]
    if not sig_port or not relay_port:
        raise RuntimeError("signaling/relay ports not mapped")
    code = "localrelay"
    signal = fleet.ssh_bg(pod, f"{FLUX_ENV} flux signal --addr :8080 --dev "
                               f">/root/flux_signal.log 2>&1")
    relay = fleet.ssh_bg(pod, f"{FLUX_ENV} flux relay --listen :{RELAY_PORT} --dev "
                              f">/root/flux_relay.log 2>&1")
    try:
        time.sleep(3)
        send = fleet.ssh_bg(pod, f"{FLUX_ENV} flux send {podsrc} --code {code} "
                                 f"--signal ws://127.0.0.1:8080/ws "
                                 f"--relay-url ws://127.0.0.1:{RELAY_PORT} --conns {FLUX_CONNS} "
                                 f">/root/flux_send.log 2>&1")
        try:
            _await_pod_log(fleet, pod, "/root/flux_send.log")
            t0 = time.monotonic()
            try:
                loc(f"{FLUX_ENV} {FLUX} recv {dst} --code {code} "
                    f"--signal ws://{pod.public_ip}:{sig_port}/ws "
                    f"--relay-url ws://{pod.public_ip}:{relay_port} --conns {FLUX_CONNS}",
                    timeout=300)
            except Exception as e:
                slog = fleet.ssh(pod, "echo '--relay--'; cat /root/flux_relay.log; "
                                      "echo '--signal--'; cat /root/flux_signal.log; "
                                      "echo '--send--'; tail -5 /root/flux_send.log",
                                 check=False).stdout.strip()
                raise RuntimeError(f"{e} | pod logs:\n{slog[:600]}")
            return time.monotonic() - t0
        finally:
            _kill(send)
    finally:
        _kill(relay)
        _kill(signal)


def _await_pod_log(fleet, pod, path: str, tries: int = 30) -> None:
    """Poll until the pod-side process wrote its first log line (sender has
    started and dialed signaling), bounded; proceed regardless on timeout."""
    for _ in range(tries):
        out = fleet.ssh(pod, f"cat {path} 2>/dev/null", check=False).stdout
        if out.strip():
            return
        time.sleep(0.5)
    print(f"  warn: {path} still empty after {tries * 0.5:.0f}s; proceeding", flush=True)


def down_http(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    srv = fleet.ssh_bg(pod, "httpntcp serve /root/src --listen :9009")
    try:
        time.sleep(2)
        t0 = time.monotonic()
        loc(f"{HTTP} fetch --from {pod.public_ip}:{pod.croc_port} --out {dst} --conns 8 "
            f"--retries 3 {name}")
        return time.monotonic() - t0
    finally:
        _kill(srv)


def down_scp(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    o = ssh_opts(pod, fleet)
    t0 = time.monotonic()
    loc(f"scp {o} -P {pod.ssh_port} root@{pod.public_ip}:{podsrc} {dst}/{name}")
    return time.monotonic() - t0


def down_rsync(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    o = ssh_opts(pod, fleet)
    t0 = time.monotonic()
    loc(f"rsync -W -e 'ssh {o} -p {pod.ssh_port}' root@{pod.public_ip}:{podsrc} {dst}/{name}")
    return time.monotonic() - t0


def down_rclone(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    remote = (f":sftp,host={pod.public_ip},port={pod.ssh_port},user=root,"
              f"key_file={fleet.key_path},set_modtime=false:")
    t0 = time.monotonic()
    loc(f"rclone copyto '{remote}{podsrc}' {dst}/{name} --sftp-disable-hashcheck --no-check-dest")
    return time.monotonic() - t0


def down_runpodctl(fleet, pod, dst: Path, name: str, podsrc: str) -> float:
    fleet.ssh(pod, "rm -f /root/rpctl_send.log", check=False)
    send = fleet.ssh_bg(pod, f"runpodctl send {podsrc} >/root/rpctl_send.log 2>&1")
    try:
        code = _await_code(lambda: fleet.ssh(pod, "cat /root/rpctl_send.log 2>/dev/null",
                                             check=False).stdout)
        t0 = time.monotonic()
        loc(f"cd {dst} && runpodctl receive {code}", timeout=3600)
        src_base = Path(podsrc).name
        if src_base != name:
            loc(f"cd {dst} && [ -f {src_base} ] && mv -f {src_base} {name} || true", check=False)
        return time.monotonic() - t0
    finally:
        _kill(send)


def _await_code(read_log, tries: int = 60) -> str:
    for _ in range(tries):
        m = CODE_RE.search(read_log() or "")
        if m:
            return m.group(1)
        time.sleep(0.5)
    raise RuntimeError("runpodctl: never printed a transfer code")


UP = {"flux": up_flux, "flux-nconn": up_flux_nconn, "scp": up_scp, "rsync": up_rsync, "rclone": up_rclone, "runpodctl": up_runpodctl}
DOWN = {"flux": down_flux, "flux-direct": down_flux_direct, "flux-relay": down_flux_relay,
        "http-ntcp": down_http, "scp": down_scp, "rsync": down_rsync,
        "rclone": down_rclone, "runpodctl": down_runpodctl}


def clamp(v: float, lo: int, hi: int) -> int:
    return int(max(lo, min(hi, v)))


def main() -> int:
    global FLUX, HTTP, LCERT, LKEY
    smoke = "--smoke" in sys.argv
    SCRATCH.mkdir(parents=True, exist_ok=True)

    flux_linux = build("linux", "./cmd/flux", "flux-linux-amd64")
    http_linux = build("linux", "./cmd/httpntcp", "httpntcp-linux-amd64")
    FLUX = str(build(None, "./cmd/flux", "flux-native"))
    HTTP = str(build(None, "./cmd/httpntcp", "httpntcp-native"))
    LCERT, LKEY = RESULTS / "bench-cert.pem", RESULTS / "bench-key.pem"
    subprocess.run([FLUX, "keygen", str(LCERT), str(LKEY)], check=True, stderr=subprocess.DEVNULL)

    up_tools = ["flux", "flux-nconn", "scp", "rsync", "rclone", "runpodctl"]
    down_tools = ["flux-direct", "flux-relay", "flux", "http-ntcp", "scp", "rsync", "rclone", "runpodctl"]
    if smoke:  # skip the old ICE `flux` download (up to 150s hang per rep)
        down_tools = ["flux-direct", "flux-relay", "http-ntcp", "runpodctl"]
    if os.environ.get("BENCH_UP_TOOLS"):
        up_tools = os.environ["BENCH_UP_TOOLS"].split(",")
    if os.environ.get("BENCH_DOWN_TOOLS"):
        down_tools = os.environ["BENCH_DOWN_TOOLS"].split(",")
    reps = int(os.environ.get("BENCH_REPS", "1" if smoke else "2"))

    fleet = Fleet()
    results: list[dict] = []
    meta: dict = {}
    try:
        print("provisioning 1 public-IP pod ...", flush=True)
        dcs = os.environ.get("BENCH_DCS", "US-KS-2,US-CA-2,EU-RO-1,CA-MTL-1").split(",")
        pod = None
        for dc in dcs:
            try:
                pod = fleet.create("flux-bench-local", dc, ports=PORTS_LOCAL)
                break
            except Exception as e:
                print(f"  {dc}: {e}", flush=True)
        if pod is None:
            raise RuntimeError("could not place pod in any DC")
        fleet.wait_ready(pod)
        print(f"  pod ready: {pod.public_ip} ssh:{pod.ssh_port} udp:{pod.udp_port} "
              f"sig:{pod.pub.get(8080,('',0))[1]} turn:{pod.pub.get(3478,('',0))[1]} "
              f"http:{pod.croc_port} ({pod.dc})", flush=True)
        meta = {"pod_dc": pod.dc, "instance": os.environ.get("BENCH_INSTANCE", "cpu3c-2-4"),
                "flux_conns": FLUX_CONNS, "udp_batch": os.environ.get("BENCH_UDP_BATCH", "1"),
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        setup_pod(fleet, pod, flux_linux, http_linux, LCERT, LKEY)

        # --- DIAGNOSTIC: full port map + from-Mac reachability of the TCP ports
        # the new flux paths need (8080 signal, RELAY_PORT relay, 7000.. udp).
        print("  pod.pub map:", {k: v[1] for k, v in sorted(pod.pub.items())}, flush=True)
        # Passive check: what is ALREADY listening on the pod before our servers
        # start? (8081 was found occupied by the base image's nginx.)
        ss = fleet.ssh(pod, "ss -tlnp 2>/dev/null | awk '{print $4, $6}' | sort -u", check=False).stdout
        print("  pod pre-existing TCP listeners:\n" + "\n".join(
            "    " + ln for ln in ss.splitlines() if ln.strip()), flush=True)

        up_mibps = iperf(fleet, pod, reverse=False)
        down_mibps = iperf(fleet, pod, reverse=True)
        meta["iperf_up_mibps"] = up_mibps
        meta["iperf_down_mibps"] = down_mibps
        print(f"iperf3: up {up_mibps:.1f} MiB/s  down {down_mibps:.1f} MiB/s", flush=True)

        tgt = 20
        up_mib = 32 if smoke else clamp(up_mibps * tgt, 64, 256)
        down_mib = 32 if smoke else clamp(down_mibps * tgt, 128, 512)
        meta["up_mib"], meta["down_mib"] = up_mib, down_mib

        # ---- UPLOAD ----
        lsrc = SCRATCH / "upblob"
        loc(f"dd if=/dev/urandom of={lsrc} bs=1m count={up_mib} 2>/dev/null")
        up_sha = sha_local(lsrc)
        up_bytes = up_mib * 1024 * 1024
        print(f"\n== UPLOAD local->pod: {up_mib} MiB ==", flush=True)
        for tool in up_tools:
            for rep in range(reps):
                fleet.ssh(pod, "rm -f /root/dst/upblob", check=False)
                rec = {"dir": "up", "tool": tool, "rep": rep, "bytes": up_bytes}
                try:
                    dt = UP[tool](fleet, pod, lsrc, "upblob")
                    ok = sha_pod(fleet, pod, "/root/dst/upblob") == up_sha
                    rec |= {"seconds": dt, "mibps": up_mib / dt if dt > 0 else 0, "ok": ok, "sha_match": ok}
                    print(f"  up   {tool:10} rep{rep}: {dt:8.2f}s {rec['mibps']:7.1f} MiB/s ok={ok}", flush=True)
                except Exception as e:
                    rec |= {"error": str(e)[:200], "ok": False}
                    print(f"  up   {tool:10} rep{rep}: ERROR {str(e)[:120]}", flush=True)
                results.append(rec)

        # ---- DOWNLOAD ----
        podsrc = "/root/src/dnblob"
        fleet.ssh(pod, f"dd if=/dev/urandom of={podsrc} bs=1M count={down_mib} status=none", timeout=900)
        dn_sha = sha_pod(fleet, pod, podsrc)
        dn_bytes = down_mib * 1024 * 1024
        ddst = SCRATCH / "dl"
        print(f"\n== DOWNLOAD pod->local: {down_mib} MiB ==", flush=True)
        for tool in down_tools:
            for rep in range(reps):
                loc(f"rm -rf {ddst} && mkdir -p {ddst}")
                rec = {"dir": "down", "tool": tool, "rep": rep, "bytes": dn_bytes}
                try:
                    dt = DOWN[tool](fleet, pod, ddst, "dnblob", podsrc)
                    ok = sha_local(ddst / "dnblob") == dn_sha if (ddst / "dnblob").exists() else False
                    rec |= {"seconds": dt, "mibps": down_mib / dt if dt > 0 else 0, "ok": ok, "sha_match": ok}
                    print(f"  down {tool:10} rep{rep}: {dt:8.2f}s {rec['mibps']:7.1f} MiB/s ok={ok}", flush=True)
                except Exception as e:
                    rec |= {"error": str(e)[:200], "ok": False}
                    print(f"  down {tool:10} rep{rep}: ERROR {str(e)[:120]}", flush=True)
                results.append(rec)
    finally:
        fleet.terminate_all()

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = {"meta": meta, "results": results}
    (RESULTS / "local.json").write_text(json.dumps(out, indent=2))
    print(f"\nwrote {RESULTS / 'local.json'}", flush=True)
    summarize(out)
    return 0


def summarize(out: dict) -> None:
    rows: dict[tuple[str, str], list[float]] = {}
    for r in out["results"]:
        if r.get("ok") and "mibps" in r:
            rows.setdefault((r["dir"], r["tool"]), []).append(r["mibps"])
    print("\n== median throughput (MiB/s, verified) ==")
    for (d, tool), vals in sorted(rows.items()):
        print(f"  {d:4} {tool:10} {statistics.median(vals):8.1f}  (n={len(vals)})")
    gate(out)


def gate(out: dict) -> None:
    """Report (never raises) the acceptance assertions."""
    relay = [r for r in out["results"] if r["dir"] == "down" and r["tool"] == "flux-relay"]
    if not relay:
        return
    try:
        for r in relay:
            assert_completed(r)
        print("  GATE down flux-relay completes (was a 150s hang): PASS")
    except BenchFailure as e:
        print(f"  GATE down flux-relay completes: FAIL ({e})")
    base = median_mibps([r for r in out["results"]
                         if r["dir"] == "down" and r["tool"] == "http-ntcp"])
    got = median_mibps(relay)
    if base and got:
        print(f"  GATE down flux-relay within 2x of http-ntcp: "
              f"{'PASS' if within_factor(got, base, 2.0) else 'FAIL'} ({got:.1f} vs {base:.1f} MiB/s)")

    # Direct download (Mac dials the pod to receive) is the headline capability:
    # it must complete, and it should crush the relay path on speed.
    direct = [r for r in out["results"] if r["dir"] == "down" and r["tool"] == "flux-direct"]
    if direct:
        try:
            for r in direct:
                assert_completed(r)
            print("  GATE down flux-direct completes (NAT'd Mac dials pod to receive): PASS")
        except BenchFailure as e:
            print(f"  GATE down flux-direct completes: FAIL ({e})")
        d_got = median_mibps(direct)
        if d_got and got:
            print(f"  GATE down flux-direct beats flux-relay: "
                  f"{'PASS' if d_got > got else 'FAIL'} ({d_got:.1f} vs relay {got:.1f} MiB/s)")


if __name__ == "__main__":
    main()
