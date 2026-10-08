"""Flux large-file transfer benchmark on Runpod.

Provisions two public-IP CPU pods and transfers a large random file from the
sender to the receiver using Flux (direct QUIC) and the common alternatives
(scp, rsync, rclone/SFTP, croc), plus an iperf3 network ceiling. Reports
median throughput per tool/size and always tears the pods down.

    uv run --with 'runpod>=1.12.0' python bench/run.py            # full matrix
    uv run --with 'runpod>=1.12.0' python bench/run.py --smoke    # cheap de-risk

Needs RUNPOD_API_KEY in the environment (Makefile sources bench/.env).

Payloads are RAM-backed (/dev/shm) by default to isolate network + CPU — the
small CPU pods' container disk caps at ~85 MiB/s, which would mask the transport
comparison. A disk-backed size is included for a realistic large-file number.
"""
from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

from harness import Fleet, Pod

REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "bench" / "results"
CERT = "/root/flux-cert.pem"
KEY = "/root/flux-key.pem"
SSHKEY = "/root/.ssh/bench_id"  # private key placed on sender to reach receiver


def sh(fleet: Fleet, pod: Pod, cmd: str, **kw):
    return fleet.ssh(pod, cmd, **kw)


def build_flux(goos: str | None = None, name: str = "flux-native") -> Path:
    out = RESULTS / name
    RESULTS.mkdir(parents=True, exist_ok=True)
    env = {**os.environ}
    if goos:
        env |= {"GOOS": goos, "GOARCH": "amd64", "CGO_ENABLED": "0"}
    subprocess.run(["go", "build", "-o", str(out), "./cmd/flux"], cwd=REPO, env=env, check=True)
    return out


def setup_pod(fleet: Fleet, pod: Pod, flux_bin: Path, cert: Path, key: Path, is_sender: bool) -> None:
    print(f"setup {pod.name} ({pod.dc}) ...", flush=True)
    sh(fleet, pod,
       "export DEBIAN_FRONTEND=noninteractive; "
       "apt-get update -qq && apt-get install -y -qq rsync iperf3 curl >/dev/null 2>&1 || true",
       timeout=600, check=False)
    sh(fleet, pod, "curl -sS https://rclone.org/install.sh | bash >/dev/null 2>&1 || true",
       timeout=300, check=False)
    sh(fleet, pod, "curl -sSL https://getcroc.schollz.com | bash >/dev/null 2>&1 || true",
       timeout=300, check=False)
    # Enlarge /dev/shm so RAM-backed payloads fit (pods run as root).
    sh(fleet, pod, "mount -o remount,size=3G /dev/shm || true", check=False)
    sh(fleet, pod, "mkdir -p /root/dst /dev/shm/dst")
    fleet.scp_to(pod, str(flux_bin), "/usr/local/bin/flux")
    sh(fleet, pod, "chmod +x /usr/local/bin/flux")
    fleet.scp_to(pod, str(cert), CERT)
    fleet.scp_to(pod, str(key), KEY)
    if is_sender:
        fleet.scp_to(pod, str(fleet.key_path), SSHKEY)
        sh(fleet, pod, f"chmod 600 {SSHKEY}")
    have = sh(fleet, pod,
              "for t in flux scp rsync rclone croc iperf3; do "
              "printf '%s=%s ' \"$t\" \"$(command -v $t || echo MISSING)\"; done",
              check=False).stdout.strip()
    print(f"  tools[{pod.name}]: {have}", flush=True)


def gen_payload(fleet: Fleet, sender: Pod, src: str, mib: int) -> str:
    sh(fleet, sender, f"dd if=/dev/urandom of={src} bs=1M count={mib} status=none", timeout=900)
    return sh(fleet, sender, f"sha256sum {src} | cut -d' ' -f1").stdout.strip()


def verify(fleet: Fleet, recv: Pod, dstfile: str, want_sha: str) -> bool:
    got = sh(fleet, recv, f"sha256sum {dstfile} 2>/dev/null | cut -d' ' -f1", check=False).stdout.strip()
    return got == want_sha


# -- per-tool transfer runners: return seconds, raise on failure -------------

# Flux uses its default QUIC settings (which perform well on clean paths). GSO is
# only disabled when BENCH_DISABLE_GSO=1, for the cross-DC public-UDP path where
# coalesced sends get black-holed; forcing it off on clean paths hurts nothing
# measurable but isn't the default here.
import os as _os
FLUX_ENV = "QUIC_GO_DISABLE_RECEIVE_BUFFER_WARNING=true"
if _os.environ.get("BENCH_DISABLE_GSO") == "1":
    FLUX_ENV += " QUIC_GO_DISABLE_GSO=true"


def run_flux(fleet: Fleet, s: Pod, r: Pod, src: str, dstdir: str, dstfile: str) -> float:
    recv = fleet.ssh_bg(r, f"{FLUX_ENV} flux recv {dstdir} --direct --listen :7000 "
                           f"--cert {CERT} --key {KEY} >/root/flux_recv.log 2>&1")
    try:
        time.sleep(3)
        peer = f"{r.public_ip}:{r.udp_port}"
        t0 = time.monotonic()
        res = sh(fleet, s, f"{FLUX_ENV} flux send {src} --direct --peer {peer} --cert {CERT} --key {KEY} "
                           f">/root/flux_send.log 2>&1", timeout=1800, check=False)
        dt = time.monotonic() - t0
        if res.returncode != 0:
            slog = sh(fleet, s, "tail -2 /root/flux_send.log", check=False).stdout
            rlog = sh(fleet, r, "tail -2 /root/flux_recv.log", check=False).stdout
            raise RuntimeError(f"flux send rc={res.returncode} send:{slog!r} recv:{rlog!r}")
        return dt
    finally:
        _kill(recv)


def run_scp(fleet: Fleet, s: Pod, r: Pod, src: str, dstdir: str, dstfile: str) -> float:
    opts = f"-i {SSHKEY} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -P {r.ssh_port}"
    t0 = time.monotonic()
    sh(fleet, s, f"scp {opts} {src} root@{r.public_ip}:{dstfile}", timeout=1800)
    return time.monotonic() - t0


def run_rsync(fleet: Fleet, s: Pod, r: Pod, src: str, dstdir: str, dstfile: str) -> float:
    ssh = f"ssh -i {SSHKEY} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -p {r.ssh_port}"
    t0 = time.monotonic()
    sh(fleet, s, f"rsync -W -e '{ssh}' {src} root@{r.public_ip}:{dstfile}", timeout=1800)
    return time.monotonic() - t0


def run_rclone(fleet: Fleet, s: Pod, r: Pod, src: str, dstdir: str, dstfile: str) -> float:
    remote = (f":sftp,host={r.public_ip},port={r.ssh_port},user=root,"
              f"key_file={SSHKEY},set_modtime=false:")
    t0 = time.monotonic()
    sh(fleet, s, f"rclone copy {src} '{remote}{dstdir}/' "
                 f"--sftp-disable-hashcheck --no-check-dest --transfers=1", timeout=1800)
    return time.monotonic() - t0


def run_croc(fleet: Fleet, s: Pod, r: Pod, src: str, dstdir: str, dstfile: str) -> float:
    # croc over a non-TTY ssh session treats piped stdin as the payload, so feed
    # the file via stdin deterministically rather than fighting arg parsing.
    relay_addr = f"{r.public_ip}:{r.croc_port}"
    code = "fluxbench-code-123"
    relay = fleet.ssh_bg(r, "croc relay --ports 9009")
    recv = None
    try:
        time.sleep(2)
        recv = fleet.ssh_bg(r, f"cd {dstdir} && croc --relay {relay_addr} --yes {code} "
                               f">/root/croc_recv.log 2>&1")
        time.sleep(1)
        # A pty makes croc use file-mode (non-tty stdin is treated as the payload,
        # which yields "Sending 0 files").
        t0 = time.monotonic()
        res = fleet.ssh(s, f"croc --relay {relay_addr} send --code {code} {src} "
                           f">/root/croc_send.log 2>&1", timeout=1800, check=False, tty=True)
        dt = time.monotonic() - t0
        if res.returncode != 0:
            slog = sh(fleet, s, "tail -3 /root/croc_send.log", check=False).stdout
            raise RuntimeError(f"croc send rc={res.returncode}: {slog!r}")
        # croc writes into the receiver's cwd under the source basename.
        sh(fleet, r, f"mv {dstdir}/{Path(src).name} {dstfile} 2>/dev/null || true", check=False)
        return dt
    finally:
        _kill(recv)
        _kill(relay)


def run_iperf(fleet: Fleet, s: Pod, r: Pod) -> float:
    srv = fleet.ssh_bg(r, "iperf3 -s -p 5201 -1")
    try:
        time.sleep(1.5)
        out = sh(fleet, s, f"iperf3 -c {r.public_ip} -p {r.iperf_port} -t 10 -J", timeout=120).stdout
        data = json.loads(out)
        return data["end"]["sum_received"]["bits_per_second"] / 8 / (1024 * 1024)
    finally:
        _kill(srv)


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


TOOLS = {"flux": run_flux, "scp": run_scp, "rsync": run_rsync, "rclone": run_rclone, "croc": run_croc}


def main() -> int:
    smoke = "--smoke" in sys.argv
    if smoke:
        sizes = [("256MiB-ram", 256, "/dev/shm")]
        tools = ["flux", "scp"]
        reps = 1
    else:
        sizes = [("512MiB-ram", 512, "/dev/shm"), ("2GiB-ram", 2048, "/dev/shm")]
        tools = ["flux", "scp", "rsync", "rclone", "croc"]
        reps = 3

    # Optional env overrides (handy for quick cross-DC validation runs).
    if os.environ.get("BENCH_SIZES_MIB"):
        sizes = [(f"{m}MiB-ram", int(m), "/dev/shm") for m in os.environ["BENCH_SIZES_MIB"].split(",")]
    if os.environ.get("BENCH_TOOLS"):
        tools = os.environ["BENCH_TOOLS"].split(",")
    if os.environ.get("BENCH_REPS"):
        reps = int(os.environ["BENCH_REPS"])
    want_cross = os.environ.get("BENCH_CROSS", "0" if smoke else "1") == "1"

    flux_linux = build_flux("linux", "flux-linux-amd64")
    native = build_flux(None, "flux-native")
    cert, key = RESULTS / "bench-cert.pem", RESULTS / "bench-key.pem"
    subprocess.run([str(native), "keygen", str(cert), str(key)], check=True, stderr=subprocess.DEVNULL)

    fleet = Fleet()
    results: list[dict] = []
    meta: dict = {}
    try:
        print("provisioning pods ...", flush=True)
        recv, send = fleet.create_pair("flux-bench", want_cross_dc=want_cross)
        for p in (recv, send):
            fleet.wait_ready(p)
            print(f"  {p.name} ready: {p.public_ip} ssh:{p.ssh_port} udp:{p.udp_port} "
                  f"croc:{p.croc_port} iperf:{p.iperf_port} ({p.dc})", flush=True)
        meta = {"recv_dc": recv.dc, "send_dc": send.dc, "cross_dc": recv.dc != send.dc,
                "instance": os.environ.get("BENCH_INSTANCE", "cpu3c-2-4"),
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        setup_pod(fleet, recv, flux_linux, cert, key, is_sender=False)
        setup_pod(fleet, send, flux_linux, cert, key, is_sender=True)

        # Round-trip latency (ping) for context.
        try:
            png = sh(fleet, send, f"ping -c 5 -q {recv.public_ip}", check=False).stdout
            for line in png.splitlines():
                if "rtt" in line or "round-trip" in line:
                    meta["rtt"] = line.strip()
        except Exception:
            pass
        try:
            meta["iperf_mibps"] = run_iperf(fleet, send, recv)
            print(f"iperf3 ceiling: {meta['iperf_mibps']:.1f} MiB/s", flush=True)
        except Exception as e:
            print(f"iperf3 failed: {str(e)[:120]}", flush=True)

        for label, mib, bd in sizes:
            src = f"{bd}/blob"
            dstdir = f"{bd}/dst"
            dstfile = f"{dstdir}/blob"
            sha = gen_payload(fleet, send, src, mib)
            size_bytes = mib * 1024 * 1024
            print(f"\n== payload {label} (sha {sha[:12]}…) ==", flush=True)
            for tool in tools:
                for rep in range(reps):
                    sh(fleet, recv, f"rm -f {dstfile}", check=False)
                    try:
                        dt = TOOLS[tool](fleet, send, recv, src, dstdir, dstfile)
                        ok = verify(fleet, recv, dstfile, sha)
                        mibps = (size_bytes / (1024 * 1024)) / dt if dt > 0 else 0
                        results.append({"tool": tool, "size": label, "size_bytes": size_bytes,
                                        "rep": rep, "seconds": dt, "mibps": mibps, "ok": ok})
                        print(f"  {tool:7} {label} rep{rep}: {dt:7.2f}s  {mibps:7.1f} MiB/s  ok={ok}", flush=True)
                    except Exception as e:
                        results.append({"tool": tool, "size": label, "rep": rep, "error": str(e)[:200]})
                        print(f"  {tool:7} {label} rep{rep}: ERROR {str(e)[:140]}", flush=True)
    finally:
        fleet.terminate_all()

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = {"meta": meta, "results": results}
    (RESULTS / "latest.json").write_text(json.dumps(out, indent=2))
    print(f"\nwrote {RESULTS / 'latest.json'}", flush=True)
    summarize(out)
    return 0


def summarize(out: dict) -> None:
    rows: dict[tuple[str, str], list[float]] = {}
    for r in out["results"]:
        if "mibps" in r and r.get("ok"):
            rows.setdefault((r["size"], r["tool"]), []).append(r["mibps"])
    print("\n== median throughput (MiB/s) ==")
    for (size, tool), vals in sorted(rows.items()):
        print(f"  {size:11} {tool:7} {statistics.median(vals):8.1f}  (n={len(vals)})")


if __name__ == "__main__":
    sys.exit(main())
