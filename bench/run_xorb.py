"""Xorb-workload benchmark: Flux vs the transport xet-dc-cache actually uses.

Models a Hugging Face model as a set of (xorb_hash, byte-range) blobs — the real
peer-cache transfer unit, ~16-64 MiB each, ≤64 MiB cap (a 2.78 GiB model = 57
ranges). Transfers a whole model's ranges cross-DC and compares:

  * http-ntcp   — plaintext HTTP/1.1, N ranges over N parallel TCP connections
                  (a faithful stand-in for shim-go/peer_transport.go, the
                  incumbent to beat), with retry.
  * flux-batch  — one Flux QUIC connection, all ranges multiplexed as streams.
  * flux-range  — a fresh Flux connection per range, with retry (tests whether
                  short-lived connections dodge the single-connection loss
                  collapse seen on long transfers).
  * flux-nconn  — BENCH_CONNS (default 4) Flux QUIC connections over N real
                  direct UDP 4-tuples (`--direct --conns N`; container ports
                  7000..7000+N-1, dialed via an explicit --peer list of their
                  mapped public ports). The throughput path; compare with
                  flux-batch (1 conn) for the N-vs-1 delta.
  * flux-relay  — cross-DC fallback (opt-in via BENCH_MODES): signal+relay on the
                  server pod, N relay conns over TCP. Not in the default list.
  * scp         — one familiar reference (small model only).

Payloads are DISK-backed on purpose: the cross-DC WAN (~13-70 MiB/s) is far
below the pods' ~85 MiB/s container disk, so disk is not the bottleneck, and
writing range files to disk matches what the real cache does (one file per
(hash, range)).

    uv run --with 'runpod>=1.12.0' python bench/run_xorb.py
    uv run --with 'runpod>=1.12.0' python bench/run_xorb.py --smoke

Env knobs: BENCH_CROSS=0/1, BENCH_DCS, BENCH_DISABLE_GSO=1, BENCH_HTTP_CONNS=32,
BENCH_CONNS=4 (flux-nconn), BENCH_UDP_BATCH=1 (FLUX_UDP_BATCH; 1 = native UDP),
BENCH_MODELS, BENCH_MODES, BENCH_REPS.
Always tears pods down (finally); `make bench-down` is the safety net.
"""
from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

from _util import BenchFailure, assert_completed, median_mibps, within_factor
from harness import Fleet, Pod

REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "bench" / "results"
CERT = "/root/flux-cert.pem"
KEY = "/root/flux-key.pem"
SSHKEY = "/root/.ssh/bench_id"
HTTP_CONNS = int(os.environ.get("BENCH_HTTP_CONNS", "32"))
FLUX_CONNS = int(os.environ.get("BENCH_CONNS", "4"))
UDP_BATCH = os.environ.get("BENCH_UDP_BATCH", "1")
FLUX_ENV = f"QUIC_GO_DISABLE_RECEIVE_BUFFER_WARNING=true FLUX_UDP_BATCH={UDP_BATCH}"
BASE_UDP = 7000
RELAY_PORT = 8081
# ssh, N flux UDP ports (container side consecutive), http, iperf, signal, relay
PORTS_XORB = ",".join(["22/tcp"] + [f"{BASE_UDP + i}/udp" for i in range(FLUX_CONNS)]
                      + ["9009/tcp", "5201/tcp", "8080/tcp", f"{RELAY_PORT}/tcp"])
if os.environ.get("BENCH_DISABLE_GSO", "1") == "1":  # cross-internet public UDP: GSO off by default
    FLUX_ENV += " QUIC_GO_DISABLE_GSO=true"


def sh(fleet: Fleet, pod: Pod, cmd: str, **kw):
    return fleet.ssh(pod, cmd, **kw)


def build(goos: str | None, pkg: str, name: str) -> Path:
    out = RESULTS / name
    RESULTS.mkdir(parents=True, exist_ok=True)
    env = {**os.environ}
    if goos:
        env |= {"GOOS": goos, "GOARCH": "amd64", "CGO_ENABLED": "0"}
    subprocess.run(["go", "build", "-o", str(out), pkg], cwd=REPO, env=env, check=True)
    return out


def setup_pod(fleet: Fleet, pod: Pod, flux_bin: Path, http_bin: Path,
              cert: Path, key: Path, is_client: bool) -> None:
    print(f"setup {pod.name} ({pod.dc}) ...", flush=True)
    sh(fleet, pod,
       "export DEBIAN_FRONTEND=noninteractive; "
       "apt-get update -qq && apt-get install -y -qq iperf3 >/dev/null 2>&1 || true",
       timeout=600, check=False)
    sh(fleet, pod, "mkdir -p /root/model /root/dst /root/.ssh")
    fleet.scp_to(pod, str(flux_bin), "/usr/local/bin/flux")
    fleet.scp_to(pod, str(http_bin), "/usr/local/bin/httpntcp")
    sh(fleet, pod, "chmod +x /usr/local/bin/flux /usr/local/bin/httpntcp")
    fleet.scp_to(pod, str(cert), CERT)
    fleet.scp_to(pod, str(key), KEY)
    if is_client:  # the puller reaches the server over ssh for scp baseline
        fleet.scp_to(pod, str(fleet.key_path), SSHKEY)
        sh(fleet, pod, f"chmod 600 {SSHKEY}")


def gen_model(fleet: Fleet, server: Pod, label: str, nranges: int, mib: int) -> dict[str, str]:
    """Create nranges distinct range files on the server; return name->sha256."""
    d = f"/root/model/{label}"
    sh(fleet, server, f"rm -rf {d} && mkdir -p {d}")
    # One dd of random data, then split into fixed-size range files — fast and
    # keeps every range distinct (no accidental dedup/caching wins).
    total = nranges * mib
    sh(fleet, server,
       f"dd if=/dev/urandom bs=1M count={total} status=none | "
       f"split -b {mib}M -d -a 3 - {d}/r", timeout=1800)
    out = sh(fleet, server, f"cd {d} && sha256sum r* | sort", timeout=300).stdout.strip()
    shas: dict[str, str] = {}
    for line in out.splitlines():
        h, name = line.split()
        shas[name] = h
    return shas


def verify(fleet: Fleet, client: Pod, dstdir: str, shas: dict[str, str]) -> tuple[int, int]:
    """Return (ok_count, bad_count) comparing receiver files to the sha map."""
    out = sh(fleet, client, f"cd {dstdir} 2>/dev/null && sha256sum r* 2>/dev/null | sort",
             check=False).stdout.strip()
    got = {}
    for line in out.splitlines():
        if not line.strip():
            continue
        h, name = line.split()
        got[name] = h
    ok = sum(1 for n, h in shas.items() if got.get(n) == h)
    return ok, len(shas) - ok


# -- modes: each returns (seconds, ranges_ok, ranges_failed, retries, dstdir) --

def run_http_ntcp(fleet: Fleet, server: Pod, client: Pod, label: str,
                  names: list[str]) -> tuple[float, str]:
    srcdir = f"/root/model/{label}"
    dstdir = f"/root/dst/http-{label}"
    sh(fleet, client, f"rm -rf {dstdir} && mkdir -p {dstdir}")
    srv = fleet.ssh_bg(server, f"httpntcp serve {srcdir} --listen :9009")
    try:
        time.sleep(2)
        base = f"{server.public_ip}:{server.croc_port}"
        conns = min(HTTP_CONNS, len(names))
        t0 = time.monotonic()
        res = sh(fleet, client,
                 f"httpntcp fetch --from {base} --out {dstdir} --conns {conns} "
                 f"--retries 3 {' '.join(names)}", timeout=3600, check=False)
        dt = time.monotonic() - t0
        if res.returncode != 0:
            raise RuntimeError(f"httpntcp rc={res.returncode}: {res.stdout.strip()[:160]}")
        return dt, dstdir
    finally:
        _kill(srv)


def run_flux_batch(fleet: Fleet, server: Pod, client: Pod, label: str,
                   names: list[str]) -> tuple[float, str]:
    srcdir = f"/root/model/{label}"
    dstdir = f"/root/dst/fluxb-{label}"
    sh(fleet, client, f"rm -rf {dstdir} && mkdir -p {dstdir}")
    recv = fleet.ssh_bg(client, f"{FLUX_ENV} flux recv {dstdir} --direct --listen :7000 "
                                f"--cert {CERT} --key {KEY} >/root/flux_recv.log 2>&1")
    try:
        time.sleep(3)
        peer = f"{client.public_ip}:{client.udp_port}"
        t0 = time.monotonic()
        res = sh(fleet, server, f"{FLUX_ENV} flux send {srcdir}/r* --direct --peer {peer} "
                                f"--cert {CERT} --key {KEY} >/root/flux_send.log 2>&1",
                 timeout=3600, check=False)
        dt = time.monotonic() - t0
        if res.returncode != 0:
            slog = sh(fleet, server, "tr '\\r' '\\n' < /root/flux_send.log | tail -6", check=False).stdout
            rlog = sh(fleet, client, "tr '\\r' '\\n' < /root/flux_recv.log | tail -6", check=False).stdout
            raise RuntimeError(f"flux batch rc={res.returncode}\n  SEND: {slog.strip()[-280:]}\n  RECV: {rlog.strip()[-280:]}")
        # Common root of the globbed files is /root/model/<label>, so rels are
        # bare basenames — recv writes them directly into dstdir.
        return dt, dstdir
    finally:
        _kill(recv)


def run_flux_nconn(fleet: Fleet, server: Pod, client: Pod, label: str,
                   names: list[str]) -> tuple[float, str]:
    """One send/recv pair over FLUX_CONNS direct UDP 4-tuples."""
    srcdir = f"/root/model/{label}"
    dstdir = f"/root/dst/fluxn-{label}"
    # Public ports are mapped arbitrarily: pass an explicit list in
    # container-port order (index-aligned with the listener's 7000, 7001, ...).
    missing = [BASE_UDP + i for i in range(FLUX_CONNS) if BASE_UDP + i not in client.pub]
    if missing:
        raise RuntimeError(f"container UDP ports not mapped on client pod: {missing}")
    peers = ",".join(f"{client.public_ip}:{client.pub[BASE_UDP + i][1]}"
                     for i in range(FLUX_CONNS))
    sh(fleet, client, f"rm -rf {dstdir} && mkdir -p {dstdir}")
    recv = fleet.ssh_bg(client, f"{FLUX_ENV} flux recv {dstdir} --direct --listen :{BASE_UDP} "
                                f"--conns {FLUX_CONNS} --cert {CERT} --key {KEY} "
                                f">/root/flux_recv.log 2>&1")
    try:
        time.sleep(3)
        t0 = time.monotonic()
        res = sh(fleet, server, f"{FLUX_ENV} flux send {srcdir}/r* --direct --peer {peers} "
                                f"--conns {FLUX_CONNS} --cert {CERT} --key {KEY} "
                                f">/root/flux_send.log 2>&1", timeout=3600, check=False)
        dt = time.monotonic() - t0
        if res.returncode != 0:
            slog = sh(fleet, server, "tr '\\r' '\\n' < /root/flux_send.log | tail -6", check=False).stdout
            rlog = sh(fleet, client, "tr '\\r' '\\n' < /root/flux_recv.log | tail -6", check=False).stdout
            raise RuntimeError(f"flux nconn rc={res.returncode}\n  SEND: {slog.strip()[-280:]}\n  RECV: {rlog.strip()[-280:]}")
        return dt, dstdir
    finally:
        _kill(recv)


def run_flux_relay(fleet: Fleet, server: Pod, client: Pod, label: str,
                   names: list[str]) -> tuple[float, str]:
    """Relay fallback: `flux signal` + `flux relay` on the SERVER pod (A); the
    sender (A) dials loopback, the receiver (client) dials A's mapped TCP ports."""
    srcdir = f"/root/model/{label}"
    dstdir = f"/root/dst/fluxrl-{label}"
    sig_port = server.pub.get(8080, ("", 0))[1]
    relay_port = server.pub.get(RELAY_PORT, ("", 0))[1]
    if not sig_port or not relay_port:
        raise RuntimeError("signaling/relay ports not mapped on server pod")
    sh(fleet, client, f"rm -rf {dstdir} && mkdir -p {dstdir}")
    code = "xorbrelay"
    signal = fleet.ssh_bg(server, f"{FLUX_ENV} RUNPOD_API_KEY=x flux signal --addr :8080 --dev "
                                  f">/root/flux_signal.log 2>&1")
    relay = fleet.ssh_bg(server, f"{FLUX_ENV} RUNPOD_API_KEY=x flux relay --listen :{RELAY_PORT} "
                                 f"--dev >/root/flux_relay.log 2>&1")
    recv = send = None
    try:
        time.sleep(3)
        recv = fleet.ssh_bg(client, f"{FLUX_ENV} RUNPOD_API_KEY=x flux recv {dstdir} --code {code} "
                                    f"--signal ws://{server.public_ip}:{sig_port}/ws "
                                    f"--relay-url ws://{server.public_ip}:{relay_port} "
                                    f"--conns {FLUX_CONNS} >/root/flux_recv.log 2>&1")
        time.sleep(2)
        t0 = time.monotonic()
        res = sh(fleet, server, f"{FLUX_ENV} RUNPOD_API_KEY=x flux send {srcdir}/r* --code {code} "
                                f"--signal ws://127.0.0.1:8080/ws "
                                f"--relay-url ws://127.0.0.1:{RELAY_PORT} --conns {FLUX_CONNS} "
                                f">/root/flux_send.log 2>&1", timeout=3600, check=False)
        dt = time.monotonic() - t0
        if res.returncode != 0:
            slog = sh(fleet, server, "tail -2 /root/flux_send.log", check=False).stdout
            raise RuntimeError(f"flux relay rc={res.returncode}: {slog!r}")
        return dt, dstdir
    finally:
        _kill(send)
        _kill(recv)
        _kill(relay)
        _kill(signal)


def run_flux_range(fleet: Fleet, server: Pod, client: Pod, label: str,
                   names: list[str]) -> tuple[float, str, int, int, int]:
    """Fresh Flux connection per range, retry <=3. Returns
    (seconds, dstdir, ok, failed, retries)."""
    srcdir = f"/root/model/{label}"
    dstdir = f"/root/dst/fluxr-{label}"
    sh(fleet, client, f"rm -rf {dstdir} && mkdir -p {dstdir}")
    peer = f"{client.public_ip}:{client.udp_port}"
    ok = failed = retries = 0
    t0 = time.monotonic()
    for name in names:
        moved = False
        for attempt in range(3):
            if attempt:
                retries += 1
            recv = fleet.ssh_bg(client, f"{FLUX_ENV} flux recv {dstdir} --direct --listen :7000 "
                                        f"--cert {CERT} --key {KEY} >/root/flux_recv.log 2>&1")
            try:
                time.sleep(1.5)
                res = sh(fleet, server,
                         f"{FLUX_ENV} flux send {srcdir}/{name} --direct --peer {peer} "
                         f"--cert {CERT} --key {KEY} >/root/flux_send.log 2>&1",
                         timeout=600, check=False)
            finally:
                _kill(recv)
            if res.returncode == 0:
                moved = True
                break
        if moved:
            ok += 1
        else:
            failed += 1
    dt = time.monotonic() - t0
    # recv writes into dstdir/<basename> since each send is a single file.
    return dt, dstdir, ok, failed, retries


def run_scp(fleet: Fleet, server: Pod, client: Pod, label: str,
            names: list[str]) -> tuple[float, str]:
    srcdir = f"/root/model/{label}"
    dstdir = f"/root/dst/scp-{label}"
    sh(fleet, client, f"rm -rf {dstdir} && mkdir -p {dstdir}")
    # client pulls the directory from the server over scp.
    opts = (f"-i {SSHKEY} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "
            f"-o LogLevel=ERROR -P {server.ssh_port}")
    t0 = time.monotonic()
    sh(fleet, client, f"scp {opts} 'root@{server.public_ip}:{srcdir}/r*' {dstdir}/", timeout=3600)
    return time.monotonic() - t0, dstdir


def run_iperf(fleet: Fleet, s: Pod, r: Pod) -> float:
    srv = fleet.ssh_bg(r, "iperf3 -s -p 5201 -1")
    try:
        time.sleep(1.5)
        out = sh(fleet, s, f"iperf3 -c {r.public_ip} -p {r.iperf_port} -t 10 -J", timeout=120).stdout
        return json.loads(out)["end"]["sum_received"]["bits_per_second"] / 8 / (1024 * 1024)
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


def main() -> int:
    smoke = "--smoke" in sys.argv
    if smoke:
        models = [("small", 4, 32)]  # 4 x 32 MiB
        modes = ["http-ntcp", "flux-batch", "flux-nconn"]
        reps = {"small": 1}
    else:
        models = [("small", 8, 52), ("big", 57, 52)]  # ~416 MiB ; 2.78 GiB
        modes = ["http-ntcp", "flux-batch", "flux-nconn", "flux-range", "scp"]
        reps = {"small": 3, "big": 1}
    want_cross = os.environ.get("BENCH_CROSS", "0" if smoke else "1") == "1"

    # Targeted overrides for cheap confirming runs.
    if os.environ.get("BENCH_MODELS"):
        keep = set(os.environ["BENCH_MODELS"].split(","))
        models = [m for m in models if m[0] in keep]
    if os.environ.get("BENCH_MODES"):
        modes = os.environ["BENCH_MODES"].split(",")
    if os.environ.get("BENCH_REPS"):
        reps = {k: int(os.environ["BENCH_REPS"]) for k in reps}

    flux_linux = build("linux", "./cmd/flux", "flux-linux-amd64")
    http_linux = build("linux", "./cmd/httpntcp", "httpntcp-linux-amd64")
    native = build(None, "./cmd/flux", "flux-native")
    cert, key = RESULTS / "bench-cert.pem", RESULTS / "bench-key.pem"
    subprocess.run([str(native), "keygen", str(cert), str(key)], check=True, stderr=subprocess.DEVNULL)

    fleet = Fleet()
    results: list[dict] = []
    meta: dict = {}
    try:
        print("provisioning pods ...", flush=True)
        # "server" holds the model and serves; "client" pulls it (the peer fetch).
        server, client = fleet.create_pair("flux-bench", want_cross_dc=want_cross,
                                           ports=PORTS_XORB)
        for p in (server, client):
            fleet.wait_ready(p)
            print(f"  {p.name} ready: {p.public_ip} ssh:{p.ssh_port} udp:{p.udp_port} "
                  f"http:{p.croc_port} ({p.dc})", flush=True)
        meta = {"server_dc": server.dc, "client_dc": client.dc,
                "cross_dc": server.dc != client.dc,
                "instance": os.environ.get("BENCH_INSTANCE", "cpu3c-2-4"),
                "http_conns": HTTP_CONNS, "flux_conns": FLUX_CONNS,
                "udp_batch": UDP_BATCH, "disable_gso": FLUX_ENV.count("GSO") > 0,
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        setup_pod(fleet, server, flux_linux, http_linux, cert, key, is_client=False)
        setup_pod(fleet, client, flux_linux, http_linux, cert, key, is_client=True)

        try:
            png = sh(fleet, client, f"ping -c 5 -q {server.public_ip}", check=False).stdout
            for line in png.splitlines():
                if "rtt" in line or "round-trip" in line:
                    meta["rtt"] = line.strip()
        except Exception:
            pass
        try:
            meta["iperf_mibps"] = run_iperf(fleet, client, server)
            print(f"iperf3 ceiling: {meta['iperf_mibps']:.1f} MiB/s", flush=True)
        except Exception as e:
            print(f"iperf3 failed: {str(e)[:120]}", flush=True)

        for label, nranges, mib in models:
            names = [f"r{i:03d}" for i in range(nranges)]
            shas = gen_model(fleet, server, label, nranges, mib)
            total_bytes = nranges * mib * 1024 * 1024
            print(f"\n== model {label}: {nranges} ranges x {mib} MiB "
                  f"= {total_bytes/1024/1024/1024:.2f} GiB ==", flush=True)
            for mode in modes:
                for rep in range(reps[label]):
                    rec = {"mode": mode, "model": label, "rep": rep,
                           "nranges": nranges, "range_mib": mib, "total_bytes": total_bytes}
                    try:
                        ok = failed = retries = 0
                        if mode == "http-ntcp":
                            dt, dstdir = run_http_ntcp(fleet, server, client, label, names)
                        elif mode == "flux-batch":
                            dt, dstdir = run_flux_batch(fleet, server, client, label, names)
                        elif mode == "flux-nconn":
                            dt, dstdir = run_flux_nconn(fleet, server, client, label, names)
                        elif mode == "flux-relay":
                            dt, dstdir = run_flux_relay(fleet, server, client, label, names)
                        elif mode == "flux-range":
                            dt, dstdir, ok, failed, retries = run_flux_range(
                                fleet, server, client, label, names)
                        elif mode == "scp":
                            dt, dstdir = run_scp(fleet, server, client, label, names)
                        else:
                            continue
                        vok, vbad = verify(fleet, client, dstdir, shas)
                        if mode != "flux-range":
                            ok, failed = vok, vbad
                        rec |= {"seconds": dt, "mibps": (total_bytes/1024/1024)/dt if dt > 0 else 0,
                                "ranges_ok": vok, "ranges_bad": vbad, "retries": retries,
                                "ok": vok == nranges, "sha_match": vbad == 0}
                        print(f"  {mode:11} {label} rep{rep}: {dt:8.2f}s  "
                              f"{rec['mibps']:7.1f} MiB/s  ranges={vok}/{nranges} "
                              f"retries={retries} ok={rec['ok']}", flush=True)
                    except Exception as e:
                        rec |= {"error": str(e)[:600], "ok": False}
                        print(f"  {mode:11} {label} rep{rep}: ERROR\n{str(e)[:600]}", flush=True)
                    results.append(rec)
    finally:
        fleet.terminate_all()

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = {"meta": meta, "results": results}
    (RESULTS / "xorb.json").write_text(json.dumps(out, indent=2))
    print(f"\nwrote {RESULTS / 'xorb.json'}", flush=True)
    summarize(out)
    return 0


def summarize(out: dict) -> None:
    rows: dict[tuple[str, str], list[float]] = {}
    for r in out["results"]:
        if r.get("ok") and "mibps" in r:
            rows.setdefault((r["model"], r["mode"]), []).append(r["mibps"])
    print("\n== effective model throughput (MiB/s, verified complete) ==")
    for (model, mode), vals in sorted(rows.items()):
        print(f"  {model:6} {mode:11} {statistics.median(vals):8.1f}  (n={len(vals)})")
    gate(out)


def gate(out: dict) -> None:
    """Report (never raises) the acceptance assertions vs the baselines."""
    for model in sorted({r["model"] for r in out["results"]}):
        by_mode = {m: [r for r in out["results"] if r["model"] == model and r["mode"] == m]
                   for m in {r["mode"] for r in out["results"]}}
        n = median_mibps(by_mode.get("flux-nconn", []))
        for mode, rs in sorted(by_mode.items()):
            if rs:
                done = sum(1 for r in rs if r.get("ok"))
                print(f"  [{model}] {mode:11} completed {done}/{len(rs)}")
        if "flux-nconn" in by_mode:
            try:
                for r in by_mode["flux-nconn"]:
                    assert_completed(r)
                print(f"  [{model}] GATE flux-nconn completes: PASS")
            except BenchFailure as e:
                print(f"  [{model}] GATE flux-nconn completes: FAIL ({e})")
            base = median_mibps(by_mode.get("http-ntcp", []))
            if n and base:
                print(f"  [{model}] GATE flux-nconn within 2x of http-ntcp: "
                      f"{'PASS' if within_factor(n, base, 2.0) else 'FAIL'} "
                      f"({n:.1f} vs {base:.1f} MiB/s)")


if __name__ == "__main__":
    sys.exit(main())
