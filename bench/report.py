"""Render bench/results/latest.json into docs/benchmarks/report.md.

    uv run python bench/report.py
"""
from __future__ import annotations

import json
import statistics
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LATEST = REPO / "bench" / "results" / "latest.json"
REPORT = REPO / "docs" / "benchmarks" / "report.md"

TOOL_ORDER = ["flux", "scp", "rsync", "rclone", "croc"]


def medians(results: list[dict]) -> dict[str, dict[str, float]]:
    acc: dict[tuple[str, str], list[float]] = {}
    for r in results:
        if "mibps" in r and r.get("ok"):
            acc.setdefault((r["size"], r["tool"]), []).append(r["mibps"])
    out: dict[str, dict[str, float]] = {}
    for (size, tool), vals in acc.items():
        out.setdefault(size, {})[tool] = statistics.median(vals)
    return out


def main() -> int:
    data = json.loads(LATEST.read_text())
    meta, results = data["meta"], data["results"]
    med = medians(results)
    sizes = list(dict.fromkeys(r["size"] for r in results))

    lines: list[str] = []
    lines.append("# Flux transfer benchmark — results\n")
    lines.append("> Generated from `bench/results/latest.json`. Methodology and "
                 "reproduction steps are in [`README.md`](README.md).\n")
    lines.append("## Run\n")
    lines.append(f"- **When:** {meta.get('timestamp', '?')}")
    lines.append(f"- **Pods:** `{meta.get('instance', '?')}` — "
                 f"sender `{meta.get('send_dc', '?')}` → receiver `{meta.get('recv_dc', '?')}` "
                 f"({'cross-DC WAN' if meta.get('cross_dc') else 'same datacenter'})")
    if meta.get("rtt"):
        lines.append(f"- **Latency:** {meta['rtt']}")
    if meta.get("iperf_mibps"):
        lines.append(f"- **Network ceiling (iperf3):** {meta['iperf_mibps']:.0f} MiB/s "
                     f"(~{meta['iperf_mibps'] * 8 / 1024:.1f} Gbit/s)")
    lines.append("")

    lines.append("## Median throughput (MiB/s, higher is better)\n")
    header = "| tool | " + " | ".join(sizes) + " | vs scp |"
    sep = "|------|" + "|".join(["------"] * len(sizes)) + "|--------|"
    lines.append(header)
    lines.append(sep)
    for tool in TOOL_ORDER:
        cells = []
        speedup = ""
        for size in sizes:
            v = med.get(size, {}).get(tool)
            cells.append(f"{v:.1f}" if v is not None else "—")
        # speedup vs scp on the first size that has both
        for size in sizes:
            f_v = med.get(size, {}).get("flux")
            s_v = med.get(size, {}).get("scp")
            if tool == "flux" and f_v and s_v:
                speedup = f"{f_v / s_v:.2f}×"
                break
        row = f"| {tool} | " + " | ".join(cells) + f" | {speedup or '—'} |"
        lines.append(row)
    lines.append("")

    # Reliability: completed vs attempted per tool.
    lines.append("## Reliability\n")
    lines.append("| tool | attempts | completed | failed |")
    lines.append("|------|----------|-----------|--------|")
    for tool in TOOL_ORDER:
        attempts = [r for r in results if r["tool"] == tool]
        if not attempts:
            continue
        done = [r for r in attempts if r.get("ok")]
        failed = [r for r in attempts if not r.get("ok")]
        lines.append(f"| {tool} | {len(attempts)} | {len(done)} | {len(failed)} |")
    lines.append("")

    # Integrity + failures.
    bad = [r for r in results if "error" in r]
    oks = [r for r in results if r.get("ok")]
    lines.append("## Integrity\n")
    lines.append(f"- {len(oks)} transfers completed and verified byte-identical "
                 f"(sha256 match).")
    if bad:
        lines.append(f"- {len(bad)} runs errored (excluded from medians):")
        for r in bad:
            lines.append(f"  - `{r['tool']}` {r['size']}: {r.get('error', '')}")
    lines.append("")

    lines.append("## Raw results\n")
    lines.append("| tool | size | rep | seconds | MiB/s | ok |")
    lines.append("|------|------|-----|---------|-------|----|")
    for r in results:
        if "mibps" in r:
            lines.append(f"| {r['tool']} | {r['size']} | {r['rep']} | "
                         f"{r['seconds']:.2f} | {r['mibps']:.1f} | {r['ok']} |")
        else:
            lines.append(f"| {r['tool']} | {r['size']} | {r['rep']} | — | — | ERROR |")
    lines.append("")

    REPORT.write_text("\n".join(lines))
    print(f"wrote {REPORT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
