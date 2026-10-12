"""Pure, pod-free helpers shared by the bench runners (unit-tested)."""
from __future__ import annotations

import statistics


class BenchFailure(AssertionError):
    """A benchmark gate assertion failed (did not complete / bad sha)."""


def within_factor(flux_mibps: float, baseline_mibps: float, factor: float) -> bool:
    """True if flux throughput is within `factor`x of the baseline.

    Faster than baseline passes. Non-positive throughput on either side
    (a failed or missing measurement) never passes.
    """
    if factor < 1.0:
        raise ValueError(f"factor must be >= 1, got {factor}")
    if flux_mibps <= 0 or baseline_mibps <= 0:
        return False
    return flux_mibps * factor >= baseline_mibps


def assert_completed(result: dict) -> None:
    """Raise BenchFailure unless the result is a sha-verified completion."""
    mode = result.get("mode") or result.get("tool") or "?"
    if result.get("ok") is True:
        return
    if result.get("error"):
        raise BenchFailure(f"{mode}: did not complete: {result['error']}")
    if result.get("sha_match") is False or result.get("ranges_bad"):
        raise BenchFailure(f"{mode}: sha mismatch ({result.get('ranges_bad', '?')} bad)")
    raise BenchFailure(f"{mode}: not verified complete")


def median_mibps(results: list[dict]) -> float | None:
    """Median MiB/s over sha-verified results; None if none completed."""
    vals = [r["mibps"] for r in results if r.get("ok") and "mibps" in r]
    return statistics.median(vals) if vals else None
