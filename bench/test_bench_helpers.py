"""Pod-free tests for the benchmark gate logic.

    uv run --with pytest python -m pytest bench/ -q
"""
import pytest

from _util import BenchFailure, assert_completed, median_mibps, within_factor


def test_within_factor_true_when_close():
    assert within_factor(60.0, 100.0, 2.0)


def test_within_factor_boundary_inclusive():
    assert within_factor(50.0, 100.0, 2.0)


def test_within_factor_false_when_far():
    assert not within_factor(7.0, 100.0, 2.0)  # the old 13-18x gap


def test_within_factor_faster_than_baseline_passes():
    assert within_factor(300.0, 100.0, 2.0)


@pytest.mark.parametrize("flux,base", [(0.0, 100.0), (10.0, 0.0), (-1.0, 5.0)])
def test_within_factor_degenerate_inputs_fail(flux, base):
    assert not within_factor(flux, base, 2.0)


def test_within_factor_rejects_bad_factor():
    with pytest.raises(ValueError):
        within_factor(1.0, 1.0, 0.5)


def test_assert_completed_passes_on_verified_result():
    assert_completed({"mode": "flux-relay", "ok": True, "mibps": 12.0})


def test_assert_completed_raises_on_error():
    with pytest.raises(BenchFailure, match="hang"):
        assert_completed({"mode": "flux-relay", "ok": False, "error": "hang after 150s"})


def test_assert_completed_raises_on_sha_mismatch():
    with pytest.raises(BenchFailure, match="sha"):
        assert_completed({"mode": "flux-nconn", "ok": False, "ranges_ok": 7,
                          "ranges_bad": 1, "sha_match": False})


def test_assert_completed_raises_when_ok_missing():
    with pytest.raises(BenchFailure):
        assert_completed({"mode": "x"})


def test_median_mibps_only_counts_verified():
    rs = [{"ok": True, "mibps": 10.0}, {"ok": True, "mibps": 30.0},
          {"ok": False, "mibps": 999.0}, {"ok": True}]
    assert median_mibps(rs) == 20.0


def test_median_mibps_none_when_nothing_completed():
    assert median_mibps([{"ok": False, "mibps": 5.0}]) is None
