"""Check results and the pure decision rules behind them (no I/O, easy to unit test)."""

from __future__ import annotations

import statistics
from collections.abc import Sequence
from dataclasses import dataclass

PASS, FAIL, SKIPPED = "pass", "fail", "skipped"
ERROR, WARN = "error", "warn"  # error blocks the load; warn only alerts


@dataclass(frozen=True)
class CheckResult:
    """Outcome of one check for one day."""

    check_name: str
    table_name: str
    severity: str
    status: str
    observed: float | None
    threshold: float | None
    message: str

    @property
    def blocking(self) -> bool:
        return self.status == FAIL and self.severity == ERROR


def at_least(name: str, table: str, observed: float, minimum: float, severity=ERROR):
    """Pass when ``observed >= minimum`` (row counts, coverage)."""
    ok = observed >= minimum
    return CheckResult(
        name, table, severity, PASS if ok else FAIL, observed, minimum,
        f"{observed:g} (min {minimum:g})",
    )  # fmt: skip


def at_most(name: str, table: str, observed: float, maximum: float, severity=ERROR):
    """Pass when ``observed <= maximum`` (nulls, duplicates, orphans, lag)."""
    ok = observed <= maximum
    return CheckResult(
        name, table, severity, PASS if ok else FAIL, observed, maximum,
        f"{observed:g} (max {maximum:g})",
    )  # fmt: skip


def within_sigma(
    name: str,
    table: str,
    today: float,
    history: Sequence[float],
    sigma: float,
    min_history: int,
    severity: str = ERROR,
) -> CheckResult:
    """Pass when ``today`` is within mean +/- ``sigma`` standard deviations of ``history``.

    With fewer than ``min_history`` points the baseline is not trustworthy, so the check is
    skipped (recorded, never blocking) instead of guessing.
    """
    if len(history) < min_history:
        return CheckResult(
            name, table, severity, SKIPPED, today, None,
            f"only {len(history)} days of history (need {min_history})",
        )  # fmt: skip
    mean = statistics.fmean(history)
    sd = statistics.pstdev(history)
    low, high = mean - sigma * sd, mean + sigma * sd
    ok = low <= today <= high
    z = (today - mean) / sd if sd else 0.0
    return CheckResult(
        name, table, severity, PASS if ok else FAIL, today, high,
        f"{today:.6f} vs mean {mean:.6f} +/- {sigma:g}sd [{low:.6f}, {high:.6f}], z={z:.1f}",
    )  # fmt: skip
