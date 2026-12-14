"""Data-quality gate between silver and gold.

Checks come in two severities:
  * critical - failing blocks the gold build (and fails the Airflow task)
  * warning  - logged and stored in `dq_results`, but the pipeline continues

Every run's results are persisted, so quality can be trended over time with plain SQL.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date

from . import load
from .config import City

log = logging.getLogger(__name__)

CRITICAL = "critical"
WARNING = "warning"

# Physically plausible bounds (ug/m3, except us_aqi which is unitless 0-500).
RANGES: dict[str, tuple[float, float]] = {
    "pm2_5": (0, 1000),
    "pm10": (0, 2000),
    "no2": (0, 1000),
    "o3": (0, 1000),
    "us_aqi": (0, 500),
}
MAX_PM25_NULL_RATE = 0.20
REQUIRED_COLUMNS = set(load.SILVER_COLUMNS) | {"loaded_at"}


class DataQualityError(RuntimeError):
    """One or more critical data-quality checks failed."""


@dataclass
class CheckResult:
    check: str
    severity: str
    passed: bool
    observed: str
    expected: str

    def to_dict(self) -> dict:
        return asdict(self)


def run_checks(
    conn: sqlite3.Connection,
    day: date,
    cities: Sequence[City],
    *,
    expected_hours: int = 24,
) -> list[CheckResult]:
    d = day.isoformat()
    results: list[CheckResult] = []

    columns = {row[1] for row in conn.execute("PRAGMA table_info(silver_air_quality)")}
    missing = sorted(REQUIRED_COLUMNS - columns)
    results.append(
        CheckResult("schema_has_required_columns", CRITICAL, not missing, f"missing={missing}", "missing=[]")
    )
    if missing:
        return results

    counts = {
        r[0]: r[1]
        for r in conn.execute(
            "SELECT city, COUNT(*) FROM silver_air_quality WHERE substr(ts, 1, 10) = ? GROUP BY city",
            (d,),
        )
    }
    for city in cities:
        n = counts.get(city.name, 0)
        results.append(CheckResult(f"has_data[{city.slug}]", CRITICAL, n > 0, f"rows={n}", "rows>0"))
        results.append(
            CheckResult(
                f"complete_day[{city.slug}]", WARNING, n >= expected_hours,
                f"rows={n}", f"rows>={expected_hours}",
            )
        )

    for column, (low, high) in RANGES.items():
        (bad,) = conn.execute(
            f"SELECT COUNT(*) FROM silver_air_quality "  # noqa: S608 - column names come from RANGES
            f"WHERE substr(ts, 1, 10) = ? AND {column} IS NOT NULL "
            f"AND ({column} < ? OR {column} > ?)",
            (d, low, high),
        ).fetchone()
        results.append(
            CheckResult(
                f"range[{column}]", CRITICAL, bad == 0,
                f"out_of_range_rows={bad}", f"all in [{low}, {high}]",
            )
        )

    (null_rate,) = conn.execute(
        "SELECT AVG(pm2_5 IS NULL) FROM silver_air_quality WHERE substr(ts, 1, 10) = ?", (d,)
    ).fetchone()
    null_rate = 0.0 if null_rate is None else float(null_rate)
    results.append(
        CheckResult(
            "null_rate[pm2_5]", WARNING, null_rate <= MAX_PM25_NULL_RATE,
            f"{null_rate:.1%}", f"<= {MAX_PM25_NULL_RATE:.0%}",
        )
    )
    return results


def persist(conn: sqlite3.Connection, day: date, results: Sequence[CheckResult]) -> None:
    stamp = load.utcnow_iso()
    conn.executemany(
        "INSERT INTO dq_results (run_date, check_name, severity, passed, observed, expected, checked_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            (day.isoformat(), r.check, r.severity, int(r.passed), r.observed, r.expected, stamp)
            for r in results
        ],
    )


def enforce(results: Sequence[CheckResult]) -> None:
    """Log warnings; raise DataQualityError if any critical check failed."""
    for r in results:
        if not r.passed and r.severity == WARNING:
            log.warning("DQ warning %s: observed %s, expected %s", r.check, r.observed, r.expected)
    failed = [r for r in results if not r.passed and r.severity == CRITICAL]
    if failed:
        detail = "; ".join(f"{r.check} (observed {r.observed}, expected {r.expected})" for r in failed)
        raise DataQualityError(f"{len(failed)} critical data-quality check(s) failed: {detail}")


def check_and_enforce(
    conn: sqlite3.Connection, day: date, cities: Sequence[City]
) -> list[CheckResult]:
    """Run, persist (and commit, so failures are recorded) and then enforce the checks."""
    results = run_checks(conn, day, cities)
    persist(conn, day, results)
    conn.commit()
    enforce(results)
    return results
