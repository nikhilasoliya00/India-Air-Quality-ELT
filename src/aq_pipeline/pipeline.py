"""Run the whole pipeline for one day (the same steps the Airflow DAG runs as separate tasks)."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path

from . import extract, load, quality
from .config import City

log = logging.getLogger(__name__)


def run_day(
    day: date,
    cities: Sequence[City],
    *,
    fetch: extract.FetchFn = extract.fetch_city_day,
    bronze_root: Path | None = None,
    db_path: Path | None = None,
) -> dict:
    """extract -> load silver -> quality gate -> build gold. Idempotent for a given day."""
    paths = [
        extract.extract_city_day(city, day, fetch=fetch, bronze_root=bronze_root) for city in cities
    ]
    with load.warehouse(db_path) as conn:
        silver_rows = load.load_files(conn, paths)
        load.record_run(conn, day, "silver", silver_rows, "ok")
        conn.commit()

        try:
            results = quality.check_and_enforce(conn, day, cities)
        except quality.DataQualityError:
            load.record_run(conn, day, "quality", None, "failed")
            conn.commit()
            raise
        load.record_run(conn, day, "quality", len(results), "ok")

        gold_rows = load.build_gold(conn, day)
        load.record_run(conn, day, "gold", gold_rows, "ok")

    log.info("%s: silver=%d rows, gold=%d rows", day, silver_rows, gold_rows)
    return {
        "date": day.isoformat(),
        "silver_rows": silver_rows,
        "checks": len(results),
        "gold_rows": gold_rows,
    }


def backfill(start: date, end: date, cities: Sequence[City], **kwargs) -> list[dict]:
    """Run every day in [start, end]. Re-running a range is safe (idempotent)."""
    if end < start:
        raise ValueError("end date is before start date")
    summaries = []
    day = start
    while day <= end:
        summaries.append(run_day(day, cities, **kwargs))
        day += timedelta(days=1)
    return summaries
