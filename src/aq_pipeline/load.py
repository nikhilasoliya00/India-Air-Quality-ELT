"""Load: warehouse schema, idempotent silver upserts and the gold daily summary.

The warehouse is SQLite so the project runs anywhere with zero setup. All warehouse access is
confined to this module, so swapping in DuckDB, Postgres or BigQuery means rewriting this file
(the SQL is deliberately plain: upsert + GROUP BY + one window-function view).
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path

from . import config, transform

SILVER_COLUMNS = [
    "city", "ts", "pm10", "pm2_5", "co", "no2", "so2", "o3",
    "us_aqi", "aqi_category", "source_date",
]

DDL = """
CREATE TABLE IF NOT EXISTS silver_air_quality (
    city          TEXT NOT NULL,
    ts            TEXT NOT NULL,          -- local (Asia/Kolkata) ISO timestamp, hourly
    pm10          REAL,
    pm2_5         REAL,
    co            REAL,
    no2           REAL,
    so2           REAL,
    o3            REAL,
    us_aqi        INTEGER,
    aqi_category  TEXT,
    source_date   TEXT NOT NULL,          -- the partition this row was ingested for
    loaded_at     TEXT NOT NULL,
    PRIMARY KEY (city, ts)
);

CREATE TABLE IF NOT EXISTS gold_daily_city_summary (
    city             TEXT NOT NULL,
    obs_date         TEXT NOT NULL,
    hours_observed   INTEGER NOT NULL,
    avg_pm2_5        REAL,
    max_pm2_5        REAL,
    avg_pm10         REAL,
    avg_no2          REAL,
    avg_us_aqi       REAL,
    max_us_aqi       INTEGER,
    hours_unhealthy  INTEGER NOT NULL,    -- hours with US AQI > 150
    built_at         TEXT NOT NULL,
    PRIMARY KEY (city, obs_date)
);

CREATE VIEW IF NOT EXISTS gold_city_rolling_7d AS
SELECT
    city,
    obs_date,
    avg_pm2_5,
    ROUND(AVG(avg_pm2_5) OVER (
        PARTITION BY city
        ORDER BY julianday(obs_date)
        RANGE BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2) AS rolling_7d_avg_pm2_5
FROM gold_daily_city_summary;

CREATE TABLE IF NOT EXISTS dq_results (
    run_date    TEXT NOT NULL,
    check_name  TEXT NOT NULL,
    severity    TEXT NOT NULL,
    passed      INTEGER NOT NULL,
    observed    TEXT,
    expected    TEXT,
    checked_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS contract_results (
    checked_at  TEXT NOT NULL,
    table_name  TEXT NOT NULL,
    check_name  TEXT NOT NULL,
    severity    TEXT NOT NULL,
    passed      INTEGER NOT NULL,
    observed    TEXT,
    expected    TEXT
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_date     TEXT NOT NULL,
    stage        TEXT NOT NULL,
    row_count    INTEGER,
    status       TEXT NOT NULL,
    finished_at  TEXT NOT NULL
);
"""

_UPSERT_SQL = (
    "INSERT INTO silver_air_quality ({cols}, loaded_at) VALUES ({params}, :loaded_at) "
    "ON CONFLICT(city, ts) DO UPDATE SET {updates}, loaded_at = excluded.loaded_at"
).format(
    cols=", ".join(SILVER_COLUMNS),
    params=", ".join(f":{c}" for c in SILVER_COLUMNS),
    updates=", ".join(f"{c} = excluded.{c}" for c in SILVER_COLUMNS if c not in ("city", "ts")),
)

_GOLD_SQL = """
INSERT OR REPLACE INTO gold_daily_city_summary
    (city, obs_date, hours_observed, avg_pm2_5, max_pm2_5, avg_pm10, avg_no2,
     avg_us_aqi, max_us_aqi, hours_unhealthy, built_at)
SELECT
    city,
    substr(ts, 1, 10)                          AS obs_date,
    COUNT(*)                                   AS hours_observed,
    ROUND(AVG(pm2_5), 2),
    MAX(pm2_5),
    ROUND(AVG(pm10), 2),
    ROUND(AVG(no2), 2),
    ROUND(AVG(us_aqi), 1),
    MAX(us_aqi),
    COALESCE(SUM(CASE WHEN us_aqi > 150 THEN 1 ELSE 0 END), 0),
    :built_at
FROM silver_air_quality
WHERE substr(ts, 1, 10) = :day
GROUP BY city
"""


def utcnow_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()


@contextmanager
def warehouse(db_path: str | Path | None = None) -> Iterator[sqlite3.Connection]:
    """Open the warehouse (creating schema if needed); commit on success, roll back on error."""
    path = Path(db_path) if db_path else config.warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.executescript(DDL)
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def upsert_silver(
    conn: sqlite3.Connection, rows: Iterable[dict], *, loaded_at: str | None = None
) -> int:
    """Insert new (city, ts) rows and update existing ones. Safe to re-run any number of times."""
    stamp = loaded_at or utcnow_iso()
    payload = [{**row, "loaded_at": stamp} for row in rows]
    if payload:
        conn.executemany(_UPSERT_SQL, payload)
    return len(payload)


def load_files(conn: sqlite3.Connection, paths: Iterable[str | Path]) -> int:
    """Parse bronze files and upsert them into silver; returns rows written."""
    rows: list[dict] = []
    for path in paths:
        rows.extend(transform.parse_bronze(path))
    return upsert_silver(conn, rows)


def build_gold(conn: sqlite3.Connection, day: date) -> int:
    """(Re)build the gold summary for one day; returns the number of city rows for that day."""
    conn.execute(_GOLD_SQL, {"day": day.isoformat(), "built_at": utcnow_iso()})
    (count,) = conn.execute(
        "SELECT COUNT(*) FROM gold_daily_city_summary WHERE obs_date = ?", (day.isoformat(),)
    ).fetchone()
    return count


def record_run(conn: sqlite3.Connection, day: date, stage: str, rows: int | None, status: str) -> None:
    conn.execute(
        "INSERT INTO pipeline_runs (run_date, stage, row_count, status, finished_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (day.isoformat(), stage, rows, status, utcnow_iso()),
    )
