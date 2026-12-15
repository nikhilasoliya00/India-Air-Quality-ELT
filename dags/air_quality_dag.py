"""
### India air-quality ELT

Daily pipeline: Open-Meteo Air Quality API -> bronze JSON -> silver (SQLite) -> quality gate -> gold.

* one **mapped** extract task per city (add a city in `config/cities.json`, no DAG change needed)
* every task is idempotent for its logical date, so retries, re-runs and backfills are safe
* the quality gate fails the run *before* gold is built, so bad data never reaches consumers
* a final task checks silver and gold against their YAML data contracts (schema, freshness, rules)

Business logic lives in `src/aq_pipeline`; this file only wires it into tasks.
"""

from __future__ import annotations

import os
from datetime import UTC, date, datetime, time, timedelta, timezone

try:  # Airflow 3.x
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

from aq_pipeline import config, contracts, extract, load, quality

START_DATE = datetime.fromisoformat(os.environ.get("AQ_DAG_START_DATE", "2026-12-01")).replace(
    tzinfo=UTC
)

default_args = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
}


@dag(
    dag_id="india_air_quality_elt",
    description="Daily air-quality ELT for major Indian cities (bronze -> silver -> gold)",
    schedule="@daily",
    start_date=START_DATE,
    catchup=True,
    max_active_runs=1,  # SQLite allows a single writer; keep runs sequential
    default_args=default_args,
    tags=["elt", "air-quality", "portfolio"],
    doc_md=__doc__,
)
def india_air_quality_elt():
    @task
    def list_cities() -> list[dict]:
        return [city.to_dict() for city in config.load_cities()]

    @task
    def extract_city(city: dict, ds: str | None = None) -> str:
        """Land one city-day of raw API data in bronze."""
        path = extract.extract_city_day(config.City(**city), date.fromisoformat(ds))
        return str(path)

    @task
    def load_silver(bronze_paths: list[str]) -> int:
        """Parse bronze files and upsert them into the silver table."""
        with load.warehouse() as conn:
            return load.load_files(conn, bronze_paths)

    @task
    def quality_gate(silver_rows: int, ds: str | None = None) -> list[dict]:
        """Run data-quality checks; raises (failing the task) on any critical failure."""
        cities = config.load_cities()
        with load.warehouse() as conn:
            results = quality.check_and_enforce(conn, date.fromisoformat(ds), cities)
        return [r.to_dict() for r in results]

    @task
    def build_gold(_checks: list[dict], ds: str | None = None) -> int:
        """Rebuild the gold daily summary for this logical date."""
        with load.warehouse() as conn:
            return load.build_gold(conn, date.fromisoformat(ds))

    @task
    def contract_check(_gold_rows: int, ds: str | None = None) -> list[dict]:
        """Verify silver and gold against contracts/*.yml; fails the run on a critical violation.

        Freshness is judged as of 06:00 IST the morning after the logical date, so backfilling an
        old date is not reported as stale.
        """
        ist = timezone(timedelta(hours=5, minutes=30))
        now = datetime.combine(date.fromisoformat(ds) + timedelta(days=1), time(6, 0), ist)
        with load.warehouse() as conn:
            results = contracts.check_all(conn, contracts.load_contracts(), now=now)
            contracts.persist(conn, results)
        contracts.enforce(results)
        return [r.to_dict() for r in results]

    bronze = extract_city.expand(city=list_cities())
    silver = load_silver(bronze)
    checks = quality_gate(silver)
    gold_rows = build_gold(checks)
    contract_check(gold_rows)


india_air_quality_elt()
