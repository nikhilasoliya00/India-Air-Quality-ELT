"""Extract: pull one city-day from the Open-Meteo Air Quality API into the bronze layer.

Bronze files are raw API responses wrapped with ingestion metadata, partitioned by date:

    data/bronze/date=2026-12-01/city=delhi.json

Writing is atomic and keyed by (date, city), so re-running a day overwrites the same file
(idempotent) and a crash can never leave a half-written file behind.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import requests

from . import config
from .config import City

log = logging.getLogger(__name__)

API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
HOURLY_VARS = [
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "us_aqi",
]
TIMEZONE = "Asia/Kolkata"

FetchFn = Callable[[City, date], dict]


class ExtractError(RuntimeError):
    """The API could not be read (after retries) or returned something unusable."""


class _Retryable(Exception):
    pass


def build_params(city: City, day: date) -> dict:
    return {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "hourly": ",".join(HOURLY_VARS),
        "start_date": day.isoformat(),
        "end_date": day.isoformat(),
        "timezone": TIMEZONE,
    }


def fetch_city_day(
    city: City,
    day: date,
    *,
    session: requests.Session | None = None,
    max_attempts: int = 4,
    backoff_seconds: float = 2.0,
    timeout: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    """GET one day of hourly data for one city, retrying transient failures with backoff.

    Retried: network errors, HTTP 429 and 5xx, unparseable JSON.
    Not retried: other 4xx (a bad request will not fix itself).
    """
    session = session or requests.Session()
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            resp = session.get(API_URL, params=build_params(city, day), timeout=timeout)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise _Retryable(f"HTTP {resp.status_code}")
            if resp.status_code >= 400:
                raise ExtractError(f"HTTP {resp.status_code} for {city.name} {day} (not retryable)")
            try:
                payload = resp.json()
            except ValueError as exc:
                raise _Retryable(f"invalid JSON: {exc}") from exc
            if not isinstance(payload, dict) or "hourly" not in payload:
                raise ExtractError(f"response for {city.name} {day} has no 'hourly' block")
            return payload
        except (requests.RequestException, _Retryable) as exc:
            last_error = exc
            if attempt == max_attempts:
                break
            delay = backoff_seconds * 2 ** (attempt - 1)
            log.warning(
                "%s %s attempt %d/%d failed (%s); retrying in %.1fs",
                city.name, day, attempt, max_attempts, exc, delay,
            )
            sleep(delay)

    raise ExtractError(
        f"giving up on {city.name} {day} after {max_attempts} attempts: {last_error}"
    ) from last_error


def bronze_path(city: City, day: date, bronze_root: Path | None = None) -> Path:
    root = Path(bronze_root) if bronze_root else config.bronze_dir()
    return root / f"date={day.isoformat()}" / f"city={city.slug}.json"


def write_bronze(
    city: City,
    day: date,
    payload: dict,
    *,
    bronze_root: Path | None = None,
    now: datetime | None = None,
) -> Path:
    """Atomically write the raw payload plus metadata; returns the file path."""
    path = bronze_path(city, day, bronze_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    envelope = {
        "_meta": {
            "city": city.name,
            "latitude": city.latitude,
            "longitude": city.longitude,
            "date": day.isoformat(),
            "source": API_URL,
            "ingested_at": (now or datetime.now(UTC)).replace(microsecond=0).isoformat(),
        },
        "payload": payload,
    }
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(envelope, fh)
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise
    return path


def extract_city_day(
    city: City,
    day: date,
    *,
    fetch: FetchFn = fetch_city_day,
    bronze_root: Path | None = None,
) -> Path:
    """Fetch one city-day and land it in bronze. This is what the Airflow task calls."""
    payload = fetch(city, day)
    path = write_bronze(city, day, payload, bronze_root=bronze_root)
    log.info("bronze written: %s", path)
    return path
