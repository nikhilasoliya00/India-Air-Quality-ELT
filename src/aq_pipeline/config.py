"""Paths and city configuration. Everything can be overridden with environment variables."""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class City:
    name: str
    latitude: float
    longitude: float

    @property
    def slug(self) -> str:
        return re.sub(r"[^a-z0-9]+", "-", self.name.lower()).strip("-")

    def to_dict(self) -> dict:
        return asdict(self)


def data_dir() -> Path:
    return Path(os.environ.get("AQ_DATA_DIR", PROJECT_ROOT / "data"))


def bronze_dir() -> Path:
    return data_dir() / "bronze"


def contracts_dir() -> Path:
    return Path(os.environ.get("AQ_CONTRACTS_DIR", PROJECT_ROOT / "contracts"))


def warehouse_path() -> Path:
    return data_dir() / "warehouse.db"


def load_cities(path: str | os.PathLike | None = None) -> list[City]:
    """Read the list of cities to ingest (config/cities.json by default)."""
    cities_file = Path(
        path or os.environ.get("AQ_CITIES_FILE", PROJECT_ROOT / "config" / "cities.json")
    )
    with cities_file.open(encoding="utf-8") as fh:
        raw = json.load(fh)
    cities = [
        City(name=c["name"], latitude=float(c["latitude"]), longitude=float(c["longitude"]))
        for c in raw
    ]
    if not cities:
        raise ValueError(f"No cities configured in {cities_file}")
    return cities
