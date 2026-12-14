"""Transform: parse a bronze file into tidy, typed hourly rows (the silver layer's shape)."""

from __future__ import annotations

import json
from pathlib import Path

# API variable -> silver column
COLUMN_MAP = {
    "pm10": "pm10",
    "pm2_5": "pm2_5",
    "carbon_monoxide": "co",
    "nitrogen_dioxide": "no2",
    "sulphur_dioxide": "so2",
    "ozone": "o3",
    "us_aqi": "us_aqi",
}

# (upper bound inclusive, label) following the US EPA AQI categories
AQI_BANDS = [
    (50, "Good"),
    (100, "Moderate"),
    (150, "Unhealthy for Sensitive Groups"),
    (200, "Unhealthy"),
    (300, "Very Unhealthy"),
]


class TransformError(ValueError):
    """A bronze file is malformed (missing keys, ragged arrays)."""


def aqi_category(aqi: float | None) -> str | None:
    if aqi is None:
        return None
    for upper, label in AQI_BANDS:
        if aqi <= upper:
            return label
    return "Hazardous"


def _to_float(value) -> float | None:
    return None if value is None else float(value)


def parse_bronze(path: str | Path) -> list[dict]:
    """Return one dict per hour for the city-day stored in `path`."""
    path = Path(path)
    with path.open(encoding="utf-8") as fh:
        envelope = json.load(fh)

    try:
        meta = envelope["_meta"]
        hourly = envelope["payload"]["hourly"]
        times = hourly["time"]
    except KeyError as exc:
        raise TransformError(f"{path}: missing key {exc}") from exc

    series: dict[str, list] = {}
    for api_name, column in COLUMN_MAP.items():
        values = hourly.get(api_name)
        if values is None:
            raise TransformError(f"{path}: hourly block has no '{api_name}'")
        if len(values) != len(times):
            raise TransformError(
                f"{path}: '{api_name}' has {len(values)} values for {len(times)} timestamps"
            )
        series[column] = values

    rows = []
    for i, ts in enumerate(times):
        row = {"city": meta["city"], "ts": ts}
        for column, values in series.items():
            row[column] = _to_float(values[i])
        if row["us_aqi"] is not None:
            row["us_aqi"] = int(round(row["us_aqi"]))
        row["aqi_category"] = aqi_category(row["us_aqi"])
        row["source_date"] = meta["date"]
        rows.append(row)
    return rows
