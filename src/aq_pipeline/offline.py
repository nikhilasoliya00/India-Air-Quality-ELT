"""Deterministic *synthetic* air-quality data shaped like the Open-Meteo response.

Used for the offline demo (`--offline`), CI and tests, so the whole pipeline can run with no
network access. Values are generated, not measured: never present them as real readings.
"""

from __future__ import annotations

import math
import random
from datetime import date

from .config import City
from .extract import FetchFn

# Rough relative pollution levels by city, just to make the demo output look plausible.
BASE_PM25 = {
    "delhi": 140.0, "kolkata": 95.0, "mumbai": 60.0,
    "hyderabad": 55.0, "chennai": 40.0, "bengaluru": 35.0,
}

# US EPA PM2.5 breakpoints: (conc_low, conc_high, aqi_low, aqi_high)
_PM25_BREAKPOINTS = [
    (0.0, 12.0, 0, 50),
    (12.1, 35.4, 51, 100),
    (35.5, 55.4, 101, 150),
    (55.5, 150.4, 151, 200),
    (150.5, 250.4, 201, 300),
    (250.5, 500.4, 301, 500),
]


def pm25_to_aqi(conc: float) -> int:
    for c_lo, c_hi, a_lo, a_hi in _PM25_BREAKPOINTS:
        if conc <= c_hi:
            conc = max(conc, c_lo)
            return round((a_hi - a_lo) / (c_hi - c_lo) * (conc - c_lo) + a_lo)
    return 500


def synthetic_response(city: City, day: date, *, fault: bool = False) -> dict:
    """One city-day of hourly data. `fault=True` plants an impossible PM2.5 value."""
    rng = random.Random(f"{city.slug}:{day.isoformat()}")
    base = BASE_PM25.get(city.slug, 70.0) * rng.uniform(0.7, 1.3)

    hourly: dict[str, list] = {
        k: [] for k in
        ["time", "pm10", "pm2_5", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone", "us_aqi"]
    }
    for hour in range(24):
        diurnal = 1 + 0.45 * math.cos((hour - 21) / 24 * 2 * math.pi)  # evening peak
        pm25 = max(1.0, base * diurnal * rng.uniform(0.9, 1.1))
        hourly["time"].append(f"{day.isoformat()}T{hour:02d}:00")
        hourly["pm2_5"].append(round(pm25, 1))
        hourly["pm10"].append(round(pm25 * 1.8, 1))
        hourly["carbon_monoxide"].append(round(200 + pm25 * 4, 1))
        hourly["nitrogen_dioxide"].append(round(10 + pm25 * 0.3, 1))
        hourly["sulphur_dioxide"].append(round(5 + pm25 * 0.05, 1))
        hourly["ozone"].append(round(max(5.0, 80 - pm25 * 0.2 + rng.uniform(-5, 5)), 1))
        hourly["us_aqi"].append(pm25_to_aqi(pm25))

    if fault:
        hourly["pm2_5"][5] = 9999.0

    return {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "timezone": "Asia/Kolkata",
        "hourly_units": {"pm2_5": "μg/m³", "us_aqi": "USAQI"},
        "hourly": hourly,
    }


def make_fetch(*, fault: bool = False) -> FetchFn:
    def fetch(city: City, day: date) -> dict:
        return synthetic_response(city, day, fault=fault)

    return fetch
