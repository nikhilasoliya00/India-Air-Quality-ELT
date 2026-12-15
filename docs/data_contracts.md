# Data contracts

Generated from the YAML files in `contracts/` with `python run_pipeline.py contracts docs`.
Do not edit by hand: change the contract and regenerate.

## `gold_daily_city_summary`

One row per city per day, built from silver. This is the table analysts and dashboards read.

- **Owner:** nikhilasoliya00
- **Primary key:** `city`, `obs_date`
- **Minimum rows:** 1
- **Freshness:** newest `obs_date` at most 72 hours old (critical)

| Column | Type | Nullable | Promise |
|---|---|---|---|
| `city` | TEXT | no |  |
| `obs_date` | TEXT | no |  |
| `hours_observed` | INTEGER | no | min 1; max 24 |
| `avg_pm2_5` | REAL | yes | min 0 |
| `max_pm2_5` | REAL | yes | min 0 |
| `avg_pm10` | REAL | yes | min 0 |
| `avg_no2` | REAL | yes | min 0 |
| `avg_us_aqi` | REAL | yes | min 0; max 500 |
| `max_us_aqi` | INTEGER | yes | min 0; max 500 |
| `hours_unhealthy` | INTEGER | no | min 0; max 24 |
| `built_at` | TEXT | no |  |

Rules that must hold for every row:

- `unhealthy_hours_within_observed_hours`: A city cannot have more unhealthy hours than hours observed. (`hours_unhealthy <= hours_observed`)
- `average_does_not_exceed_max`: The daily average PM2.5 can never be above the daily maximum. (`avg_pm2_5 IS NULL OR max_pm2_5 IS NULL OR avg_pm2_5 <= max_pm2_5`)

## `silver_air_quality`

Hourly air-quality readings per city, cleaned and typed from the bronze API responses.

- **Owner:** nikhilasoliya00
- **Primary key:** `city`, `ts`
- **Minimum rows:** 24
- **Freshness:** newest `ts` at most 48 hours old (critical)

| Column | Type | Nullable | Promise |
|---|---|---|---|
| `city` | TEXT | no |  |
| `ts` | TEXT | no |  |
| `pm10` | REAL | yes | min 0; max 2000 |
| `pm2_5` | REAL | yes | min 0; max 1000; null rate at most 20% |
| `co` | REAL | yes | min 0 |
| `no2` | REAL | yes | min 0; max 1000 |
| `so2` | REAL | yes | min 0 |
| `o3` | REAL | yes | min 0; max 1000 |
| `us_aqi` | INTEGER | yes | min 0; max 500 |
| `aqi_category` | TEXT | yes | one of: Good, Moderate, Unhealthy for Sensitive Groups, Unhealthy, Very Unhealthy, Hazardous |
| `source_date` | TEXT | no |  |
| `loaded_at` | TEXT | no |  |

Rules that must hold for every row:

- `category_matches_aqi`: A reading with an AQI must have a category, and a reading without one must not. (`(us_aqi IS NULL) = (aqi_category IS NULL)`)
