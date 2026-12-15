# India Air Quality ELT Pipeline

An end-to-end ELT pipeline for hourly air-quality data of six Indian cities, built with Python, SQL and Apache Airflow. The project pulls data from the Open-Meteo Air Quality API, stores the raw responses, cleans and loads them into a SQLite warehouse, runs data-quality checks, and builds daily summary tables for analysis.

## Project Objectives

- Ingest hourly PM2.5, PM10, NO2, SO2, CO, ozone and US AQI data for Delhi, Mumbai, Bengaluru, Kolkata, Chennai and Hyderabad
- Keep every raw API response (bronze layer) so downstream tables can be rebuilt without calling the API again
- Clean, type and load the data into a silver table using idempotent upserts, so re-runs and backfills never create duplicates
- Run data-quality checks before publishing and block bad data from reaching the gold layer
- Build gold tables: a daily city summary and a 7-day rolling PM2.5 view
- Write a data contract (YAML) for each published table and verify the live warehouse against it: schema, types, ranges, key uniqueness, custom SQL rules and freshness
- Generate the table documentation from the same contract files, so documentation and checks cannot disagree
- Orchestrate the whole flow with an Airflow DAG that supports retries and backfills

## Repository Structure

```
India-Air-Quality-ELT/
├── dags/
│   └── air_quality_dag.py          # Airflow DAG (task wiring only)
├── src/aq_pipeline/
│   ├── extract.py                  # API calls with retry/backoff, writes bronze files
│   ├── transform.py                # Parses bronze JSON into typed hourly rows
│   ├── load.py                     # Warehouse schema, upserts, gold build
│   ├── quality.py                  # Data-quality checks and gate
│   ├── contracts.py                # Loads YAML data contracts, checks tables against them
│   ├── pipeline.py                 # Runs all steps for a day or a date range
│   ├── offline.py                  # Synthetic data generator for demo and tests
│   └── cli.py                      # Command line interface
├── config/
│   └── cities.json                 # Cities to ingest
├── contracts/
│   ├── silver_air_quality.yml      # Data contract for the silver table
│   └── gold_daily_city_summary.yml # Data contract for the gold table
├── docs/
│   └── data_contracts.md           # Generated from the contracts (do not edit by hand)
├── tests/                          # Unit and end-to-end tests, API fixture
├── images/                         # Airflow screenshots, diagram and chart used in this README
├── .github/workflows/
│   ├── ci.yml                      # Lint, tests and DAG parse check on every push
│   └── screenshots.yml             # Manual workflow that runs Airflow and captures screenshots
├── docker-compose.yml              # Runs Airflow locally
├── run_pipeline.py                 # Run the pipeline without installing anything
├── requirements.txt
├── requirements-dev.txt
├── .gitignore
└── README.md
```

## Dataset

Source: [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api) (free, no API key). The values are model-based estimates, not readings from ground sensors.

The warehouse (`data/warehouse.db`, created on the first run) contains these tables:

| Table | Layer | Description |
|-------|-------|-------------|
| `silver_air_quality` | Silver | One row per city per hour: `pm10`, `pm2_5`, `co`, `no2`, `so2`, `o3`, `us_aqi`, `aqi_category` |
| `gold_daily_city_summary` | Gold | One row per city per day: average and max PM2.5, average PM10 and NO2, average AQI, hours with AQI above 150 |
| `gold_city_rolling_7d` | Gold (view) | Trailing 7-day average PM2.5 per city using a window function |
| `dq_results` | Audit | Result of every data-quality check on every run |
| `contract_results` | Audit | Result of every data-contract check, with a timestamp, so breaches can be trended |
| `pipeline_runs` | Audit | Row counts and status for each stage of each run |

Raw API responses are saved as JSON files in `data/bronze/date=YYYY-MM-DD/city=<city>.json`.

## Methodology

**1. Extract**: One API request per city per day. Network errors, HTTP 429/5xx responses and invalid JSON are retried with exponential backoff; other 4xx errors fail immediately. The raw response is written to the bronze layer atomically (temp file, then rename), so a crash never leaves a half-written file.

**2. Transform**
- Mapped API names to short column names (`carbon_monoxide` to `co`, `nitrogen_dioxide` to `no2`, and so on)
- Kept missing readings as `NULL` instead of converting them to zero
- Validated that every hourly array has the same length as the timestamp array
- Added `aqi_category` (Good, Moderate, Unhealthy for Sensitive Groups, Unhealthy, Very Unhealthy, Hazardous) using the US EPA bands

**3. Load**
- Silver is written with `INSERT ... ON CONFLICT DO UPDATE` on `(city, ts)`, so running the same day twice gives the same result
- Gold is rebuilt per day with `INSERT OR REPLACE`

**4. Data quality**: Checks run between silver and gold.

| Check | Severity | What it does |
|-------|----------|--------------|
| Schema has required columns | Critical | Fails if a column is missing |
| Data present per city | Critical | Fails if a city has no rows for the day |
| Value ranges (PM2.5, PM10, NO2, O3, AQI) | Critical | Fails on impossible values |
| Complete day (24 rows per city) | Warning | Logged, pipeline continues |
| PM2.5 null rate under 20% | Warning | Logged, pipeline continues |

A critical failure stops the run before gold is built. All results are stored in `dq_results`, and a corrected re-run fixes the data without manual cleanup.

**5. Data contracts**: Each published table has a YAML file in `contracts/` that states what the table promises to its users. `python run_pipeline.py contracts check` compares the live warehouse with those promises.

| Promise in the contract | Example | Severity |
|-------------------------|---------|----------|
| Columns and types | `pm2_5` must be `REAL`; a dropped or retyped column fails | Critical |
| Undeclared columns | A new column that is not in the contract is reported as schema drift | Warning |
| Nullability and ranges | `city` is never null, `us_aqi` is between 0 and 500 | Critical |
| Allowed values | `aqi_category` is one of the six EPA labels | Critical |
| Unique primary key | `(city, obs_date)` has no duplicates | Critical |
| Minimum row count | The table is never empty | Critical |
| Freshness | The newest `ts` is at most 48 hours old | Critical |
| Custom SQL rules | `hours_unhealthy <= hours_observed` holds for every row | Critical |
| Null rate | At most 20% of `pm2_5` readings are missing | Warning |

The command exits with code 1 on a critical failure and stores every result in `contract_results`. `python run_pipeline.py contracts docs` writes [`docs/data_contracts.md`](docs/data_contracts.md) from the same files, and CI fails if the committed document is out of date. A malformed contract (unknown key, unsafe table name, bad type) is rejected with a message that names the file.

The data-quality gate and the contracts do different jobs. The gate checks one day's load before gold is built. Contracts describe the table as a whole and are what someone querying it can rely on.

**6. Orchestration**: The Airflow DAG runs daily with `catchup=True`, 3 retries with exponential backoff, and one mapped extract task per city. The last task checks both tables against their contracts and fails the run on a critical violation:

```
list_cities --> extract_city (one task per city) --> load_silver --> quality_gate --> build_gold --> contract_check
```

![Pipeline flow](images/pipeline_flow.png)

## Sample Output

The offline demo uses deterministic synthetic data, so it runs without internet. The numbers below are generated, not real measurements.

```
2026-12-07: silver=144 rows, checks=19, gold=6 rows

date       city        hrs  avg pm2.5  max pm2.5  avg aqi  hrs>150
------------------------------------------------------------------
2026-12-07 Delhi        24      171.9      271.0    229.5       24
2026-12-07 Kolkata      24       78.5      119.3    158.5       18
2026-12-07 Mumbai       24       70.1      107.0    151.8       14
2026-12-07 Hyderabad    24       47.6       68.4    125.0       10
2026-12-07 Bengaluru    24       39.4       61.3    111.0        3
2026-12-07 Chennai      24       35.4       54.0    102.2        0
```

Checking the contracts after the 7-day backfill (every check passes):

```
silver_air_quality
  PASS  columns_present                        missing=[]
  PASS  unique_key[city, ts]                   duplicate_keys=0
  PASS  allowed_values[aqi_category]           unexpected_rows=0
  PASS  freshness                              newest=2026-12-07T23:00, age=7.0h
  ...
41 checks: 41 passed, 0 warning(s), 0 critical failure(s)
```

Checking again as if it were 12 days later (`--now 2026-12-20T00:00:00+05:30`) fails the freshness contracts and exits with code 1:

```
  FAIL  freshness                              newest=2026-12-07, age=282.5h
  FAIL  freshness                              newest=2026-12-07T23:00, age=289.0h
41 checks: 39 passed, 0 warning(s), 2 critical failure(s)
```

### Visuals

**Airflow UI.** Airflow 2.10.5 after backfilling 3 daily runs with real data from the API. All runs and all tasks succeeded. The screenshots are generated by the manual workflow [`screenshots.yml`](.github/workflows/screenshots.yml).

| DAG list | Graph view |
|---|---|
| ![Airflow DAG list](images/airflow_dags_list.png) | ![Airflow graph view](images/airflow_graph_view.png) |

| Run history (grid) and summary | Average PM2.5 by city (gold layer, synthetic demo data) |
|---|---|
| ![Airflow grid view](images/airflow_grid_view.png) | ![Average PM2.5 by city](images/avg_pm25_by_city_demo.png) |

With `--inject-fault`, a bad PM2.5 value is planted and the quality gate stops the run:

```
ERROR quality gate failed - gold was NOT built: 1 critical data-quality check(s) failed:
range[pm2_5] (observed out_of_range_rows=6, expected all in [0, 1000])
```

> **Note:** The project uses SQLite and local files so it runs anywhere with no setup. A production version would use a cloud warehouse, object storage for the bronze layer, and a multi-container Airflow deployment. SQLite allows only one writer, so the DAG is set to `max_active_runs=1`.

## Getting Started

```bash
# 1. Clone the repository
git clone https://github.com/nikhilasoliya00/India-Air-Quality-ELT.git
cd India-Air-Quality-ELT

# 2. (Optional) create a virtual environment
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements-dev.txt

# 4. Run the tests
python -m pytest

# 5. Run a 7-day backfill on synthetic data, then print the report
python run_pipeline.py backfill --start 2026-12-01 --end 2026-12-07 --offline
python run_pipeline.py report

# 6. Run for one day with real data from the API (needs internet)
python run_pipeline.py run --date 2026-12-01

# 7. See the quality gate block bad data (exits with an error on purpose)
python run_pipeline.py run --date 2026-12-08 --offline --inject-fault

# 8. Check the warehouse against its data contracts (fresh data passes, stale data fails)
python run_pipeline.py backfill --start 2026-12-01 --end 2026-12-07 --offline
python run_pipeline.py contracts check --now 2026-12-08T06:00:00+05:30
python run_pipeline.py contracts check --now 2026-12-20T00:00:00+05:30

# 9. Regenerate the contract documentation after editing a contract
python run_pipeline.py contracts docs
```

### Run with Airflow (Docker)

```bash
mkdir data
# Linux only: echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up
```

Open http://localhost:8080 (username `admin`, password is printed in the container logs), then unpause the `india_air_quality_elt` DAG. Set `AQ_DAG_START_DATE` in a `.env` file to a recent date to limit how many days Airflow backfills.

## Tech Stack

Python, SQL, SQLite, YAML data contracts, Apache Airflow, Docker, Pytest, Ruff, GitHub Actions

## Author

**Nikhil Asoliya**: [GitHub](https://github.com/nikhilasoliya00)
