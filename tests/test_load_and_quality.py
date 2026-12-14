import pytest

from aq_pipeline import extract, load, quality, transform
from aq_pipeline.config import City


@pytest.fixture
def rows(delhi, day, sample_payload, tmp_path):
    path = extract.write_bronze(delhi, day, sample_payload, bronze_root=tmp_path)
    return transform.parse_bronze(path)


def count(conn, table="silver_air_quality"):
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# ---------- load ----------

def test_upsert_is_idempotent(rows, tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        load.upsert_silver(conn, rows)
        load.upsert_silver(conn, rows)
        load.upsert_silver(conn, rows)
        assert count(conn) == 24


def test_upsert_updates_existing_rows(rows, tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        load.upsert_silver(conn, rows)
        revised = [{**r, "pm2_5": 1.0} if r["ts"].endswith("T05:00") else r for r in rows]
        load.upsert_silver(conn, revised)
        assert count(conn) == 24
        value = conn.execute("SELECT pm2_5 FROM silver_air_quality WHERE ts LIKE '%T05:00'").fetchone()[0]
        assert value == 1.0


def test_failed_load_rolls_back(rows, tmp_path):
    db = tmp_path / "w.db"
    with pytest.raises(RuntimeError):
        with load.warehouse(db) as conn:
            load.upsert_silver(conn, rows)
            raise RuntimeError("downstream failure")
    with load.warehouse(db) as conn:
        assert count(conn) == 0


def test_gold_summary_values(rows, day, tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        load.upsert_silver(conn, rows)
        assert load.build_gold(conn, day) == 1
        assert load.build_gold(conn, day) == 1  # rebuilding does not duplicate
        g = conn.execute("SELECT * FROM gold_daily_city_summary").fetchone()
        pm25 = [r["pm2_5"] for r in rows]
        assert g["city"] == "Delhi"
        assert g["obs_date"] == "2026-12-01"
        assert g["hours_observed"] == 24
        assert g["max_pm2_5"] == max(pm25)
        assert g["avg_pm2_5"] == pytest.approx(sum(pm25) / 24, abs=0.01)
        assert g["hours_unhealthy"] == sum(1 for r in rows if r["us_aqi"] > 150)


def test_rolling_7d_view_uses_only_the_trailing_week(tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        for i in range(1, 10):
            conn.execute(
                "INSERT INTO gold_daily_city_summary VALUES "
                "('Delhi', ?, 24, ?, 0, 0, 0, 0, 0, 0, 'x')",
                (f"2026-12-{i:02d}", float(i * 10)),
            )
        latest = conn.execute(
            "SELECT rolling_7d_avg_pm2_5 FROM gold_city_rolling_7d WHERE obs_date = '2026-12-09'"
        ).fetchone()[0]
        assert latest == pytest.approx(60.0)  # mean of days 3..9 -> (30+...+90)/7


# ---------- quality ----------

def loaded(conn, rows):
    load.upsert_silver(conn, rows)


def by_name(results):
    return {r.check: r for r in results}


def test_clean_day_passes_every_check(rows, delhi, day, tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        loaded(conn, rows)
        results = quality.run_checks(conn, day, [delhi])
        assert all(r.passed for r in results), [r for r in results if not r.passed]
        quality.enforce(results)  # does not raise


def test_out_of_range_value_is_critical(rows, delhi, day, tmp_path):
    bad = [{**r, "pm2_5": 9999.0} if r["ts"].endswith("T05:00") else r for r in rows]
    with load.warehouse(tmp_path / "w.db") as conn:
        loaded(conn, bad)
        results = quality.run_checks(conn, day, [delhi])
        failed = by_name(results)["range[pm2_5]"]
        assert not failed.passed and failed.severity == quality.CRITICAL
        with pytest.raises(quality.DataQualityError, match=r"range\[pm2_5\]"):
            quality.enforce(results)


def test_missing_city_is_critical(rows, delhi, day, tmp_path):
    mumbai = City("Mumbai", 19.07, 72.87)
    with load.warehouse(tmp_path / "w.db") as conn:
        loaded(conn, rows)
        results = by_name(quality.run_checks(conn, day, [delhi, mumbai]))
        assert results["has_data[delhi]"].passed
        assert not results["has_data[mumbai]"].passed
        assert results["has_data[mumbai]"].severity == quality.CRITICAL


def test_partial_day_is_only_a_warning(rows, delhi, day, tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        loaded(conn, rows[:20])
        results = quality.run_checks(conn, day, [delhi])
        assert not by_name(results)["complete_day[delhi]"].passed
        quality.enforce(results)  # warnings never raise


def test_high_null_rate_is_a_warning(rows, delhi, day, tmp_path):
    sparse = [{**r, "pm2_5": None} if i % 2 == 0 else r for i, r in enumerate(rows)]
    with load.warehouse(tmp_path / "w.db") as conn:
        loaded(conn, sparse)
        result = by_name(quality.run_checks(conn, day, [delhi]))["null_rate[pm2_5]"]
        assert not result.passed and result.severity == quality.WARNING


def test_check_and_enforce_persists_results_even_on_failure(rows, delhi, day, tmp_path):
    bad = [{**r, "us_aqi": 900} for r in rows]
    db = tmp_path / "w.db"
    with pytest.raises(quality.DataQualityError):
        with load.warehouse(db) as conn:
            loaded(conn, bad)
            quality.check_and_enforce(conn, day, [delhi])
    with load.warehouse(db) as conn:
        failed = conn.execute(
            "SELECT COUNT(*) FROM dq_results WHERE passed = 0 AND severity = 'critical'"
        ).fetchone()[0]
        assert failed >= 1
