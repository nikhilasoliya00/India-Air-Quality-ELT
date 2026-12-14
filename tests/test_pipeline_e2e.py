from datetime import date

import pytest

from aq_pipeline import cli, config, load, offline, pipeline, quality
from aq_pipeline.config import City

CITIES = [City("Delhi", 28.6, 77.2), City("Mumbai", 19.0, 72.8)]
FETCH = offline.make_fetch()


def table_counts(db):
    with load.warehouse(db) as conn:
        return {
            t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("silver_air_quality", "gold_daily_city_summary")
        }


def test_run_day_builds_silver_and_gold(tmp_path):
    db = tmp_path / "w.db"
    summary = pipeline.run_day(date(2026, 12, 1), CITIES, fetch=FETCH, bronze_root=tmp_path / "b", db_path=db)
    assert summary["silver_rows"] == 48 and summary["gold_rows"] == 2
    assert table_counts(db) == {"silver_air_quality": 48, "gold_daily_city_summary": 2}


def test_rerunning_a_day_changes_nothing(tmp_path):
    db = tmp_path / "w.db"
    kwargs = dict(fetch=FETCH, bronze_root=tmp_path / "b", db_path=db)
    pipeline.run_day(date(2026, 12, 1), CITIES, **kwargs)
    first = table_counts(db)
    pipeline.run_day(date(2026, 12, 1), CITIES, **kwargs)
    assert table_counts(db) == first


def test_backfill_covers_every_day_in_range(tmp_path):
    db = tmp_path / "w.db"
    out = pipeline.backfill(date(2026, 12, 1), date(2026, 12, 5), CITIES, fetch=FETCH,
                            bronze_root=tmp_path / "b", db_path=db)
    assert len(out) == 5
    assert table_counts(db) == {"silver_air_quality": 5 * 48, "gold_daily_city_summary": 10}


def test_backfill_rejects_reversed_range(tmp_path):
    with pytest.raises(ValueError):
        pipeline.backfill(date(2026, 12, 5), date(2026, 12, 1), CITIES, fetch=FETCH)


def test_bad_data_blocks_gold_but_failure_is_recorded(tmp_path):
    db = tmp_path / "w.db"
    with pytest.raises(quality.DataQualityError):
        pipeline.run_day(date(2026, 12, 1), CITIES, fetch=offline.make_fetch(fault=True),
                         bronze_root=tmp_path / "b", db_path=db)
    assert table_counts(db)["gold_daily_city_summary"] == 0
    with load.warehouse(db) as conn:
        status = conn.execute("SELECT status FROM pipeline_runs WHERE stage = 'quality'").fetchone()[0]
        assert status == "failed"


def test_good_rerun_after_bad_run_self_heals(tmp_path):
    db = tmp_path / "w.db"
    kwargs = dict(bronze_root=tmp_path / "b", db_path=db)
    with pytest.raises(quality.DataQualityError):
        pipeline.run_day(date(2026, 12, 1), CITIES, fetch=offline.make_fetch(fault=True), **kwargs)
    pipeline.run_day(date(2026, 12, 1), CITIES, fetch=FETCH, **kwargs)  # corrected upstream
    assert table_counts(db) == {"silver_air_quality": 48, "gold_daily_city_summary": 2}


def test_synthetic_data_is_deterministic():
    city, d1, d2 = CITIES[0], date(2026, 12, 1), date(2026, 12, 2)
    assert offline.synthetic_response(city, d1) == offline.synthetic_response(city, d1)
    assert offline.synthetic_response(city, d1) != offline.synthetic_response(city, d2)


def test_cli_offline_run_and_exit_codes(capsys):
    assert cli.main(["run", "--date", "2026-12-01", "--offline"]) == 0
    assert cli.main(["run", "--date", "2026-12-01", "--offline", "--inject-fault"]) == 1
    assert cli.main(["report", "--limit", "3"]) == 0
    out = capsys.readouterr().out
    assert "Delhi" in out


def test_default_city_config_loads():
    cities = config.load_cities()
    assert {c.slug for c in cities} >= {"delhi", "mumbai"}
