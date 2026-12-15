import sqlite3
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
import yaml

from aq_pipeline import cli, config, contracts, load, offline, pipeline
from aq_pipeline.config import City

CITIES = [City("Delhi", 28.6, 77.2), City("Mumbai", 19.0, 72.8)]
IST_MORNING_AFTER = datetime.fromisoformat("2026-12-02T06:00:00+05:30")


@pytest.fixture
def warehouse(tmp_path):
    """A warehouse with one real (synthetic) day loaded through the whole pipeline."""
    db = tmp_path / "w.db"
    pipeline.run_day(date(2026, 12, 1), CITIES, fetch=offline.make_fetch(),
                     bronze_root=tmp_path / "b", db_path=db)
    with load.warehouse(db) as conn:
        yield conn


@pytest.fixture
def project_contracts():
    return contracts.load_contracts()


def results_for(conn, loaded, now=IST_MORNING_AFTER):
    return {(r.table, r.check): r for r in contracts.check_all(conn, loaded, now=now)}


# ---------------------------------------------------------------- loading contracts


def test_project_contracts_load_and_cover_both_tables(project_contracts):
    assert [c.table for c in project_contracts] == ["gold_daily_city_summary", "silver_air_quality"]


def test_healthy_warehouse_passes_every_contract(warehouse, project_contracts):
    results = contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER)
    assert len(results) > 30
    assert [r for r in results if not r.passed] == []


@pytest.mark.parametrize(
    "mutation, message",
    [
        (lambda d: d.update(surprise=1), "unknown key"),
        (lambda d: d.update(table="bad name; DROP TABLE x"), "safe SQL identifier"),
        (lambda d: d["columns"][0].update(type="BLOB"), "type must be one of"),
        (lambda d: d.update(primary_key=["nope"]), "undeclared column"),
        (lambda d: d["freshness"].update(utc_offset="IST"), "utc_offset"),
        (lambda d: d["freshness"].update(max_age_hours=0), "positive"),
        (lambda d: d["columns"][3].update(max_null_rate=2), "between 0 and 1"),
        (lambda d: d.update(columns=[]), "at least one column"),
    ],
)
def test_malformed_contracts_are_rejected_with_a_clear_message(mutation, message):
    raw = yaml.safe_load((config.contracts_dir() / "silver_air_quality.yml").read_text())
    mutation(raw)
    with pytest.raises(contracts.ContractError, match=message):
        contracts.parse_contract(raw)


def test_loading_an_empty_folder_is_an_error(tmp_path):
    with pytest.raises(contracts.ContractError, match="no contract files"):
        contracts.load_contracts(tmp_path)


def test_error_message_names_the_broken_file(tmp_path):
    (tmp_path / "broken.yml").write_text("table: t\ncolumns: []\n")
    with pytest.raises(contracts.ContractError, match="broken.yml"):
        contracts.load_contracts(tmp_path)


# ---------------------------------------------------------------- violations are caught


def test_stale_data_fails_freshness(warehouse, project_contracts):
    later = datetime(2026, 12, 20, tzinfo=UTC)
    res = results_for(warehouse, project_contracts, now=later)
    assert not res[("silver_air_quality", "freshness")].passed
    assert not res[("gold_daily_city_summary", "freshness")].passed


def test_out_of_range_value_is_caught(warehouse, project_contracts):
    warehouse.execute("UPDATE silver_air_quality SET pm2_5 = 5000 WHERE rowid = 1")
    res = results_for(warehouse, project_contracts)
    r = res[("silver_air_quality", "range[pm2_5]")]
    assert not r.passed and r.observed == "out_of_range_rows=1"


def test_unknown_category_is_caught(warehouse, project_contracts):
    warehouse.execute("UPDATE silver_air_quality SET aqi_category = 'Fine' WHERE rowid = 1")
    res = results_for(warehouse, project_contracts)
    assert not res[("silver_air_quality", "allowed_values[aqi_category]")].passed


def test_custom_sql_rule_is_enforced(warehouse, project_contracts):
    warehouse.execute("UPDATE gold_daily_city_summary SET hours_unhealthy = 24, hours_observed = 3")
    res = results_for(warehouse, project_contracts)
    assert not res[("gold_daily_city_summary", "rule[unhealthy_hours_within_observed_hours]")].passed


def test_high_null_rate_is_only_a_warning(warehouse, project_contracts):
    warehouse.execute("UPDATE silver_air_quality SET pm2_5 = NULL, us_aqi = NULL, aqi_category = NULL")
    results = contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER)
    assert [r.check for r in contracts.failures(results, contracts.WARNING)] == ["null_rate[pm2_5]"]
    assert contracts.failures(results) == []


def test_new_column_is_schema_drift_warning(warehouse, project_contracts):
    warehouse.execute("ALTER TABLE silver_air_quality ADD COLUMN humidity REAL")
    results = contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER)
    warned = contracts.failures(results, contracts.WARNING)
    assert [(r.table, r.check) for r in warned] == [("silver_air_quality", "no_undeclared_columns")]
    assert "humidity" in warned[0].observed
    assert contracts.failures(results) == []


def test_dropped_column_is_critical_and_does_not_crash_other_checks(warehouse, project_contracts):
    warehouse.execute("ALTER TABLE gold_daily_city_summary DROP COLUMN avg_pm10")
    results = contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER)
    failed = {(r.table, r.check) for r in contracts.failures(results)}
    assert failed == {("gold_daily_city_summary", "columns_present")}


def test_changed_column_type_is_critical(tmp_path):
    conn = sqlite3.connect(tmp_path / "t.db")
    conn.execute("CREATE TABLE t (id INTEGER, amount TEXT)")  # contract says REAL
    contract = contracts.parse_contract({
        "table": "t",
        "columns": [{"name": "id", "type": "INTEGER"}, {"name": "amount", "type": "REAL"}],
    })
    res = {r.check: r for r in contracts.check_contract(conn, contract, now=IST_MORNING_AFTER)}
    assert not res["column_types"].passed and "amount" in res["column_types"].observed


def test_duplicate_keys_and_nulls_are_caught_on_a_table_without_constraints(tmp_path):
    conn = sqlite3.connect(tmp_path / "t.db")
    conn.execute("CREATE TABLE loans (loan_id INTEGER, status TEXT)")
    conn.executemany("INSERT INTO loans VALUES (?, ?)", [(1, "ok"), (1, "ok"), (2, None)])
    contract = contracts.parse_contract({
        "table": "loans",
        "primary_key": ["loan_id"],
        "volume": {"min_rows": 5},
        "columns": [
            {"name": "loan_id", "type": "INTEGER", "nullable": False},
            {"name": "status", "type": "TEXT", "nullable": False},
        ],
    })
    res = {r.check: r for r in contracts.check_contract(conn, contract, now=IST_MORNING_AFTER)}
    assert res["unique_key[loan_id]"].observed == "duplicate_keys=1"
    assert not res["not_null[status]"].passed
    assert not res["min_rows"].passed


def test_missing_table_is_reported_not_raised(tmp_path):
    conn = sqlite3.connect(tmp_path / "t.db")
    contract = contracts.parse_contract({"table": "ghost", "columns": [{"name": "a", "type": "TEXT"}]})
    (result,) = contracts.check_contract(conn, contract, now=IST_MORNING_AFTER)
    assert result.check == "table_exists" and not result.passed


def test_empty_table_fails_freshness_instead_of_crashing(tmp_path):
    with load.warehouse(tmp_path / "w.db") as conn:
        res = results_for(conn, contracts.load_contracts())
        assert res[("silver_air_quality", "freshness")].observed == "no rows"


def test_naive_now_is_rejected(warehouse, project_contracts):
    with pytest.raises(ValueError, match="timezone-aware"):
        contracts.check_all(warehouse, project_contracts, now=datetime(2026, 12, 2))


# ---------------------------------------------------------------- persistence, docs, CLI


def test_results_are_persisted_for_trending(warehouse, project_contracts):
    results = contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER)
    contracts.persist(warehouse, results)
    (n,) = warehouse.execute("SELECT COUNT(*) FROM contract_results").fetchone()
    assert n == len(results)


def test_committed_docs_match_the_contracts():
    generated = contracts.render_markdown(contracts.load_contracts())
    committed = (Path(config.PROJECT_ROOT) / "docs" / "data_contracts.md").read_text(encoding="utf-8")
    assert committed == generated, "run: python run_pipeline.py contracts docs"


def test_cli_check_passes_then_fails_when_data_goes_stale(tmp_path, capsys):
    assert cli.main(["run", "--date", "2026-12-01", "--offline"]) == 0
    assert cli.main(["contracts", "check", "--now", "2026-12-02T06:00:00+05:30"]) == 0
    assert cli.main(["contracts", "check", "--now", "2026-12-30T00:00:00+05:30"]) == 1
    assert "FAIL  freshness" in capsys.readouterr().out


def test_cli_reports_a_broken_contract_with_exit_code_3(tmp_path):
    (tmp_path / "bad.yml").write_text("table: t\nsurprise: true\ncolumns: []\n")
    assert cli.main(["contracts", "check", "--contracts-dir", str(tmp_path)]) == 3


def test_cli_docs_writes_the_file(tmp_path):
    out = tmp_path / "out" / "contracts.md"
    assert cli.main(["contracts", "docs", "--output", str(out)]) == 0
    assert out.read_text(encoding="utf-8").startswith("# Data contracts")


def test_enforce_raises_only_for_critical_failures(warehouse, project_contracts):
    contracts.enforce(contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER))

    warehouse.execute("UPDATE silver_air_quality SET pm2_5 = 5000 WHERE rowid = 1")
    results = contracts.check_all(warehouse, project_contracts, now=IST_MORNING_AFTER)
    with pytest.raises(contracts.ContractViolation, match=r"range\[pm2_5\]"):
        contracts.enforce(results)
