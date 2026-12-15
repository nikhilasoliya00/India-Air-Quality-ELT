"""Structural checks on the Airflow DAG. Skipped automatically when Airflow isn't installed."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS), include_examples=False)


def test_dag_imports_cleanly(dagbag):
    assert dagbag.import_errors == {}


def test_dag_structure(dagbag):
    dag = dagbag.dags.get("india_air_quality_elt")
    assert dag is not None
    assert dag.catchup is True
    assert dag.default_args["retries"] >= 2
    assert {t.task_id for t in dag.tasks} == {
        "list_cities", "extract_city", "load_silver", "quality_gate", "build_gold", "contract_check"
    }


def test_gold_is_downstream_of_the_quality_gate(dagbag):
    dag = dagbag.dags.get("india_air_quality_elt")
    assert "quality_gate" in dag.get_task("build_gold").upstream_task_ids


def test_contracts_are_checked_after_gold_is_built(dagbag):
    dag = dagbag.dags.get("india_air_quality_elt")
    assert "build_gold" in dag.get_task("contract_check").upstream_task_ids
