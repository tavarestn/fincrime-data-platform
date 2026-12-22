"""The DAG parses and is wired in the expected order (skipped when Airflow is not installed)."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dag_loads_and_is_ordered():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags["fincrime_daily"]
    assert dag.catchup and dag.max_active_runs == 1
    order = ["extract", "ingest_bronze", "dbt_build", "quality_gate", "publish_summary"]
    for up, down in zip(order, order[1:]):
        assert down in dag.get_task(up).downstream_task_ids
