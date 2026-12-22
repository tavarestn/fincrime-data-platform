"""Airflow DAG: one run per business date, from source extract to gold marts.

    extract -> ingest_bronze -> dbt_build -> quality_gate -> publish_summary

* ``catchup=True`` with ``max_active_runs=1`` gives an ordered backfill: the
  snapshot and incremental models need yesterday before today.
* Every task is idempotent for its ``ds``, so clearing and re-running a day in
  the UI is safe.
* The quality gate fails the run (and stops downstream tasks) when the day does
  not reconcile with the source or looks abnormal against the last 7 days.
"""
from __future__ import annotations

import sys
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


def _ds() -> date:
    return date.fromisoformat(get_current_context()["ds"])


@dag(
    dag_id="fincrime_daily",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["fincrime", "dbt", "duckdb"],
    doc_md=__doc__,
)
def fincrime_daily():
    # Task arguments are named `day`, not `ds`: Airflow reserves `ds` for its own context.
    @task
    def extract() -> str:
        from fdp import pipeline
        pipeline.extract(_ds(), pipeline.default_root())
        return _ds().isoformat()

    @task
    def ingest_bronze(day: str) -> dict:
        from fdp import pipeline
        manifest = pipeline.ingest(date.fromisoformat(day), pipeline.default_root())
        return {k: v["rows"] for k, v in manifest["entities"].items()}

    @task
    def dbt_build(rows: dict) -> str:
        from fdp import pipeline
        pipeline.transform(_ds(), pipeline.default_root())
        return _ds().isoformat()

    @task
    def quality_gate(day: str) -> list[dict]:
        from fdp import pipeline
        checks = pipeline.quality(date.fromisoformat(day), pipeline.default_root())
        return [{"check": c.name, "value": c.value, "passed": c.passed} for c in checks]

    @task
    def publish_summary(checks: list[dict]) -> None:
        print(f"{_ds()}: {sum(c['passed'] for c in checks)}/{len(checks)} quality checks passed")

    publish_summary(quality_gate(dbt_build(ingest_bronze(extract()))))


fincrime_daily()
