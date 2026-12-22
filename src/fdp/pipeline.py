"""The four steps of a daily run, callable from Airflow, the CLI or tests.

extract (source system) -> ingest (bronze) -> transform (dbt build: silver and gold)
-> quality gate. Every step takes the business date ``ds`` and is safe to re-run.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import date, timedelta
from pathlib import Path

from fdp.generate import generate_day
from fdp.ingest import ingest_day
from fdp.quality import assert_quality

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = PROJECT_ROOT / "dbt"


def default_root() -> Path:
    return Path(os.environ.get("FDP_DATA", PROJECT_ROOT / "data")).resolve()


def warehouse_path(root: Path) -> Path:
    return root / "warehouse.duckdb"


def extract(ds: date, root: Path) -> None:
    generate_day(ds, root)


def ingest(ds: date, root: Path) -> dict:
    return ingest_day(ds, root)


def transform(ds: date, root: Path) -> None:
    """Run ``dbt build`` for one business date (seeds, models, snapshot and tests)."""
    from dbt.cli.main import dbtRunner

    os.environ["FDP_WAREHOUSE"] = str(warehouse_path(root))
    args = [
        "build",
        "--project-dir", str(DBT_DIR),
        "--profiles-dir", str(DBT_DIR),
        "--target-path", str(root / "dbt_target"),
        "--log-path", str(root / "dbt_logs"),
        "--vars", json.dumps({"ds": ds.isoformat(), "lake": (root / "lake").as_posix()}),
        "--quiet",
    ]
    result = dbtRunner().invoke(args)
    if not result.success:
        raise RuntimeError(f"dbt build failed for {ds}: {result.exception or 'see dbt logs'}")


def quality(ds: date, root: Path):
    return assert_quality(ds, root, warehouse_path(root))


def run_day(ds: date, root: Path | None = None) -> None:
    root = root or default_root()
    extract(ds, root)
    ingest(ds, root)
    transform(ds, root)
    quality(ds, root)


def backfill(start: date, end: date, root: Path | None = None) -> None:
    day = start
    while day <= end:
        print(f"[fdp] running {day}")
        run_day(day, root)
        day += timedelta(days=1)


def main() -> None:
    p = argparse.ArgumentParser(description="Run the daily pipeline for a range of business dates.")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", type=date.fromisoformat)
    p.add_argument("--data", type=Path, default=None, help="data folder (default: ./data)")
    a = p.parse_args()
    backfill(a.start, a.end or a.start, a.data.resolve() if a.data else None)
    print("[fdp] done")


if __name__ == "__main__":
    main()
