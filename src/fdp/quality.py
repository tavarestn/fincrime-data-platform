"""Data quality gate that runs after the dbt build for a business date.

dbt tests check rules that hold for every row (unique keys, accepted values).
These checks look at the day as a whole and compare it with the source and with
recent history. Results are stored in ``audit.quality_results`` so the history of
every check is queryable, and a failed check stops the pipeline.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb


class QualityError(RuntimeError):
    """Raised when at least one blocking check fails."""


@dataclass
class Check:
    name: str
    value: float
    threshold: str
    passed: bool
    detail: str


def run_checks(ds: date, root: Path, warehouse: Path) -> list[Check]:
    bronze = (root / "lake" / "bronze" / "transactions" / f"ds={ds.isoformat()}" / "*.parquet").as_posix()
    con = duckdb.connect(str(warehouse))
    try:
        d = ds.isoformat()
        bronze_rows, bronze_unique = con.execute(
            f"select count(*), count(distinct txn_id) from read_parquet('{bronze}')").fetchone()
        gold_rows = con.execute(
            "select count(*) from gold.fct_transactions where delivered_ds = ?", [d]).fetchone()[0]
        unresolved = con.execute(
            "select count(*) from gold.fct_transactions where delivered_ds = ? and customer_risk_at_txn is null",
            [d]).fetchone()[0]
        missing_country = con.execute(
            "select coalesce(avg(case when counterparty_country is null then 1 else 0 end), 0) "
            "from gold.fct_transactions where delivered_ds = ?", [d]).fetchone()[0]
        trailing = con.execute(
            "select avg(n) from (select delivered_ds, count(*) n from gold.fct_transactions "
            "where delivered_ds < ? and delivered_ds >= cast(? as date) - interval 7 day group by 1)",
            [d, d]).fetchone()[0]

        ratio = (gold_rows / trailing) if trailing else 1.0
        checks = [
            Check("freshness", gold_rows, "> 0", gold_rows > 0,
                  f"{gold_rows} transactions delivered for {d}"),
            Check("reconciliation", gold_rows - bronze_unique, "= 0", gold_rows == bronze_unique,
                  f"bronze {bronze_rows} rows, {bronze_unique} unique ids, {bronze_rows - bronze_unique} "
                  f"duplicates removed, gold {gold_rows}"),
            Check("point_in_time_join", unresolved, "= 0", unresolved == 0,
                  f"{unresolved} transactions without a customer version"),
            Check("missing_counterparty_country", round(float(missing_country), 4), "<= 0.02",
                  float(missing_country) <= 0.02, f"{float(missing_country):.2%} of transactions"),
            Check("volume_vs_trailing_7d", round(ratio, 3), "0.5 to 1.5", 0.5 <= ratio <= 1.5,
                  "no history yet" if not trailing else f"{gold_rows} vs trailing mean {trailing:.0f}"),
        ]

        checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
        con.execute("create schema if not exists audit")
        con.execute("""create table if not exists audit.quality_results (
            ds date, check_name varchar, value double, threshold varchar, passed boolean,
            detail varchar, checked_at timestamp)""")
        con.execute("delete from audit.quality_results where ds = ?", [d])
        con.executemany("insert into audit.quality_results values (?, ?, ?, ?, ?, ?, ?)",
                        [(d, c.name, float(c.value), c.threshold, c.passed, c.detail, checked_at)
                         for c in checks])
    finally:
        con.close()
    return checks


def assert_quality(ds: date, root: Path, warehouse: Path) -> list[Check]:
    checks = run_checks(ds, root, warehouse)
    failed = [c for c in checks if not c.passed]
    if failed:
        raise QualityError("; ".join(f"{c.name}: {c.detail}" for c in failed))
    return checks
