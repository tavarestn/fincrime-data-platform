"""End-to-end: a week of daily runs through bronze, dbt and the quality gate."""
import glob
from datetime import date

import duckdb
import pandas as pd
import pytest

from fdp import pipeline
from fdp.quality import QualityError, assert_quality

from conftest import END, START


def _q(root, sql):
    con = duckdb.connect(str(pipeline.warehouse_path(root)))
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _truth(root):
    files = glob.glob(str(root / "truth" / "ds=*" / "scenarios.csv"))
    frames = []
    for f in files:
        df = pd.read_csv(f)
        df["alert_date"] = f.split("ds=")[1][:10]
        frames.append(df)
    return set(map(tuple, pd.concat(frames)[["rule", "customer_id", "alert_date"]].values))


def test_every_day_is_loaded_once(built):
    rows = _q(built, "select ds from gold.mart_daily_kpis order by ds")
    assert [r[0] for r in rows] == list(pd.date_range(START, END).date)


def test_duplicates_are_removed_and_keys_unique(built):
    total, unique = _q(built, "select count(*), count(distinct txn_id) from gold.fct_transactions")[0]
    assert total == unique
    bronze, = _q(built, f"select count(*) from read_parquet('{(built / 'lake/bronze/transactions/*/*.parquet').as_posix()}')")[0]
    assert bronze > total


def test_alerts_find_every_seeded_scenario_and_nothing_else(built):
    found = {(r, c, str(d)) for r, c, d in _q(built, "select rule, customer_id, alert_date from gold.mart_alerts")}
    truth = _truth(built)
    assert truth <= found, f"missed: {truth - found}"
    assert found <= truth, f"false positives: {found - truth}"


def test_snapshot_keeps_history_of_risk_changes(built):
    changed, = _q(built, "select count(*) from (select customer_id from silver.customers_snapshot "
                         "group by 1 having count(*) > 1)")[0]
    assert changed > 0


def test_quality_results_are_stored_and_green(built):
    rows = _q(built, "select count(*), bool_and(passed) from audit.quality_results")
    assert rows[0] == (5 * 7, True)


def test_rerunning_a_day_changes_nothing(built):
    before = _q(built, "select count(*), sum(amount_brl) from gold.fct_transactions")
    pipeline.run_day(date(2026, 12, 4), built)
    assert _q(built, "select count(*), sum(amount_brl) from gold.fct_transactions") == before


def test_quality_gate_blocks_a_day_that_does_not_reconcile(built):
    con = duckdb.connect(str(pipeline.warehouse_path(built)))
    con.execute("create table gold.fct_backup as select * from gold.fct_transactions where delivered_ds = '2026-12-07'")
    con.execute("delete from gold.fct_transactions where delivered_ds = '2026-12-07' and txn_type = 'card'")
    con.close()
    try:
        with pytest.raises(QualityError, match="reconciliation"):
            assert_quality(END, built, pipeline.warehouse_path(built))
    finally:
        con = duckdb.connect(str(pipeline.warehouse_path(built)))
        con.execute("delete from gold.fct_transactions where delivered_ds = '2026-12-07'")
        con.execute("insert into gold.fct_transactions select * from gold.fct_backup")
        con.execute("drop table gold.fct_backup")
        con.close()
        assert_quality(END, built, pipeline.warehouse_path(built))
