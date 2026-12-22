# Fincrime Data Platform

![tests](https://github.com/tavarestn/fincrime-data-platform/actions/workflows/ci.yml/badge.svg)
[![daily run](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/tavarestn/fincrime-data-platform/main/runs/badge.json)](runs/history.csv)
![python](https://img.shields.io/badge/python-3.12-blue)
![airflow](https://img.shields.io/badge/orchestration-Airflow%203-017CEE)
![dbt](https://img.shields.io/badge/transform-dbt-FF694B)
![duckdb](https://img.shields.io/badge/warehouse-DuckDB-yellow)
![license](https://img.shields.io/badge/license-MIT-green)

**A daily batch pipeline for a bank's financial-crime data: raw extracts land in a Parquet lake, dbt
builds silver and gold layers with customer history, a quality gate checks every day before anyone
uses it, and Airflow runs it all with safe backfills.**

Compliance teams depend on data that arrives late, twice, or half empty. An alert built on that data
is only as good as the pipeline under it. This project is the pipeline: it shows how to take a messy
daily feed and turn it into tables an AML analyst can trust, and how to prove it each day.

| | |
|---|---|
| **Problem** | AML alerts are only as reliable as the daily feed under them, and real feeds arrive late, twice or half empty. |
| **Solution** | Bronze Parquet lake, dbt silver and gold with SCD2 customer history, a blocking quality gate and an Airflow DAG with safe backfills. |
| **Result** | 56 of 56 planted scenarios found, 70 of 70 daily checks passed in a 14-day backfill, about 45 s on a laptop. |
| **Running now** | The pipeline runs **every business day** on GitHub Actions; each result is logged in [runs/history.csv](runs/history.csv). |

> All data is **synthetic** and generated with a fixed seed. No real customer or transaction is used.
> This is a personal project and is not affiliated with any employer.

## Architecture

```mermaid
flowchart LR
    S[Source extract<br/>customers.csv<br/>transactions.jsonl] -->|ingest| B[(Bronze<br/>Parquet by ds)]
    B -->|dbt| SV[Silver<br/>stg_transactions<br/>stg_customers<br/>customers_snapshot SCD2]
    SV -->|dbt| G[Gold<br/>fct_transactions<br/>mart_alerts<br/>mart_daily_kpis]
    G --> Q{Quality gate}
    Q -->|pass| P[Published day]
    Q -->|fail| X[Run stops,<br/>result kept in audit table]
```

The Airflow DAG `fincrime_daily` runs one business date per run:

`extract` → `ingest_bronze` → `dbt_build` → `quality_gate` → `publish_summary`

## Results (two-week backfill, 1 to 14 Dec 2026)

| What | Result |
|---|---|
| Records received in bronze | 28,375 |
| Re-sent duplicates removed | 413 |
| Late arrivals kept and flagged | 301 |
| Records with missing counterparty country | 142 (0.5%) |
| Customers with risk-rating history in the SCD2 snapshot | 30 |
| Seeded suspicious scenarios found by the alert rules | 56 of 56, no false positives |
| Daily quality checks | 70 of 70 passed |
| Run time for 14 days on a laptop | about 45 seconds |

The perfect alert score is expected: the scenarios are planted by the generator. The point of measuring
it is the opposite case, so that a change to a model that silently breaks a rule fails the tests.

## What it does

**Bronze (`src/fdp/ingest.py`).** Each extract is written to `lake/bronze/<entity>/ds=YYYY-MM-DD/` as
Parquet, exactly as delivered, with lineage columns and a manifest holding row counts and the file's
SHA-256. The partition is replaced as a whole, so re-running a day never doubles the data. A feed with
a missing column is rejected before it reaches the warehouse.

**Silver (dbt).** `stg_transactions` is an incremental model that de-duplicates by `txn_id`, types every
column, stores money as `decimal(18,2)`, converts to BRL from a seeded FX table and flags late arrivals.
`customers_snapshot` keeps the full history of each customer's risk rating, segment and country
(slowly changing dimension, type 2).

**Gold (dbt).** `fct_transactions` joins each transaction to the customer's risk rating **as it was at
the moment of the transaction**, not as it is today. That is what an investigator or a regulator needs
when they ask why an alert did or did not fire. `mart_alerts` holds two explainable AML rules
(structuring below R$10,000, and transfers to high-risk jurisdictions) with the evidence written out.
`mart_daily_kpis` gives volumes and data quality signals per day.

**Quality gate (`src/fdp/quality.py`).** dbt tests check every row (unique keys, accepted values, no
negative amounts, no overlapping customer versions). The gate then checks the day as a whole and stores
each result in `audit.quality_results`:

| Check | Rule |
|---|---|
| freshness | the day has data |
| reconciliation | unique ids in bronze = rows in gold |
| point_in_time_join | every transaction found its customer version |
| missing_counterparty_country | at most 2% |
| volume_vs_trailing_7d | between 50% and 150% of the last 7 days |

**Orchestration (`dags/fincrime_daily.py`).** Airflow 3 TaskFlow DAG with `catchup=True` and
`max_active_runs=1`, so a backfill runs in date order (the snapshot and incremental models need yesterday
before today). Every task is idempotent, so clearing a day in the Airflow UI and re-running it is safe.

## Quick start

```bash
git clone https://github.com/tavarestn/fincrime-data-platform.git
cd fincrime-data-platform
pip install -r requirements.txt

PYTHONPATH=src python -m fdp --start 2026-12-01 --end 2026-12-14   # two-week backfill
pytest -q                                                          # 13 tests
```

The warehouse is a single file, `data/warehouse.duckdb`. Open it with the DuckDB CLI or any SQL client:

```sql
select * from gold.mart_daily_kpis;
select rule, customer_id, alert_date, evidence from gold.mart_alerts;
select * from audit.quality_results where not passed;
```

### Run it in Airflow

```bash
pip install -r requirements-airflow.txt
export AIRFLOW_HOME=$PWD/airflow_home AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
airflow dags test fincrime_daily 2026-12-01     # one business date, end to end
airflow standalone                              # or the full UI at http://localhost:8080
```

## Testing

CI runs on every push:

* unit tests for the generator (deterministic, and dirty in the ways it promises) and the ingest
  (idempotent, rejects bad schemas)
* an end-to-end test that runs seven daily cycles and checks de-duplication, the snapshot history, the
  alert rules against the planted scenarios, the stored quality results, that re-running a day changes
  nothing, and that the gate blocks a day that does not reconcile
* a second job that installs Airflow and runs the real DAG for one date

## Design choices

* **DuckDB and Parquet** keep the project runnable on a laptop, with the same layering (bronze, silver,
  gold) and the same dbt code you would point at Snowflake or Databricks by changing the profile.
* **Money is decimal**, never float: sums must reconcile to the cent.
* **The orchestrator stays thin.** The DAG only calls functions in `src/fdp`, so the same steps run from
  Airflow, the CLI and the tests.
* **Quality results are data.** Keeping every check in a table makes it possible to show an auditor
  how the pipeline behaved on any given day.

## Limitations and next steps

* The source is a generator, not a real system, and the alert rules are deliberately simple.
* Late arrivals are kept on the day they are delivered; a production setup would also restate the
  KPIs of the day they belong to.
* Next: an alert-case table with analyst outcomes, freshness SLAs with notifications, and a
  Snowflake profile to run the same models in the cloud.

## Related

* [kyc-case-dossier](https://github.com/tavarestn/kyc-case-dossier): pre-analysis dossiers for KYC reviews
* [aml-transaction-monitoring](https://github.com/tavarestn/aml-transaction-monitoring): AML rules measured with precision and recall
