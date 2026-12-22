"""Land a day's source extract in the bronze layer as Parquet.

Bronze keeps every record as delivered (duplicates included) and adds lineage
columns. Each entity is written to ``lake/bronze/<entity>/ds=YYYY-MM-DD/`` and
the partition is replaced as a whole, so re-running a day is idempotent: the
second run gives the same rows, not twice as many.
"""
from __future__ import annotations

import hashlib
import json
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

TXN_COLUMNS = ["txn_id", "customer_id", "txn_ts", "txn_type", "amount", "currency", "counterparty_country"]
CUSTOMER_COLUMNS = ["customer_id", "name", "country", "segment", "risk_rating", "onboarded_at", "updated_at"]


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_partition(df: pd.DataFrame, root: Path, entity: str, ds: date) -> Path:
    part = root / "lake" / "bronze" / entity / f"ds={ds.isoformat()}"
    if part.exists():
        shutil.rmtree(part)  # replace the whole partition: idempotent re-runs
    part.mkdir(parents=True)
    path = part / "part-0000.parquet"
    df.to_parquet(path, index=False)
    return path


def ingest_day(ds: date, root: Path) -> dict:
    """Read ``landing/ds=...`` and write bronze Parquet plus a manifest."""
    landing = root / "landing" / f"ds={ds.isoformat()}"
    if not landing.exists():
        raise FileNotFoundError(f"No source extract for {ds}: {landing}")
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    manifest = {"ds": ds.isoformat(), "ingested_at": ingested_at, "entities": {}}

    txn_file = landing / "transactions.jsonl"
    txn = pd.read_json(txn_file, lines=True, dtype={"counterparty_country": "string"})
    missing = set(TXN_COLUMNS) - set(txn.columns)
    if missing:
        raise ValueError(f"transactions extract is missing columns: {sorted(missing)}")
    txn = txn[TXN_COLUMNS].astype({"txn_id": "string", "customer_id": "string", "txn_ts": "string",
                                   "txn_type": "string", "amount": "float64", "currency": "string"})
    txn["_source_file"] = txn_file.name
    txn["_ingested_at"] = ingested_at
    _write_partition(txn, root, "transactions", ds)
    manifest["entities"]["transactions"] = {"rows": len(txn), "sha256": _sha256(txn_file)}

    cust_file = landing / "customers.csv"
    cust = pd.read_csv(cust_file, dtype=str)
    missing = set(CUSTOMER_COLUMNS) - set(cust.columns)
    if missing:
        raise ValueError(f"customers extract is missing columns: {sorted(missing)}")
    cust = cust[CUSTOMER_COLUMNS]
    cust["_source_file"] = cust_file.name
    cust["_ingested_at"] = ingested_at
    _write_partition(cust, root, "customers", ds)
    manifest["entities"]["customers"] = {"rows": len(cust), "sha256": _sha256(cust_file)}

    mdir = root / "lake" / "_manifests"
    mdir.mkdir(parents=True, exist_ok=True)
    (mdir / f"{ds.isoformat()}.json").write_text(json.dumps(manifest, indent=2))
    return manifest
