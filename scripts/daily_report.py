"""Append the result of the scheduled daily run to runs/history.csv and refresh the status badge.

Used by .github/workflows/daily.yml after the pipeline has run for the previous business date:

    python scripts/daily_report.py --ds 2026-12-21 --data ./data --seconds 41
"""
from __future__ import annotations

import argparse
import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
RUNS = ROOT / "runs"
FIELDS = ["ds", "run_at_utc", "transactions", "alerts", "late_share", "missing_country_share",
          "checks_passed", "checks_total", "seconds"]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ds", required=True, type=date.fromisoformat)
    p.add_argument("--data", type=Path, default=ROOT / "data")
    p.add_argument("--seconds", type=float, default=0)
    a = p.parse_args()
    d = a.ds.isoformat()
    con = duckdb.connect(str(a.data / "warehouse.duckdb"), read_only=True)
    kpi = con.execute("select transactions, alerts, late_share, missing_country_share "
                      "from gold.mart_daily_kpis where ds = ?", [d]).fetchone() or (0, 0, 0, 0)
    passed, total = con.execute("select count(*) filter (where passed), count(*) "
                                "from audit.quality_results where ds = ?", [d]).fetchone()
    kpi = [int(kpi[0]), int(kpi[1]), round(float(kpi[2]), 4), round(float(kpi[3]), 4)]
    row = dict(zip(FIELDS, [d, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"), *kpi,
                            int(passed), int(total), round(a.seconds)]))

    RUNS.mkdir(exist_ok=True)
    hist = RUNS / "history.csv"
    rows = list(csv.DictReader(hist.open())) if hist.exists() else []
    rows = [r for r in rows if r["ds"] != d] + [{k: str(v) for k, v in row.items()}]
    rows.sort(key=lambda r: r["ds"])
    with hist.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)

    ok = total > 0 and passed == total
    (RUNS / "badge.json").write_text(json.dumps({
        "schemaVersion": 1, "label": "daily run",
        "message": f"{d} · {passed}/{total} checks", "color": "brightgreen" if ok else "red"}))
    (RUNS / "latest.json").write_text(json.dumps(row, indent=2))
    print(json.dumps(row, indent=2))


if __name__ == "__main__":
    main()
