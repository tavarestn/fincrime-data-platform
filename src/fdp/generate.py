"""Synthetic source system: one daily extract per business date.

Each run writes what a core-banking system would deliver for date `ds`:

* ``customers.csv``: a full daily dump of the customer table (with ``updated_at``)
* ``transactions.jsonl``: that day's transactions, one JSON object per line

The data is deliberately imperfect, the way real feeds are:

* about 1.5% of transactions are re-sent (exact duplicates of the same ``txn_id``)
* about 1% arrive late (``txn_ts`` falls on the previous day)
* about 0.5% have no ``counterparty_country``
* amounts come in BRL, USD and EUR

Known suspicious scenarios are seeded every day and written to a separate
``truth`` folder that the pipeline never reads. Tests use it to prove the
alert rules find what was planted.

Everything is deterministic for a given ``ds``, so a backfill reproduces
exactly the same files.
"""
from __future__ import annotations

import csv
import hashlib
import json
import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path

BASE_CUSTOMERS = 500
EPOCH = date(2026, 1, 1)
COUNTRIES = ["BR", "BR", "BR", "BR", "PT", "US", "AR", "DE", "ES", "GB"]
SEGMENTS = ["retail", "retail", "retail", "sme", "private"]
RISK = ["low", "low", "low", "medium", "high"]
TXN_TYPES = ["pix_in", "pix_out", "card", "transfer_out", "deposit"]
CURRENCIES = ["BRL"] * 8 + ["USD", "EUR"]
HIGH_RISK_COUNTRIES = ["KP", "IR", "MM"]


def _rng(*parts: object) -> random.Random:
    seed = hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()
    return random.Random(int(seed[:16], 16))


def _txn_id(ds: date, n: int) -> str:
    return "T" + hashlib.sha1(f"{ds}:{n}".encode()).hexdigest()[:15].upper()


@dataclass
class Customer:
    customer_id: str
    name: str
    country: str
    segment: str
    risk_rating: str
    onboarded_at: datetime
    updated_at: datetime


def customers_as_of(ds: date) -> list[Customer]:
    """Rebuild the customer table as it stood at the end of ``ds``."""
    rng = _rng("base")
    customers: dict[str, Customer] = {}
    for i in range(1, BASE_CUSTOMERS + 1):
        onboarded = datetime(2025, 1, 1) + timedelta(days=rng.randint(0, 360), hours=rng.randint(8, 18))
        customers[f"C{i:05d}"] = Customer(
            f"C{i:05d}", f"Customer {i}", rng.choice(COUNTRIES), rng.choice(SEGMENTS),
            rng.choice(RISK), onboarded, onboarded,
        )
    day = EPOCH
    next_id = BASE_CUSTOMERS + 1
    while day <= ds:
        drng = _rng("day", day)
        for _ in range(drng.randint(2, 6)):  # new customers onboard early in the day
            ts = datetime.combine(day, time(6, drng.randint(0, 59)))
            cid = f"C{next_id:05d}"
            customers[cid] = Customer(cid, f"Customer {next_id}", drng.choice(COUNTRIES),
                                      drng.choice(SEGMENTS), drng.choice(RISK), ts, ts)
            next_id += 1
        for _ in range(drng.randint(1, 4)):  # periodic reviews change the risk rating
            c = customers[drng.choice(sorted(customers))]
            new = drng.choice([r for r in ["low", "medium", "high"] if r != c.risk_rating])
            c.risk_rating = new
            c.updated_at = datetime.combine(day, time(drng.randint(9, 17), drng.randint(0, 59)))
        day += timedelta(days=1)
    return list(customers.values())


def _ts(rng: random.Random, ds: date, earliest: datetime | None = None) -> datetime:
    start = datetime.combine(ds, time(7, 0))
    if earliest and earliest > start:
        start = earliest + timedelta(minutes=1)
    end = datetime.combine(ds, time(23, 59))
    return start + timedelta(seconds=rng.randint(0, max(1, int((end - start).total_seconds()))))


def generate_day(ds: date, root: Path) -> dict[str, Path]:
    """Write the source extract for ``ds`` under ``root/landing/ds=YYYY-MM-DD``."""
    rng = _rng("txn", ds)
    customers = customers_as_of(ds)
    active = [c for c in customers if c.onboarded_at.date() <= ds]
    out = root / "landing" / f"ds={ds.isoformat()}"
    out.mkdir(parents=True, exist_ok=True)
    truth = root / "truth" / f"ds={ds.isoformat()}"
    truth.mkdir(parents=True, exist_ok=True)

    with open(out / "customers.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["customer_id", "name", "country", "segment", "risk_rating", "onboarded_at", "updated_at"])
        for c in customers:
            w.writerow([c.customer_id, c.name, c.country, c.segment, c.risk_rating,
                        c.onboarded_at.isoformat(), c.updated_at.isoformat()])

    rows: list[dict] = []
    n = 0
    for _ in range(rng.randint(1800, 2200)):
        c = rng.choice(active)
        typ = rng.choice(TXN_TYPES)
        amount = round(rng.lognormvariate(5.3, 1.1), 2)
        ts = _ts(rng, ds, c.onboarded_at)
        if rng.random() < 0.01 and c.onboarded_at.date() < ds:  # late arrival
            ts -= timedelta(days=1)
        rows.append({
            "txn_id": _txn_id(ds, n), "customer_id": c.customer_id, "txn_ts": ts.isoformat(),
            "txn_type": typ, "amount": min(amount, 4999.0), "currency": rng.choice(CURRENCIES),
            "counterparty_country": None if rng.random() < 0.005 else rng.choice(COUNTRIES),
        })
        n += 1

    # Seeded scenarios, always on long-standing customers.
    veterans = sorted((c for c in active if c.onboarded_at.date() < EPOCH), key=lambda c: c.customer_id)
    picks = rng.sample(veterans, 4)
    scenarios = []
    for c in picks[:2]:  # structuring: several deposits just under R$10,000
        for _ in range(rng.randint(3, 4)):
            rows.append({"txn_id": _txn_id(ds, n), "customer_id": c.customer_id,
                         "txn_ts": _ts(rng, ds).isoformat(), "txn_type": "deposit",
                         "amount": round(rng.uniform(9000, 9900), 2), "currency": "BRL",
                         "counterparty_country": "BR"})
            n += 1
        scenarios.append(("STRUCTURING", c.customer_id))
    for c in picks[2:]:  # transfer to a high-risk jurisdiction
        rows.append({"txn_id": _txn_id(ds, n), "customer_id": c.customer_id,
                     "txn_ts": _ts(rng, ds).isoformat(), "txn_type": "transfer_out",
                     "amount": round(rng.uniform(6000, 20000), 2), "currency": "BRL",
                     "counterparty_country": rng.choice(HIGH_RISK_COUNTRIES)})
        n += 1
        scenarios.append(("HIGH_RISK_CORRIDOR", c.customer_id))

    dupes = [dict(r) for r in rng.sample(rows, int(len(rows) * 0.015))]  # re-sent records
    rows.extend(dupes)
    rng.shuffle(rows)

    with open(out / "transactions.jsonl", "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    with open(truth / "scenarios.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["rule", "customer_id"])
        w.writerows(scenarios)
    return {"customers": out / "customers.csv", "transactions": out / "transactions.jsonl",
            "truth": truth / "scenarios.csv"}
