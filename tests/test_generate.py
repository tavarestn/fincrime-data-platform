import json
from datetime import date

from fdp.generate import generate_day


def test_extract_is_deterministic(tmp_path):
    a = generate_day(date(2026, 12, 2), tmp_path / "a")
    b = generate_day(date(2026, 12, 2), tmp_path / "b")
    for key in ("customers", "transactions", "truth"):
        assert a[key].read_bytes() == b[key].read_bytes()


def test_extract_contains_the_dirt_we_promise(tmp_path):
    files = generate_day(date(2026, 12, 2), tmp_path)
    rows = [json.loads(line) for line in files["transactions"].read_text().splitlines()]
    ids = [r["txn_id"] for r in rows]
    assert len(ids) - len(set(ids)) > 10, "expected re-sent duplicates"
    assert any(r["txn_ts"].startswith("2026-12-01") for r in rows), "expected late arrivals"
    assert any(r["counterparty_country"] is None for r in rows), "expected missing countries"
    assert {r["currency"] for r in rows} == {"BRL", "USD", "EUR"}
