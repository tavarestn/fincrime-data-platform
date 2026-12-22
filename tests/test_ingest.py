from datetime import date

import pandas as pd
import pytest

from fdp.generate import generate_day
from fdp.ingest import ingest_day

DS = date(2026, 12, 3)


def _bronze_rows(root):
    return len(pd.read_parquet(root / "lake" / "bronze" / "transactions" / f"ds={DS}"))


def test_reingesting_a_day_replaces_the_partition(tmp_path):
    generate_day(DS, tmp_path)
    first = ingest_day(DS, tmp_path)
    second = ingest_day(DS, tmp_path)
    assert first["entities"]["transactions"]["rows"] == second["entities"]["transactions"]["rows"]
    assert _bronze_rows(tmp_path) == first["entities"]["transactions"]["rows"]


def test_missing_column_is_rejected(tmp_path):
    files = generate_day(DS, tmp_path)
    lines = files["transactions"].read_text().replace('"currency"', '"ccy"')
    files["transactions"].write_text(lines)
    with pytest.raises(ValueError, match="currency"):
        ingest_day(DS, tmp_path)


def test_missing_extract_is_reported(tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest_day(DS, tmp_path)
