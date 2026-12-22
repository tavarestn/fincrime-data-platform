import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fdp import pipeline  # noqa: E402

START, END = date(2026, 12, 1), date(2026, 12, 7)


@pytest.fixture(scope="session")
def built(tmp_path_factory):
    """Run the full pipeline for a week once and share the result across tests."""
    root = tmp_path_factory.mktemp("data")
    pipeline.backfill(START, END, root)
    return root
