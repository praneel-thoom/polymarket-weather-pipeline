"""The pre-registered Phase 4 inputs and results must not change (analysis/frozen_inputs.sha256)."""
import hashlib
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
MANIFEST = REPO / "analysis" / "frozen_inputs.sha256"
GITIGNORED = {"data/reference/trades.parquet"}


def entries():
    rows = []
    for line in MANIFEST.read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            digest, path = line.split(maxsplit=1)
            rows.append((digest, path.strip()))
    return rows


def test_manifest_lists_the_pre_registered_files():
    paths = {p for _, p in entries()}
    assert {"analysis/METHOD.md", "analysis/market_rules.csv", "data/reference/nhc_raw_2025.json",
            "analysis/results/summary.csv"} <= paths


@pytest.mark.parametrize("digest,path", entries(), ids=[p for _, p in entries()])
def test_frozen_file_is_unchanged(digest, path):
    file = REPO / path
    if path in GITIGNORED and not file.exists():
        pytest.skip(f"{path} is gitignored and not present")
    assert hashlib.sha256(file.read_bytes()).hexdigest() == digest, f"{path} changed: Phase 4 inputs are frozen"
