"""Fail if any data file git would commit contains Tomorrow.io data.

Only data files are checked (parquet, csv, json, jsonl), so the README note and the
inactive Spark code that mention Tomorrow.io fields do not trip it. It matches field names,
not text, because data/sample/manifest.json records in words why the Tomorrow.io samples were removed."""
import json
import subprocess
from pathlib import Path

import pyarrow.parquet as pq
import pytest

REPO = Path(__file__).resolve().parent.parent
DATA_SUFFIXES = {".parquet", ".csv", ".json", ".jsonl"}
# Fields that only the Tomorrow.io feed produced in this project.
TOMORROW_FIELDS = {"weatherCode", "precipitationProbability", "windDirection"}


def committable_data_files():
    out = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                         cwd=REPO, check=True, capture_output=True, text=True).stdout
    files = [REPO / line for line in out.splitlines()]
    return [f for f in files if f.suffix in DATA_SUFFIXES and f.exists()]


def field_names(path):
    if path.suffix == ".parquet":
        return set(pq.read_schema(path).names)
    text = path.read_text(errors="replace")
    if path.suffix == ".csv":
        return set(text.splitlines()[0].split(",")) if text else set()
    if path.suffix == ".jsonl":
        return {k for line in text.splitlines() if line.strip() for k in json.loads(line)}
    keys = set()

    def walk(node):
        if isinstance(node, dict):
            keys.update(node)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(json.loads(text))
    return keys


def test_there_are_data_files_to_check():
    assert committable_data_files()


@pytest.mark.parametrize("path", committable_data_files(), ids=lambda p: str(p.relative_to(REPO)))
def test_no_tomorrow_io_data(path):
    assert not (field_names(path) & TOMORROW_FIELDS), f"{path} has Tomorrow.io fields"
