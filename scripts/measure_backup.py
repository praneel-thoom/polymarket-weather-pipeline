"""Measure the Delta tables in ~/polymarket-local-backup and write docs/backup_delta_stats.json.

Read-only: it only lists directories and reads file sizes (os.walk, os.stat); it opens nothing in the
backup and writes only the JSON file in this repo. Sizes and counts only, no data.

    .venv/bin/python scripts/measure_backup.py
"""
import json
import os
import re
from pathlib import Path

BACKUP = Path.home() / "polymarket-local-backup"
OUT = Path(__file__).resolve().parent.parent / "docs" / "backup_delta_stats.json"
COMMIT = re.compile(r"^(\d{20})\.json$")
CHECKPOINT = re.compile(r"^\d{20}\.checkpoint(\.\d+\.\d+)?\.parquet$")


def table_stats(table):
    log = table / "_delta_log"
    commits, versions, cp_files, cp_bytes, log_bytes = 0, [], 0, 0, 0
    for entry in os.scandir(log):
        size = entry.stat().st_size
        log_bytes += size
        if m := COMMIT.match(entry.name):
            commits += 1
            versions.append(int(m[1]))
        elif CHECKPOINT.match(entry.name):
            cp_files += 1
            cp_bytes += size
    data_files, data_bytes = 0, 0
    for root, dirs, files in os.walk(table):
        dirs[:] = [d for d in dirs if d != "_delta_log"]
        for f in files:
            if f.endswith(".parquet"):
                data_files += 1
                data_bytes += os.stat(os.path.join(root, f)).st_size
    return {"latest_version": max(versions), "commit_files_kept": commits, "checkpoint_files": cp_files,
            "checkpoint_bytes": cp_bytes, "delta_log_bytes": log_bytes, "data_files": data_files,
            "data_bytes": data_bytes}


def main():
    total = sum(os.stat(os.path.join(r, f)).st_size for r, _, fs in os.walk(BACKUP) for f in fs)
    tables = {str(p.parent.relative_to(BACKUP)): table_stats(p.parent) for p in sorted(BACKUP.glob("*/*/_delta_log"))}
    cp = sum(t["checkpoint_bytes"] for t in tables.values())
    out = {"source": "~/polymarket-local-backup (read-only; sizes and counts only)", "total_bytes": total,
           "checkpoint_bytes_all_tables": cp, "checkpoint_share_of_total": round(cp / total, 4), "tables": tables}
    OUT.write_text(json.dumps(out, indent=1) + "\n")
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
