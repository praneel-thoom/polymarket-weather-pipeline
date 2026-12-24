"""Compare two folders of mart parquet files by content, not bytes.

    python scripts/compare_marts.py COMMITTED_DIR REBUILT_DIR

Fails if a file is missing on either side, or if the schemas, row counts or rows differ.
Used in CI to check that the committed marts match what `make build` produces.
"""
import sys
from pathlib import Path

import duckdb


def compare(committed, rebuilt):
    con = duckdb.connect()
    problems = []
    names = sorted({p.name for d in (committed, rebuilt) for p in Path(d).glob("*.parquet")})
    for name in names:
        a, b = Path(committed) / name, Path(rebuilt) / name
        if not a.exists() or not b.exists():
            problems.append(f"{name}: only in {'rebuilt' if not a.exists() else 'committed'}")
            continue
        schema_a = con.execute(f"DESCRIBE SELECT * FROM '{a}'").fetchall()
        schema_b = con.execute(f"DESCRIBE SELECT * FROM '{b}'").fetchall()
        if schema_a != schema_b:
            problems.append(f"{name}: schema differs\n  committed {schema_a}\n  rebuilt   {schema_b}")
            continue
        rows_a = con.execute(f"SELECT count(*) FROM '{a}'").fetchone()[0]
        rows_b = con.execute(f"SELECT count(*) FROM '{b}'").fetchone()[0]
        only_a = con.execute(f"SELECT count(*) FROM (SELECT * FROM '{a}' EXCEPT ALL SELECT * FROM '{b}')").fetchone()[0]
        only_b = con.execute(f"SELECT count(*) FROM (SELECT * FROM '{b}' EXCEPT ALL SELECT * FROM '{a}')").fetchone()[0]
        status = "same" if rows_a == rows_b and only_a == only_b == 0 else "DIFFERENT"
        print(f"{name}: {status} (committed {rows_a} rows, rebuilt {rows_b}, "
              f"{only_a} only committed, {only_b} only rebuilt)")
        if status != "same":
            problems.append(f"{name}: content differs")
    return problems


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    issues = compare(sys.argv[1], sys.argv[2])
    if issues:
        print("\n".join(issues))
        raise SystemExit("Committed marts do not match the rebuild. Run `make build` and commit data/marts.")
    print("Committed marts match the rebuild.")
