"""Export bronze/polymarket_events from the Delta backup (read-only, via delta_scan) to one parquet file
and verify the copy row for row. Bronze weather is not exported: its live rows are Tomorrow.io data."""
import os

import duckdb

BACKUP = os.path.expanduser("~/polymarket-local-backup")
OUT = os.path.expanduser("~/polymarket-bronze-export")

con = duckdb.connect()
con.execute("LOAD delta; SET TimeZone='UTC'")
os.makedirs(OUT, exist_ok=True)
src = f"delta_scan('{BACKUP}/bronze/polymarket_events')"
dest = f"{OUT}/bronze_polymarket_events.parquet"
if os.path.exists(dest):
    raise SystemExit(f"Refusing to overwrite existing file: {dest}")
con.execute(f"COPY (SELECT * FROM {src} ORDER BY event_time) TO '{dest}' (FORMAT parquet, COMPRESSION zstd)")
rows_src = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
rows_out = con.execute(f"SELECT count(*) FROM read_parquet('{dest}')").fetchone()[0]
diff = sum(con.execute(f"SELECT count(*) FROM (SELECT * FROM {a} EXCEPT ALL SELECT * FROM {b})").fetchone()[0]
           for a, b in [(src, f"read_parquet('{dest}')"), (f"read_parquet('{dest}')", src)])
print(f"bronze/polymarket_events: delta_scan rows={rows_src:,} export rows={rows_out:,} multiset_diff_rows={diff}")
if rows_src != rows_out or diff:
    raise SystemExit("Export does not match the source")
