import duckdb, os
con = duckdb.connect(); con.execute("LOAD delta; SET TimeZone='UTC'")
B="/Users/praneelt/polymarket-local-backup"; OUT=os.path.expanduser("~/polymarket-bronze-export")
for t in ["polymarket_events", "weather_forecasts"]:
    src = f"delta_scan('{B}/bronze/{t}')"; f = f"{OUT}/bronze_{t}.parquet"
    con.execute(f"COPY (SELECT * FROM {src} ORDER BY event_time) TO '{f}' (FORMAT parquet, COMPRESSION zstd)")
    a = con.execute(f"SELECT count(*), sum(hash(COLUMNS(*))) FROM {src}").fetchall()
    b = con.execute(f"SELECT count(*), sum(hash(COLUMNS(*))) FROM read_parquet('{f}')").fetchall()
    diff = con.execute(f"SELECT count(*) FROM (SELECT * FROM {src} EXCEPT ALL SELECT * FROM read_parquet('{f}'))").fetchone()[0] + \
           con.execute(f"SELECT count(*) FROM (SELECT * FROM read_parquet('{f}') EXCEPT ALL SELECT * FROM {src})").fetchone()[0]
    print(f"bronze/{t}: delta_scan rows={a[0][0]:,} export rows={b[0][0]:,} match={a[0][0]==b[0][0]} multiset_diff_rows={diff} size={os.path.getsize(f)/1e6:.2f} MB")
