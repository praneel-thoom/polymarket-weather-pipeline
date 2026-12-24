"""Small data quality checks shared by tests and, later, the pipeline."""
import pandas as pd

# Median hourly 10 m wind over May 23 to Aug 17 2026 was 2.2 to 2.8 m/s per city in Open-Meteo data,
# while the old km/h backfill had medians of 7.9 to 10.3. A batch median above 6 is almost certainly km/h.
WIND_MEDIAN_LIMIT_MS = 6.0


def duplicate_keys(df, keys, value_columns=None):
    """Return one row per duplicated key: how many copies it has and whether the copies disagree."""
    value_columns = value_columns or [c for c in df.columns if c not in keys]
    grouped = df.groupby(keys, dropna=False)
    copies = grouped.size().rename("copies")
    distinct = grouped[value_columns].nunique(dropna=False).max(axis=1).rename("distinct_values")
    out = pd.concat([copies, distinct], axis=1).reset_index()
    out = out[out["copies"] > 1].copy()
    out["conflicting"] = out["distinct_values"] > 1
    return out.drop(columns="distinct_values").reset_index(drop=True)


def wind_unit_suspect(df, wind_col, batch_col, limit=WIND_MEDIAN_LIMIT_MS):
    """Flag whole batches whose median wind is implausible for m/s.

    Batches, not rows: a single hurricane-force reading in m/s is real. Use batches spanning days
    (a fetch or a load). The main protection is still checking the units the API reports.
    """
    stats = df.groupby(batch_col)[wind_col].agg(rows="size", median="median").reset_index()
    stats["suspect"] = stats["median"] > limit
    return stats
