"""Delta Lake settings shared by the streaming jobs and the small-files simulation.

Committing every 30 to 60 seconds made about 45,000 commits per table, and every tenth commit wrote a
checkpoint listing every live file: that is where most of the 19 GB backup came from. Two changes:
- a 10-minute trigger, so a table gets about 144 commits a day instead of about 2,880;
- auto-compaction, so small files are merged as they accumulate and checkpoints stay short.
Log retention is shortened from the 30-day default to 7 days, so old log files are cleaned up sooner.
"""

TRIGGER = "10 minutes"

TABLE_PROPERTIES = {
    "delta.autoOptimize.autoCompact": "true",
    "delta.logRetentionDuration": "interval 7 days",
}


def session_defaults():
    """Spark settings that give every newly created Delta table TABLE_PROPERTIES."""
    prefix = "spark.databricks.delta.properties.defaults."
    return {prefix + key.removeprefix("delta."): value for key, value in TABLE_PROPERTIES.items()}


def apply_table_properties(spark, path):
    """Set TABLE_PROPERTIES on an existing Delta table. Does nothing if the table does not exist yet."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        return False
    props = ", ".join(f"'{key}' = '{value}'" for key, value in TABLE_PROPERTIES.items())
    spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ({props})")
    return True
