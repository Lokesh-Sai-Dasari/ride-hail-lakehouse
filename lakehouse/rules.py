"""Data-quality rules for the silver table. A row is set aside under the first rule it breaks."""
from pyspark.sql import functions as F

def rules():
    """Built on demand: Spark columns can only be created once a session is running."""
    return [
        ("missing_zone", F.col("PULocationID").isNull() | F.col("DOLocationID").isNull()),
        ("missing_time_or_distance", F.col("trip_time").isNull() | F.col("trip_miles").isNull()),
        ("wrong_month", F.date_format("pickup_datetime", "yyyy-MM") != F.col("source_month")),
        ("ends_before_start", F.col("dropoff_datetime") <= F.col("pickup_datetime")),
        ("under_one_minute", F.col("trip_time") < 60),
        ("over_five_hours", F.col("trip_time") > 5 * 3600),
        ("no_distance", F.col("trip_miles") <= 0),
        ("faster_than_80_mph", F.col("trip_miles") / (F.col("trip_time") / 3600) > 80),
    ]


def tag(df):
    """Add `broken_rule`: the first rule the row breaks, or null for a good row."""
    expr = None
    for name, bad in rules():
        bad = F.coalesce(bad, F.lit(False))
        expr = F.when(bad, name) if expr is None else expr.when(bad, name)
    return df.withColumn("broken_rule", expr)
