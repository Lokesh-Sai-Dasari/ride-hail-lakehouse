"""Bronze -> silver -> gold on Delta tables, one month at a time.

Every month is written with `replaceWhere`, so loading the same month twice leaves one copy of it.
"""
import os

import requests
from pyspark.sql import SparkSession, functions as F

from .rules import tag
from .zones import AIRPORTS, TOLL_ZONES

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_{}.parquet"
COLUMNS = {
    "hvfhs_license_num": "string", "pickup_datetime": "timestamp", "dropoff_datetime": "timestamp",
    "PULocationID": "int", "DOLocationID": "int", "trip_miles": "double", "trip_time": "long",
    "base_passenger_fare": "double", "driver_pay": "double", "cbd_congestion_fee": "double",
}


def spark_session(cores="*", memory="24g"):
    from delta import configure_spark_with_delta_pip
    b = (SparkSession.builder.master(f"local[{cores}]").appName("ride-hail-lakehouse")
         .config("spark.driver.memory", memory)
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "64")
         .config("spark.ui.enabled", "false"))
    s = configure_spark_with_delta_pip(b).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def download(month, folder):
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{month}.parquet")
    with requests.get(URL.format(month), stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(path + ".part", "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    os.replace(path + ".part", path)
    return path


def conform(df, month):
    """Same columns and types for every month: the city changed types over time and added the toll column in 2025."""
    return df.select(*[(F.col(c) if c in df.columns else F.lit(None)).cast(t).alias(c)
                       for c, t in COLUMNS.items()]).withColumn("source_month", F.lit(month))


def write_month(df, path, month):
    (df.write.format("delta").mode("overwrite").option("replaceWhere", f"source_month = '{month}'")
     .partitionBy("source_month").save(path))


def add_places(df):
    pu, do = F.col("PULocationID"), F.col("DOLocationID")
    manhattan = F.col("pu_borough") == "Manhattan"
    return df.withColumn("place", F.when(pu.isin(TOLL_ZONES) & do.isin(TOLL_ZONES), "toll_zone")
                         .when(manhattan | (F.col("do_borough") == "Manhattan") | pu.isin(AIRPORTS) | do.isin(AIRPORTS), "mixed")
                         .otherwise("outside"))


def load_month(spark, raw_path, month, lake, zones, limit=None):
    df = spark.read.parquet(raw_path)
    if limit:
        df = df.limit(limit)
    write_month(conform(df, month), f"{lake}/bronze", month)
    bronze = spark.read.format("delta").load(f"{lake}/bronze").where(F.col("source_month") == month)
    tagged = tag(bronze)
    good = tagged.where("broken_rule is null").drop("broken_rule")
    pu = zones.select(F.col("LocationID").alias("PULocationID"), F.col("Borough").alias("pu_borough"))
    do = zones.select(F.col("LocationID").alias("DOLocationID"), F.col("Borough").alias("do_borough"))
    good = add_places(good.join(F.broadcast(pu), "PULocationID", "left").join(F.broadcast(do), "DOLocationID", "left"))
    good = good.withColumn("day", F.to_date("pickup_datetime")).withColumn("hour", F.hour("pickup_datetime"))
    write_month(good, f"{lake}/silver", month)
    write_month(tagged.where("broken_rule is not null"), f"{lake}/quarantine", month)
    return counts(spark, lake, month)


def counts(spark, lake, month):
    def n(t):
        return spark.read.format("delta").load(f"{lake}/{t}").where(F.col("source_month") == month).count()
    return {"month": month, "bronze": n("bronze"), "silver": n("silver"), "quarantine": n("quarantine")}


def build_gold(spark, lake):
    """One row per day, place and time of day. Speed later = total miles / total hours, so long trips count for more."""
    s = spark.read.format("delta").load(f"{lake}/silver")
    g = (s.withColumn("peak", F.col("hour").between(9, 20) | (F.col("hour").between(5, 8) & (F.dayofweek("day").between(2, 6))))
         .groupBy("day", "place", "peak")
         .agg(F.count("*").alias("trips"), F.sum("trip_miles").alias("miles"),
              (F.sum("trip_time") / 3600).alias("hours"), F.sum("base_passenger_fare").alias("fares")))
    g.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{lake}/gold_daily")
    return spark.read.format("delta").load(f"{lake}/gold_daily")


def check_zone_list(spark, lake):
    """Share of trips that paid the toll fee, by place, after it began."""
    s = spark.read.format("delta").load(f"{lake}/silver").where("day >= '2025-01-06'")
    return {r["place"]: r["paid"] for r in
            s.groupBy("place").agg(F.avg((F.coalesce("cbd_congestion_fee", F.lit(0.0)) > 0).cast("double")).alias("paid")).collect()}
