import datetime as dt

import pytest
from lakehouse import pipeline as p

T = dt.datetime(2024, 1, 10, 9, 0)


def raw(spark, path, rows):
    cols = ["pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID", "trip_miles", "trip_time"]
    spark.createDataFrame(rows, cols).write.mode("overwrite").parquet(path)


def trip(minutes=10, miles=2.0, pu=161, do=162, start=T):
    return (start, start + dt.timedelta(minutes=minutes), pu, do, miles, minutes * 60)


@pytest.fixture
def zones(spark):
    return spark.createDataFrame([(161, "Manhattan"), (162, "Manhattan"), (41, "Manhattan"), (7, "Queens"), (132, "Queens")], ["LocationID", "Borough"])


def test_good_rows_load_and_bad_rows_are_set_aside(spark, zones, tmp_path):
    raw(spark, str(tmp_path / "raw"), [trip(), trip(pu=7, do=7), trip(pu=7, do=132), trip(pu=41, do=7),
                                     trip(miles=0.0), trip(minutes=2, miles=50.0), trip(start=dt.datetime(2024, 2, 1))])
    c = p.load_month(spark, str(tmp_path / "raw"), "2024-01", str(tmp_path / "lake"), zones)
    assert (c["bronze"], c["silver"], c["quarantine"]) == (7, 4, 3)
    q = spark.read.format("delta").load(str(tmp_path / "lake/quarantine")).select("broken_rule").toPandas()["broken_rule"]
    assert sorted(q) == ["faster_than_80_mph", "no_distance", "wrong_month"]
    places = spark.read.format("delta").load(str(tmp_path / "lake/silver")).select("place").toPandas()["place"]
    assert sorted(places) == ["mixed", "mixed", "outside", "toll_zone"]


def test_loading_a_month_twice_does_not_double_it(spark, zones, tmp_path):
    raw(spark, str(tmp_path / "raw"), [trip(), trip(miles=0.0)])
    lake = str(tmp_path / "lake")
    first = p.load_month(spark, str(tmp_path / "raw"), "2024-01", lake, zones)
    assert p.load_month(spark, str(tmp_path / "raw"), "2024-01", lake, zones) == first
    assert first["bronze"] == 2


def test_a_month_without_the_toll_column_still_loads(spark, zones, tmp_path):
    raw(spark, str(tmp_path / "raw"), [trip()])
    p.load_month(spark, str(tmp_path / "raw"), "2024-01", str(tmp_path / "lake"), zones)
    assert "cbd_congestion_fee" in spark.read.format("delta").load(str(tmp_path / "lake/silver")).columns
