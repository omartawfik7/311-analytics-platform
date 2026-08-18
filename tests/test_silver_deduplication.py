"""
Tests for the deduplication logic in
notebooks/silver/01_silver_transformations.py.

The notebook is a Databricks notebook (depends on the injected `spark`
global and reads/writes Unity Catalog tables directly), so it can't be
imported as-is. This test reproduces the exact dedupe_window logic from
the notebook against an in-memory DataFrame instead.
"""
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.window import Window

DEDUPE_INPUT_SCHEMA = StructType([
    StructField("request_id", StringType(), True),
    StructField("resolution_updated_ts", TimestampType(), True),
    StructField("closed_ts", TimestampType(), True),
    StructField("_ingested_at", TimestampType(), True),
    StructField("label", StringType(), True),
])


def deduplicate(df):
    """Mirrors the dedupe_window block in 01_silver_transformations.py."""
    dedupe_window = (
        Window
        .partitionBy("request_id")
        .orderBy(
            F.col("resolution_updated_ts").desc_nulls_last(),
            F.col("closed_ts").desc_nulls_last(),
            F.col("_ingested_at").desc()
        )
    )

    return (
        df
        .withColumn("_row_number", F.row_number().over(dedupe_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def test_keeps_row_with_latest_resolution_updated_ts(spark):
    t0 = datetime(2026, 1, 1)
    rows = [
        ("R1", t0, None, t0, "stale"),
        ("R1", t0 + timedelta(days=2), None, t0, "latest"),
        ("R1", t0 + timedelta(days=1), None, t0, "middle"),
    ]
    df = spark.createDataFrame(rows, DEDUPE_INPUT_SCHEMA)

    result = deduplicate(df).collect()

    assert len(result) == 1
    assert result[0]["label"] == "latest"


def test_falls_back_to_closed_ts_when_resolution_updated_ts_ties(spark):
    t0 = datetime(2026, 1, 1)
    rows = [
        ("R1", None, t0, t0, "earlier_close"),
        ("R1", None, t0 + timedelta(days=1), t0, "later_close"),
    ]
    df = spark.createDataFrame(rows, DEDUPE_INPUT_SCHEMA)

    result = deduplicate(df).collect()

    assert len(result) == 1
    assert result[0]["label"] == "later_close"


def test_falls_back_to_ingested_at_when_both_timestamps_are_null(spark):
    t0 = datetime(2026, 1, 1)
    rows = [
        ("R1", None, None, t0, "ingested_first"),
        ("R1", None, None, t0 + timedelta(hours=5), "ingested_later"),
    ]
    df = spark.createDataFrame(rows, DEDUPE_INPUT_SCHEMA)

    result = deduplicate(df).collect()

    assert len(result) == 1
    assert result[0]["label"] == "ingested_later"


def test_one_row_per_request_id_across_multiple_ids(spark):
    t0 = datetime(2026, 1, 1)
    rows = [
        ("R1", t0, None, t0, "r1_a"),
        ("R1", t0 + timedelta(days=1), None, t0, "r1_b"),
        ("R2", None, None, t0, "r2_only"),
        ("R3", t0, None, t0, "r3_a"),
        ("R3", t0, None, t0, "r3_b"),
    ]
    df = spark.createDataFrame(rows, DEDUPE_INPUT_SCHEMA)

    result = deduplicate(df)

    request_ids = [r["request_id"] for r in result.collect()]
    assert sorted(request_ids) == ["R1", "R2", "R3"]
    assert len(request_ids) == len(set(request_ids))
