"""
Tests for the valid/quarantine split in
notebooks/silver/01_silver_transformations.py.

The notebook is a Databricks notebook (depends on the injected `spark`
global and reads/writes Unity Catalog tables directly), so it can't be
imported as-is. This test reproduces the exact valid_condition /
quarantine_reason logic from the notebook against an in-memory
DataFrame instead.
"""
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType

QUARANTINE_INPUT_SCHEMA = StructType([
    StructField("label", StringType(), True),
    StructField("request_id", StringType(), True),
    StructField("created_ts", TimestampType(), True),
    StructField("resolution_hours", DoubleType(), True),
])


def split_valid_and_quarantine(df):
    """Mirrors the valid/quarantine split in 01_silver_transformations.py."""
    valid_condition = (
        F.col("request_id").isNotNull()
        & F.col("created_ts").isNotNull()
        & (
            F.col("resolution_hours").isNull()
            | (F.col("resolution_hours") >= 0)
        )
    )

    valid_df = df.filter(valid_condition)

    quarantine_df = (
        df
        .filter(~valid_condition)
        .withColumn(
            "quarantine_reason",
            F.when(
                F.col("request_id").isNull(),
                "Missing request ID"
            )
            .when(
                F.col("created_ts").isNull(),
                "Invalid created timestamp"
            )
            .when(
                F.col("resolution_hours") < 0,
                "Negative resolution time"
            )
            .otherwise("Unknown validation failure")
        )
    )

    return valid_df, quarantine_df


def test_row_with_missing_request_id_is_quarantined(spark):
    df = spark.createDataFrame(
        [("missing_id", None, datetime(2026, 1, 1), 5.0)],
        QUARANTINE_INPUT_SCHEMA
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)

    assert valid_df.count() == 0
    quarantined = quarantine_df.collect()
    assert len(quarantined) == 1
    assert quarantined[0]["quarantine_reason"] == "Missing request ID"


def test_row_with_missing_created_timestamp_is_quarantined(spark):
    df = spark.createDataFrame(
        [("missing_created_ts", "R1", None, 5.0)],
        QUARANTINE_INPUT_SCHEMA
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)

    assert valid_df.count() == 0
    quarantined = quarantine_df.collect()
    assert len(quarantined) == 1
    assert quarantined[0]["quarantine_reason"] == "Invalid created timestamp"


def test_row_with_negative_resolution_time_is_quarantined(spark):
    df = spark.createDataFrame(
        [("negative_resolution", "R1", datetime(2026, 1, 1), -3.5)],
        QUARANTINE_INPUT_SCHEMA
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)

    assert valid_df.count() == 0
    quarantined = quarantine_df.collect()
    assert len(quarantined) == 1
    assert quarantined[0]["quarantine_reason"] == "Negative resolution time"


def test_valid_closed_row_is_not_quarantined(spark):
    df = spark.createDataFrame(
        [("valid_closed", "R1", datetime(2026, 1, 1), 12.0)],
        QUARANTINE_INPUT_SCHEMA
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)

    assert quarantine_df.count() == 0
    assert valid_df.count() == 1
    assert valid_df.collect()[0]["label"] == "valid_closed"


def test_valid_still_open_row_with_null_resolution_hours_is_not_quarantined(spark):
    # A still-open request has no resolution_hours yet; valid_condition
    # explicitly allows a null resolution_hours through.
    df = spark.createDataFrame(
        [("valid_open", "R1", datetime(2026, 1, 1), None)],
        QUARANTINE_INPUT_SCHEMA
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)

    assert quarantine_df.count() == 0
    assert valid_df.count() == 1
    assert valid_df.collect()[0]["label"] == "valid_open"


def test_missing_id_takes_precedence_when_both_id_and_created_ts_are_missing(spark):
    # When multiple failure conditions apply at once, the notebook's
    # when-chain checks request_id first, so that reason should win.
    df = spark.createDataFrame(
        [("missing_both", None, None, 5.0)],
        QUARANTINE_INPUT_SCHEMA
    )

    _, quarantine_df = split_valid_and_quarantine(df)

    assert quarantine_df.collect()[0]["quarantine_reason"] == "Missing request ID"


def test_every_input_row_lands_in_exactly_one_output(spark):
    df = spark.createDataFrame(
        [
            ("valid_closed", "R1", datetime(2026, 1, 1), 12.0),
            ("valid_open", "R2", datetime(2026, 1, 1), None),
            ("missing_id", None, datetime(2026, 1, 1), 5.0),
            ("missing_created_ts", "R3", None, 5.0),
            ("negative_resolution", "R4", datetime(2026, 1, 1), -1.0),
        ],
        QUARANTINE_INPUT_SCHEMA
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)

    assert valid_df.count() + quarantine_df.count() == df.count()
    assert valid_df.count() == 2
    assert quarantine_df.count() == 3
