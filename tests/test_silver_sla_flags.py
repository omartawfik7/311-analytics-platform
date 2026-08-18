"""
Tests for the SLA flag logic in
notebooks/silver/01_silver_transformations.py.

The notebook is a Databricks notebook (depends on the injected `spark`
global and reads/writes Unity Catalog tables directly), so it can't be
imported as-is. This test reproduces the exact sla_available_flag /
sla_met_flag / overdue_open_flag logic from the notebook against an
in-memory DataFrame instead.

overdue_open_flag depends on F.current_timestamp(), so due_ts values are
built relative to "now" at test run time rather than hardcoded dates.
"""
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType

SLA_INPUT_SCHEMA = StructType([
    StructField("label", StringType(), True),
    StructField("due_ts", TimestampType(), True),
    StructField("closed_ts", TimestampType(), True),
    StructField("open_flag", IntegerType(), True),
])


def add_sla_flags(df):
    """Mirrors the SLA-flag block in 01_silver_transformations.py."""
    return (
        df
        .withColumn(
            "sla_available_flag",
            F.when(F.col("due_ts").isNotNull(), 1).otherwise(0)
        )
        .withColumn(
            "sla_met_flag",
            F.when(
                F.col("due_ts").isNull(),
                F.lit(None).cast("integer")
            )
            .when(
                F.col("closed_ts").isNotNull()
                & (F.col("closed_ts") <= F.col("due_ts")),
                1
            )
            .when(
                F.col("closed_ts").isNotNull()
                & (F.col("closed_ts") > F.col("due_ts")),
                0
            )
            .otherwise(F.lit(None).cast("integer"))
        )
        .withColumn(
            "overdue_open_flag",
            F.when(
                (F.col("open_flag") == 1)
                & F.col("due_ts").isNotNull()
                & (F.current_timestamp() > F.col("due_ts")),
                1
            ).otherwise(0)
        )
    )


def test_no_due_date_means_sla_not_available(spark):
    df = spark.createDataFrame(
        [("no_due_date", None, None, 0)],
        SLA_INPUT_SCHEMA
    )

    row = add_sla_flags(df).collect()[0]

    assert row["sla_available_flag"] == 0
    assert row["sla_met_flag"] is None
    assert row["overdue_open_flag"] == 0


def test_closed_before_due_date_means_sla_met(spark):
    now = datetime.now()
    due = now + timedelta(days=1)
    closed = now
    df = spark.createDataFrame(
        [("met", due, closed, 0)],
        SLA_INPUT_SCHEMA
    )

    row = add_sla_flags(df).collect()[0]

    assert row["sla_available_flag"] == 1
    assert row["sla_met_flag"] == 1
    assert row["overdue_open_flag"] == 0


def test_closed_after_due_date_means_sla_missed(spark):
    now = datetime.now()
    due = now - timedelta(days=1)
    closed = now
    df = spark.createDataFrame(
        [("missed", due, closed, 0)],
        SLA_INPUT_SCHEMA
    )

    row = add_sla_flags(df).collect()[0]

    assert row["sla_available_flag"] == 1
    assert row["sla_met_flag"] == 0
    assert row["overdue_open_flag"] == 0


def test_open_request_past_due_date_is_overdue(spark):
    due_in_the_past = datetime.now() - timedelta(days=1)
    df = spark.createDataFrame(
        [("overdue", due_in_the_past, None, 1)],
        SLA_INPUT_SCHEMA
    )

    row = add_sla_flags(df).collect()[0]

    assert row["sla_available_flag"] == 1
    assert row["sla_met_flag"] is None
    assert row["overdue_open_flag"] == 1


def test_open_request_not_yet_due_is_not_overdue(spark):
    due_in_the_future = datetime.now() + timedelta(days=1)
    df = spark.createDataFrame(
        [("not_yet_due", due_in_the_future, None, 1)],
        SLA_INPUT_SCHEMA
    )

    row = add_sla_flags(df).collect()[0]

    assert row["sla_available_flag"] == 1
    assert row["sla_met_flag"] is None
    assert row["overdue_open_flag"] == 0


def test_closed_request_past_due_date_is_not_flagged_overdue(spark):
    # overdue_open_flag only applies to open requests (open_flag == 1);
    # a closed request past its due date is already captured by
    # sla_met_flag == 0, not overdue_open_flag.
    due_in_the_past = datetime.now() - timedelta(days=1)
    df = spark.createDataFrame(
        [("closed_late", due_in_the_past, datetime.now(), 0)],
        SLA_INPUT_SCHEMA
    )

    row = add_sla_flags(df).collect()[0]

    assert row["overdue_open_flag"] == 0
