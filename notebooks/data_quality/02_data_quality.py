# Databricks notebook source
#Load the Silver tables
from pyspark.sql import functions as F

silver_df = spark.table(
    "dc_311_analytics.silver.service_requests"
)

quarantine_df = spark.table(
    "dc_311_analytics.silver.service_requests_quarantine"
)

# COMMAND ----------

quality_checks = [
    (
        "silver_row_count",
        silver_df.count()
    ),
    (
        "quarantine_row_count",
        quarantine_df.count()
    ),
    (
        "null_request_ids",
        silver_df.filter(
            F.col("request_id").isNull()
        ).count()
    ),
    (
        "duplicate_request_ids",
        silver_df.groupBy("request_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    ),
    (
        "null_created_timestamps",
        silver_df.filter(
            F.col("created_ts").isNull()
        ).count()
    ),
    (
        "negative_resolution_times",
        silver_df.filter(
            F.col("resolution_hours") < 0
        ).count()
    ),
    (
        "invalid_locations",
        silver_df.filter(
            F.col("valid_location_flag") == 0
        ).count()
    ),
    (
        "open_requests",
        silver_df.filter(
            F.col("open_flag") == 1
        ).count()
    ),
    (
        "closed_requests",
        silver_df.filter(
            F.col("closed_flag") == 1
        ).count()
    )
]

# COMMAND ----------

#Convert the checks into a DataFrame
quality_df = (
    spark.createDataFrame(
        quality_checks,
        ["check_name", "check_value"]
    )
    .withColumn(
        "checked_at",
        F.current_timestamp()
    )
)

display(quality_df)

# COMMAND ----------

#Row-count drop validation gate
#
#Compares this run's Silver row count against the most recent prior
#run's "silver_row_count" already recorded in the monitoring table.
#04_gold_fact_table.py builds the Gold fact table directly from this
#same Silver row set with no further row filtering, so a drop here
#is exactly a drop in the upcoming Gold fact table row count. Checking
#it here - before the Gold layer runs - fails the job early instead of
#burning compute building Gold tables from bad data.
#
#Read BEFORE this run's own row is appended below, so "prior run" means
#the last completed run, not this one.

monitoring_table = "dc_311_analytics.monitoring.data_quality_results"
row_count_drop_threshold = 0.20

if spark.catalog.tableExists(monitoring_table):
    prior_run_rows = (
        spark.table(monitoring_table)
        .filter(F.col("check_name") == "silver_row_count")
        .orderBy(F.col("checked_at").desc())
        .limit(1)
        .collect()
    )
else:
    prior_run_rows = []

current_row_count = silver_df.count()

if not prior_run_rows:
    print(
        "No prior run found in the monitoring table - treating this as "
        "the baseline run and skipping the row-count-drop check."
    )
    row_count_drop_pct = None
else:
    prior_row_count = prior_run_rows[0]["check_value"]

    if prior_row_count == 0:
        print(
            "Prior run's row count was 0 - skipping the row-count-drop "
            "check to avoid a division by zero."
        )
        row_count_drop_pct = None
    else:
        row_count_drop_pct = (
            (prior_row_count - current_row_count) / prior_row_count
        )

        print(f"Prior run row count: {prior_row_count:,}")
        print(f"Current run row count: {current_row_count:,}")
        print(f"Row count change: {row_count_drop_pct:.1%}")

# COMMAND ----------

#Save the quality results
(
    quality_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(
        "dc_311_analytics.monitoring.data_quality_results"
    )
)

# COMMAND ----------

#Add hard validation assertions
assert (
    silver_df.filter(
        F.col("request_id").isNull()
    ).count()
    == 0
), "Silver table contains null request IDs"

assert (
    silver_df.groupBy("request_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
    == 0
), "Silver table contains duplicate request IDs"

assert (
    silver_df.filter(
        F.col("created_ts").isNull()
    ).count()
    == 0
), "Silver table contains null created timestamps"

assert (
    silver_df.filter(
        F.col("resolution_hours") < 0
    ).count()
    == 0
), "Silver table contains negative resolution times"

assert (
    row_count_drop_pct is None
    or row_count_drop_pct <= row_count_drop_threshold
), (
    "Row count dropped by "
    f"{row_count_drop_pct:.1%} compared to the prior run "
    f"({prior_row_count:,} -> {current_row_count:,}), exceeding the "
    f"{row_count_drop_threshold:.0%} threshold"
)

print("All required data-quality checks passed.")

# COMMAND ----------

#Check the quarantine breakdown
display(
    quarantine_df
    .groupBy("quarantine_reason")
    .count()
    .orderBy(F.desc("count"))
)