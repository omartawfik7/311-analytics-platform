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

print("All required data-quality checks passed.")

# COMMAND ----------

#Check the quarantine breakdown
display(
    quarantine_df
    .groupBy("quarantine_reason")
    .count()
    .orderBy(F.desc("count"))
)