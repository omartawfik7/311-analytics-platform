# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_df = spark.table(
    "dc_311_analytics.bronze.service_requests_raw"
)

print(f"Bronze rows: {bronze_df.count():,}")
print(f"Bronze columns: {len(bronze_df.columns)}")

# COMMAND ----------

display(
    bronze_df.select(
        "created_date",
        "closed_date",
        "due_date",
        "resolution_updated_date"
    ).limit(20)
)

# COMMAND ----------

timestamp_format = "MM/dd/yyyy hh:mm:ss a"

# COMMAND ----------

# Standardizing
silver_df = (
    bronze_df
    .withColumn(
        "request_id",
        F.col("request_id").cast("string")
    )
    .withColumn(
        "agency",
        F.upper(F.trim(F.col("agency")))
    )
    .withColumn(
        "agency_name",
        F.trim(F.col("agency_name"))
    )
    .withColumn(
        "problem_type",
        F.trim(F.col("problem_type"))
    )
    .withColumn(
        "problem_detail",
        F.trim(F.col("problem_detail"))
    )
    .withColumn(
        "status",
        F.initcap(F.trim(F.col("status")))
    )
    .withColumn(
        "borough",
        F.initcap(F.trim(F.col("borough")))
    )
    .withColumn(
        "city",
        F.initcap(F.trim(F.col("city")))
    )
    .withColumn(
        "channel_type",
        F.initcap(F.trim(F.col("channel_type")))
    )
    .withColumn(
        "latitude",
        F.col("latitude").cast("double")
    )
    .withColumn(
        "longitude",
        F.col("longitude").cast("double")
    )
)

# COMMAND ----------

#ZIP code cleaning
silver_df = silver_df.withColumn(
    "incident_zip",
    F.regexp_extract(
        F.col("incident_zip").cast("string"),
        r"(\d{5})",
        1
    )
)

# COMMAND ----------

#Parsing Timestamps

timestamp_format = "MM/dd/yyyy hh:mm:ss a"

silver_df = (
    silver_df
    .withColumn(
        "created_ts",
        F.to_timestamp("created_date", timestamp_format)
    )
    .withColumn(
        "closed_ts",
        F.to_timestamp("closed_date", timestamp_format)
    )
    .withColumn(
        "due_ts",
        F.to_timestamp("due_date", timestamp_format)
    )
    .withColumn(
        "resolution_updated_ts",
        F.to_timestamp(
            "resolution_updated_date",
            timestamp_format
        )
    )
)

# COMMAND ----------

display(
    silver_df.select(
        "created_date",
        "created_ts",
        "closed_date",
        "closed_ts"
    ).limit(20)
)

# COMMAND ----------

silver_df.select(
    F.sum(
        (
            F.col("created_date").isNotNull()
            &
            F.col("created_ts").isNull()
        ).cast("int")
    ).alias("failed_created_dates"),

    F.sum(
        (
            F.col("closed_date").isNotNull()
            &
            F.col("closed_ts").isNull()
        ).cast("int")
    ).alias("failed_closed_dates")
).show()

# COMMAND ----------

#create data features

silver_df = (
    silver_df
    .withColumn("created_calendar_date", F.to_date("created_ts"))
    .withColumn("created_year", F.year("created_ts"))
    .withColumn("created_month", F.month("created_ts"))
    .withColumn("created_month_name", F.date_format("created_ts", "MMMM"))
    .withColumn("created_year_month", F.date_format("created_ts", "yyyy-MM"))
    .withColumn("created_week", F.weekofyear("created_ts"))
    .withColumn("created_day_name", F.date_format("created_ts", "EEEE"))
    .withColumn("created_hour", F.hour("created_ts"))
    .withColumn(
        "weekend_flag",
        F.when(F.dayofweek("created_ts").isin(1, 7), 1).otherwise(0)
    )
)

# COMMAND ----------

display(
    silver_df.select(
        "created_ts",
        "created_calendar_date",
        "created_year",
        "created_month_name",
        "created_day_name",
        "created_hour",
        "weekend_flag"
    ).limit(20)
)

# COMMAND ----------

silver_df = (
    silver_df
    .withColumn(
        "resolution_hours",
        F.when(
            F.col("closed_ts").isNotNull(),
            (
                F.unix_timestamp("closed_ts")
                - F.unix_timestamp("created_ts")
            ) / 3600
        )
    )
    .withColumn(
        "resolution_days",
        F.col("resolution_hours") / 24
    )
)

# COMMAND ----------

silver_df.select(
    F.sum(
        (F.col("resolution_hours") < 0).cast("int")
    ).alias("negative_resolution_times")
).show()

# COMMAND ----------


#Create open/closed flags
silver_df = (
    silver_df
    .withColumn(
        "open_flag",
        F.when(
            F.col("closed_ts").isNull()
            & ~F.lower(F.col("status")).isin("closed", "resolved"),
            1
        ).otherwise(0)
    )
    .withColumn(
        "closed_flag",
        F.when(
            F.col("closed_ts").isNotNull()
            | F.lower(F.col("status")).isin("closed", "resolved"),
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

#Create request age and age buckets
silver_df = (
    silver_df
    .withColumn(
        "request_age_days",
        F.datediff(
            F.coalesce(
                F.col("closed_ts"),
                F.current_timestamp()
            ),
            F.col("created_ts")
        )
    )
    .withColumn(
        "request_age_bucket",
        F.when(F.col("request_age_days") <= 1, "0-1 days")
        .when(F.col("request_age_days") <= 3, "2-3 days")
        .when(F.col("request_age_days") <= 7, "4-7 days")
        .when(F.col("request_age_days") <= 14, "8-14 days")
        .when(F.col("request_age_days") <= 30, "15-30 days")
        .otherwise("31+ days")
    )
)

# COMMAND ----------

#Create SLA fields
silver_df = (
    silver_df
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

# COMMAND ----------

#Validate coordinates
silver_df = silver_df.withColumn(
    "valid_location_flag",
    F.when(
        F.col("latitude").between(40.40, 41.00)
        & F.col("longitude").between(-74.30, -73.60),
        1
    ).otherwise(0)
)

# COMMAND ----------

#Deduplicate by request ID
dedupe_window = (
    Window
    .partitionBy("request_id")
    .orderBy(
        F.col("resolution_updated_ts").desc_nulls_last(),
        F.col("closed_ts").desc_nulls_last(),
        F.col("_ingested_at").desc()
    )
)

silver_df = (
    silver_df
    .withColumn(
        "_row_number",
        F.row_number().over(dedupe_window)
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# COMMAND ----------

#Split valid and quarantined records. This will send the 43 negative-duration rows into quarantine

valid_condition = (
    F.col("request_id").isNotNull()
    & F.col("created_ts").isNotNull()
    & (
        F.col("resolution_hours").isNull()
        | (F.col("resolution_hours") >= 0)
    )
)

valid_df = silver_df.filter(valid_condition)

quarantine_df = (
    silver_df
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
    

# COMMAND ----------

#Check counts
print(f"Bronze rows: {bronze_df.count():,}")
print(f"Valid Silver rows: {valid_df.count():,}")
print(f"Quarantined rows: {quarantine_df.count():,}")

quarantine_df.groupBy("quarantine_reason").count().show()

duplicate_count = (
    valid_df
    .groupBy("request_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print(f"Duplicate request IDs: {duplicate_count:,}")

# COMMAND ----------

#creatomg all schemas

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS dc_311_analytics.silver
""")

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS dc_311_analytics.silver
""")

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS dc_311_analytics.gold
""")

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS dc_311_analytics.monitoring
""")

# COMMAND ----------

#Save the valid Silver table
(
    valid_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.silver.service_requests"
    )
)

# COMMAND ----------

(
    quarantine_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.silver.service_requests_quarantine"
    )
)

# COMMAND ----------

spark.sql("""
    SELECT COUNT(*) AS quarantine_row_count
    FROM dc_311_analytics.silver.service_requests_quarantine
""").show()

# COMMAND ----------

from pyspark.sql import functions as F

silver_df.select(
    F.avg("resolution_hours").alias("avg_resolution_hours"),
    F.avg("resolution_days").alias("avg_resolution_days")
).show()