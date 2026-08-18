# Databricks notebook source
#Load Silver and Gold dimensions
from pyspark.sql import functions as F

silver_df = spark.table(
    "dc_311_analytics.silver.service_requests"
)

dim_date = spark.table(
    "dc_311_analytics.gold.dim_date"
)

dim_agency = spark.table(
    "dc_311_analytics.gold.dim_agency"
)

dim_problem = spark.table(
    "dc_311_analytics.gold.dim_problem"
)

dim_location = spark.table(
    "dc_311_analytics.gold.dim_location"
)

print(f"Silver rows: {silver_df.count():,}")

# COMMAND ----------

#Prepare the Silver request data, creating the date key and matching hash keys using the exact same logic used to build the dimensions.

fact_base_df = (
    silver_df
    .withColumn(
        "date_key",
        F.date_format(
            "created_calendar_date",
            "yyyyMMdd"
        ).cast("integer")
    )
    .withColumn(
        "agency_key",
        F.abs(
            F.xxhash64("agency")
        )
    )
    .withColumn(
        "problem_key",
        F.abs(
            F.xxhash64(
                F.coalesce(
                    F.col("agency"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("problem_type"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("problem_detail"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("location_type"),
                    F.lit("UNKNOWN")
                )
            )
        )
    )
    .withColumn(
        "location_key",
        F.abs(
            F.xxhash64(
                F.coalesce(
                    F.col("incident_zip").cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("borough").cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("city").cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("community_board").cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("council_district").cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.col("police_precinct").cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.round(
                        F.col("latitude"),
                        6
                    ).cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.round(
                        F.col("longitude"),
                        6
                    ).cast("string"),
                    F.lit("UNKNOWN")
                )
            )
        )
    )
)

# COMMAND ----------

#Validate that all keys exist in the dimensions

#Check missing date keys:

missing_date_keys = (
    fact_base_df.alias("f")
    .join(
        dim_date.select("date_key").alias("d"),
        "date_key",
        "left_anti"
    )
    .count()
)

print(f"Missing date keys: {missing_date_keys:,}")

#Check missing agency keys:

missing_agency_keys = (
    fact_base_df.alias("f")
    .join(
        dim_agency.select("agency_key").alias("a"),
        "agency_key",
        "left_anti"
    )
    .count()
)

print(f"Missing agency keys: {missing_agency_keys:,}")

#Check missing problem keys:

missing_problem_keys = (
    fact_base_df.alias("f")
    .join(
        dim_problem.select("problem_key").alias("p"),
        "problem_key",
        "left_anti"
    )
    .count()
)

print(f"Missing problem keys: {missing_problem_keys:,}")

#Check missing location keys:

missing_location_keys = (
    fact_base_df.alias("f")
    .join(
        dim_location.select("location_key").alias("l"),
        "location_key",
        "left_anti"
    )
    .count()
)

print(f"Missing location keys: {missing_location_keys:,}")

# COMMAND ----------

#Create the fact table, Select measures, flags, timestamps, and foreign keys.

fact_service_requests = (
    fact_base_df
    .select(
        "request_id",
        "date_key",
        "agency_key",
        "problem_key",
        "location_key",
        "created_ts",
        "closed_ts",
        "due_ts",
        "resolution_updated_ts",
        "status",
        "channel_type",
        "resolution_description",
        "incident_address",
        "street_name",
        "additional_details",
        "resolution_hours",
        "resolution_days",
        "request_age_days",
        "request_age_bucket",
        "created_hour",
        "weekend_flag",
        "open_flag",
        "closed_flag",
        "sla_available_flag",
        "sla_met_flag",
        "overdue_open_flag",
        "valid_location_flag",
        F.lit(1).alias("request_count"),
        "_ingested_at",
        "_ingestion_date"
    )
)

# COMMAND ----------

flag_summary = (
    fact_service_requests
    .agg(
        F.sum("request_count").alias("total_requests"),
        F.sum("open_flag").alias("open_requests"),
        F.sum("closed_flag").alias("closed_requests"),
        F.sum("overdue_open_flag").alias(
            "overdue_open_requests"
        ),
        F.sum("sla_available_flag").alias(
            "requests_with_sla"
        )
    )
)

display(flag_summary)

# COMMAND ----------

(
    fact_service_requests.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.fact_service_requests"
    )
)