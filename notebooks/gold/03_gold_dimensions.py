# Databricks notebook source
#Load the Silver table
from pyspark.sql import functions as F

silver_df = spark.table(
    "dc_311_analytics.silver.service_requests"
)

print(f"Silver rows: {silver_df.count():,}")

# COMMAND ----------

##Create the agency dimension, one row per agency

dim_agency = (
    silver_df
    .select(
        "agency",
        "agency_name"
    )
    .filter(F.col("agency").isNotNull())
    .dropDuplicates(["agency"])
    .withColumn(
        "agency_key",
        F.abs(F.xxhash64("agency"))
    )
    .select(
        "agency_key",
        "agency",
        "agency_name"
    )
)

# COMMAND ----------

(
    dim_agency.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.dim_agency"
    )
)

# COMMAND ----------

#Create the problem dimension
#creating a deterministic key from those fields.

dim_problem = (
    silver_df
    .select(
        "agency",
        "problem_type",
        "problem_detail",
        "location_type"
    )
    .filter(F.col("problem_type").isNotNull())
    .dropDuplicates()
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
    .select(
        "problem_key",
        "agency",
        "problem_type",
        "problem_detail",
        "location_type"
    )
)

# COMMAND ----------

(
    dim_problem.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.dim_problem"
    )
)

# COMMAND ----------

#Create the location dimension, reusable geographic records for downstream mapping and filtering.

dim_location = (
    silver_df
    .select(
        "incident_zip",
        "borough",
        "city",
        "community_board",
        "council_district",
        "police_precinct",
        "latitude",
        "longitude"
    )
    .filter(
        F.col("borough").isNotNull()
        | F.col("incident_zip").isNotNull()
        | F.col("latitude").isNotNull()
    )
    .dropDuplicates()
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
                    F.round(F.col("latitude"), 6).cast("string"),
                    F.lit("UNKNOWN")
                ),
                F.coalesce(
                    F.round(F.col("longitude"), 6).cast("string"),
                    F.lit("UNKNOWN")
                )
            )
        )
    )
    .select(
        "location_key",
        "incident_zip",
        "borough",
        "city",
        "community_board",
        "council_district",
        "police_precinct",
        "latitude",
        "longitude"
    )
)

# COMMAND ----------

(
    dim_location.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.dim_location"
    )
)

# COMMAND ----------

#Create the date dimension, using every distinct request creation date found in your data.

dim_date = (
    silver_df
    .select(
        F.col("created_calendar_date").alias("calendar_date")
    )
    .filter(F.col("calendar_date").isNotNull())
    .distinct()
    .withColumn(
        "date_key",
        F.date_format(
            "calendar_date",
            "yyyyMMdd"
        ).cast("integer")
    )
    .withColumn(
        "year",
        F.year("calendar_date")
    )
    .withColumn(
        "quarter",
        F.quarter("calendar_date")
    )
    .withColumn(
        "month_number",
        F.month("calendar_date")
    )
    .withColumn(
        "month_name",
        F.date_format(
            "calendar_date",
            "MMMM"
        )
    )
    .withColumn(
        "year_month",
        F.date_format(
            "calendar_date",
            "yyyy-MM"
        )
    )
    .withColumn(
        "week_number",
        F.weekofyear("calendar_date")
    )
    .withColumn(
        "day_of_month",
        F.dayofmonth("calendar_date")
    )
    .withColumn(
        "day_name",
        F.date_format(
            "calendar_date",
            "EEEE"
        )
    )
    .withColumn(
        "day_of_week_number",
        F.dayofweek("calendar_date")
    )
    .withColumn(
        "weekend_flag",
        F.when(
            F.dayofweek("calendar_date").isin(1, 7),
            1
        ).otherwise(0)
    )
    .select(
        "date_key",
        "calendar_date",
        "year",
        "quarter",
        "month_number",
        "month_name",
        "year_month",
        "week_number",
        "day_of_month",
        "day_name",
        "day_of_week_number",
        "weekend_flag"
    )
)

# COMMAND ----------

(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.dim_date"
    )
)

# COMMAND ----------

#Verify the dimensions
dimension_counts = {
    "dim_date": spark.table(
        "dc_311_analytics.gold.dim_date"
    ).count(),

    "dim_agency": spark.table(
        "dc_311_analytics.gold.dim_agency"
    ).count(),

    "dim_problem": spark.table(
        "dc_311_analytics.gold.dim_problem"
    ).count(),

    "dim_location": spark.table(
        "dc_311_analytics.gold.dim_location"
    ).count()
}

for table_name, row_count in dimension_counts.items():
    print(f"{table_name}: {row_count:,}")

# COMMAND ----------

#Check for duplicate dimension keys:

tables_and_keys = [
    ("dim_date", "date_key"),
    ("dim_agency", "agency_key"),
    ("dim_problem", "problem_key"),
    ("dim_location", "location_key")
]

for table_name, key_column in tables_and_keys:
    df = spark.table(
        f"dc_311_analytics.gold.{table_name}"
    )

    duplicate_keys = (
        df.groupBy(key_column)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(
        f"{table_name} duplicate keys: "
        f"{duplicate_keys:,}"
    )