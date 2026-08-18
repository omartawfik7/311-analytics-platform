# Databricks notebook source
from pyspark.sql import functions as F

file_path = "/Volumes/dc_311_analytics/bronze/source_files/311_Service_Requests_from_2020_to_Present_20260805.csv"

raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("multiLine", True)
    .option("escape", '"')
    .csv(file_path)
)

# COMMAND ----------

print(f"Rows: {raw_df.count():,}")
print(f"Columns: {len(raw_df.columns)}")

# COMMAND ----------

raw_df.printSchema()

# COMMAND ----------

display(raw_df.limit(20))

# COMMAND ----------

null_summary = raw_df.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in raw_df.columns
])

display(null_summary)

# COMMAND ----------

import re

def clean_column_name(col_name):
    col_name = col_name.lower()
    col_name = re.sub(r'[^a-zA-Z0-9]', '_', col_name)
    col_name = re.sub(r'_+', '_', col_name)
    col_name = col_name.strip('_')
    return col_name

raw_df = raw_df.toDF(*[
    clean_column_name(c)
    for c in raw_df.columns
])

# COMMAND ----------

from pyspark.sql import functions as F

bronze_df = (
    raw_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(file_path))
    .withColumn("_ingestion_date", F.current_date())
)

# COMMAND ----------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.bronze.service_requests_raw"
    )
)

# COMMAND ----------

import re
from pyspark.sql import functions as F

def clean_column_name(column_name: str) -> str:
    column_name = column_name.lower().strip()
    column_name = re.sub(r"[^a-z0-9]+", "_", column_name)
    column_name = re.sub(r"_+", "_", column_name)
    return column_name.strip("_")

# COMMAND ----------

cleaned_df = raw_df.toDF(
    *[clean_column_name(column) for column in raw_df.columns]
)

# COMMAND ----------

rename_map = {
    "unique_key": "request_id",
    "problem_formerly_complaint_type": "problem_type",
    "problem_detail_formerly_descriptor": "problem_detail",
    "resolution_action_updated_date": "resolution_updated_date",
    "open_data_channel_type": "channel_type",
    "x_coordinate_state_plane": "x_coordinate",
    "y_coordinate_state_plane": "y_coordinate"
}

for old_name, new_name in rename_map.items():
    if old_name in cleaned_df.columns:
        cleaned_df = cleaned_df.withColumnRenamed(old_name, new_name)

# COMMAND ----------

bronze_df = (
    cleaned_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(file_path))
    .withColumn("_ingestion_date", F.current_date())
)

# COMMAND ----------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.bronze.service_requests_raw"
    )
)

# COMMAND ----------

spark.sql("""
    SELECT COUNT(*) AS row_count
    FROM dc_311_analytics.bronze.service_requests_raw
""").show()

# COMMAND ----------

display(
    spark.sql("""
        SELECT
            request_id,
            created_date,
            closed_date,
            agency,
            agency_name,
            problem_type,
            problem_detail,
            status,
            borough,
            channel_type,
            latitude,
            longitude
        FROM dc_311_analytics.bronze.service_requests_raw
        LIMIT 20
    """)
)