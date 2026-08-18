# Databricks notebook source
#Load the Gold tables
from pyspark.sql import functions as F

fact_df = spark.table(
    "dc_311_analytics.gold.fact_service_requests"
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

# COMMAND ----------

#Create daily agency performance
agency_daily_performance = (
    fact_df
    .groupBy(
        "date_key",
        "agency_key"
    )
    .agg(
        F.sum("request_count").alias("requests_received"),
        F.sum("open_flag").alias("open_requests"),
        F.sum("closed_flag").alias("closed_requests"),
        F.sum("overdue_open_flag").alias("overdue_open_requests"),
        F.avg("resolution_hours").alias("avg_resolution_hours"),
        F.expr(
            "percentile_approx(resolution_hours, 0.5)"
        ).alias("median_resolution_hours"),
        F.expr(
            "percentile_approx(resolution_hours, 0.9)"
        ).alias("p90_resolution_hours"),
        F.sum("sla_available_flag").alias("requests_with_sla"),
        F.avg("sla_met_flag").alias("sla_compliance_rate")
    )
)

# COMMAND ----------

(
    agency_daily_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.agency_daily_performance"
    )
)

# COMMAND ----------

#Create problem performance
problem_performance = (
    fact_df
    .groupBy(
        "problem_key",
        "agency_key"
    )
    .agg(
        F.sum("request_count").alias("total_requests"),
        F.sum("open_flag").alias("open_requests"),
        F.sum("closed_flag").alias("closed_requests"),
        F.sum("overdue_open_flag").alias("overdue_open_requests"),
        F.avg("resolution_hours").alias("avg_resolution_hours"),
        F.expr(
            "percentile_approx(resolution_hours, 0.5)"
        ).alias("median_resolution_hours"),
        F.expr(
            "percentile_approx(resolution_hours, 0.9)"
        ).alias("p90_resolution_hours"),
        F.sum("sla_available_flag").alias("requests_with_sla"),
        F.avg("sla_met_flag").alias("sla_compliance_rate")
    )
)

# COMMAND ----------

(
    problem_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.problem_performance"
    )
)

# COMMAND ----------

#Create backlog by age bucket
backlog_by_age = (
    fact_df
    .filter(F.col("open_flag") == 1)
    .groupBy(
        "agency_key",
        "request_age_bucket"
    )
    .agg(
        F.sum("request_count").alias("open_requests"),
        F.sum("overdue_open_flag").alias("overdue_open_requests"),
        F.avg("request_age_days").alias("avg_request_age_days")
    )
)

# COMMAND ----------

(
    backlog_by_age.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.backlog_by_age"
    )
)

# COMMAND ----------

#Create hourly request patterns
hourly_request_patterns = (
    fact_df
    .groupBy(
        "created_hour",
        "weekend_flag"
    )
    .agg(
        F.sum("request_count").alias("total_requests"),
        F.avg("resolution_hours").alias("avg_resolution_hours")
    )
)

# COMMAND ----------

(
    hourly_request_patterns.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.hourly_request_patterns"
    )
)

# COMMAND ----------

#Create geographic performance
location_performance = (
    fact_df
    .filter(F.col("valid_location_flag") == 1)
    .groupBy("location_key")
    .agg(
        F.sum("request_count").alias("total_requests"),
        F.sum("open_flag").alias("open_requests"),
        F.sum("closed_flag").alias("closed_requests"),
        F.avg("resolution_hours").alias("avg_resolution_hours"),
        F.expr(
            "percentile_approx(resolution_hours, 0.5)"
        ).alias("median_resolution_hours"),
        F.sum("overdue_open_flag").alias("overdue_open_requests")
    )
)

# COMMAND ----------

(
    location_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.location_performance"
    )
)