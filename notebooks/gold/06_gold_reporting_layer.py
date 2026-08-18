# Databricks notebook source
from pyspark.sql import functions as F

# Load the Gold fact table.
fact_df = spark.table(
    "dc_311_analytics.gold.fact_service_requests"
)

# Load supporting dimensions.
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

# Load Gold aggregate tables.
agency_daily_df = spark.table(
    "dc_311_analytics.gold.agency_daily_performance"
)

problem_performance_df = spark.table(
    "dc_311_analytics.gold.problem_performance"
)

backlog_by_age_df = spark.table(
    "dc_311_analytics.gold.backlog_by_age"
)

hourly_patterns_df = spark.table(
    "dc_311_analytics.gold.hourly_request_patterns"
)

location_performance_df = spark.table(
    "dc_311_analytics.gold.location_performance"
)

# COMMAND ----------

# CREATE REQUEST-LEVEL DETAIL REPORTING TABLE
# Join the fact table to all dimensions to produce a flattened,
# denormalized table with readable labels instead of only keys.
request_detail_reporting = (
    fact_df.alias("f")

    # Add calendar attributes.
    .join(
        F.broadcast(dim_date.alias("d")),
        F.col("f.date_key") == F.col("d.date_key"),
        "left"
    )

    # Add agency labels.
    .join(
        F.broadcast(dim_agency.alias("a")),
        F.col("f.agency_key") == F.col("a.agency_key"),
        "left"
    )

    # Add problem labels.
    .join(
        F.broadcast(dim_problem.alias("p")),
        F.col("f.problem_key") == F.col("p.problem_key"),
        "left"
    )

    # Add location attributes.
    .join(
        dim_location.alias("l"),
        F.col("f.location_key") == F.col("l.location_key"),
        "left"
    )

    # Select only fields useful for analytics and dashboards.
    .select(
        F.col("f.request_id"),
        F.col("f.created_ts"),
        F.col("f.closed_ts"),
        F.col("f.due_ts"),
        F.col("f.resolution_updated_ts"),

        F.col("d.calendar_date"),
        F.col("d.year"),
        F.col("d.quarter"),
        F.col("d.month_number"),
        F.col("d.month_name"),
        F.col("d.year_month"),
        F.col("d.week_number"),
        F.col("d.day_of_month"),
        F.col("d.day_name"),
        F.col("d.day_of_week_number"),
        F.col("d.weekend_flag"),

        F.col("a.agency"),
        F.col("a.agency_name"),

        F.col("p.problem_type"),
        F.col("p.problem_detail"),
        F.col("p.location_type"),

        F.col("l.incident_zip"),
        F.col("l.borough"),
        F.col("l.city"),
        F.col("l.community_board"),
        F.col("l.council_district"),
        F.col("l.police_precinct"),
        F.col("l.latitude"),
        F.col("l.longitude"),

        F.col("f.status"),
        F.col("f.channel_type"),
        F.col("f.resolution_description"),
        F.col("f.incident_address"),
        F.col("f.street_name"),
        F.col("f.additional_details"),

        F.col("f.resolution_hours"),
        F.col("f.resolution_days"),
        F.col("f.request_age_days"),
        F.col("f.request_age_bucket"),
        F.col("f.created_hour"),

        F.col("f.open_flag"),
        F.col("f.closed_flag"),
        F.col("f.sla_available_flag"),
        F.col("f.sla_met_flag"),
        F.col("f.overdue_open_flag"),
        F.col("f.valid_location_flag"),
        F.col("f.request_count")
    )
)

# COMMAND ----------

#executive summary
# Add readable date and agency attributes to the daily agency
# performance aggregate.
executive_summary_reporting = (
    agency_daily_df.alias("m")

    .join(
        F.broadcast(dim_date.alias("d")),
        F.col("m.date_key") == F.col("d.date_key"),
        "left"
    )

    .join(
        F.broadcast(dim_agency.alias("a")),
        F.col("m.agency_key") == F.col("a.agency_key"),
        "left"
    )

    .select(
        F.col("d.calendar_date"),
        F.col("d.year"),
        F.col("d.quarter"),
        F.col("d.month_number"),
        F.col("d.month_name"),
        F.col("d.year_month"),
        F.col("d.week_number"),
        F.col("d.day_name"),

        F.col("a.agency"),
        F.col("a.agency_name"),

        F.col("m.requests_received"),
        F.col("m.open_requests"),
        F.col("m.closed_requests"),
        F.col("m.overdue_open_requests"),
        F.col("m.avg_resolution_hours"),
        F.col("m.median_resolution_hours"),
        F.col("m.p90_resolution_hours"),
        F.col("m.requests_with_sla"),
        F.col("m.sla_compliance_rate")
    )
)

# COMMAND ----------

# Save the request-level reporting table.
(
    request_detail_reporting.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.request_detail_reporting"
    )
)

# Save the executive summary reporting table.
(
    executive_summary_reporting.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.executive_summary_reporting"
    )
)


# COMMAND ----------

#Problem Performance Reporting
# Add readable agency and problem labels to the problem-level
# performance aggregate.
problem_performance_reporting = (
    problem_performance_df.alias("m")

    .join(
        F.broadcast(dim_agency.alias("a")),
        F.col("m.agency_key") == F.col("a.agency_key"),
        "left"
    )

    .join(
        F.broadcast(dim_problem.alias("p")),
        F.col("m.problem_key") == F.col("p.problem_key"),
        "left"
    )

    .select(
        F.col("a.agency"),
        F.col("a.agency_name"),
        F.col("p.problem_type"),
        F.col("p.problem_detail"),
        F.col("p.location_type"),

        F.col("m.total_requests"),
        F.col("m.open_requests"),
        F.col("m.closed_requests"),
        F.col("m.overdue_open_requests"),
        F.col("m.avg_resolution_hours"),
        F.col("m.median_resolution_hours"),
        F.col("m.p90_resolution_hours"),
        F.col("m.requests_with_sla"),
        F.col("m.sla_compliance_rate")
    )
)

# COMMAND ----------

# Save the problem-level reporting table.
(
    problem_performance_reporting.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.problem_performance_reporting"
    )
)

# COMMAND ----------

 # CREATE BACKLOG REPORTING TABLE
# Add agency names to the backlog-by-age aggregate.
backlog_reporting = (
    backlog_by_age_df.alias("b")

    .join(
        F.broadcast(dim_agency.alias("a")),
        F.col("b.agency_key") == F.col("a.agency_key"),
        "left"
    )

    .select(
        F.col("a.agency"),
        F.col("a.agency_name"),
        F.col("b.request_age_bucket"),
        F.col("b.open_requests"),
        F.col("b.overdue_open_requests"),
        F.col("b.avg_request_age_days")
    )
)

# COMMAND ----------

# Save the backlog reporting table.
(
    backlog_reporting.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.backlog_reporting"
    )
)

# COMMAND ----------

#CREATE LOCATION REPORTING TABLE
# Join location-level performance metrics to readable location
# attributes for downstream BI/reporting tools and geographic filters.
location_reporting = (
    location_performance_df.alias("m")

    .join(
        dim_location.alias("l"),
        F.col("m.location_key") == F.col("l.location_key"),
        "left"
    )

    .select(
        F.col("l.incident_zip"),
        F.col("l.borough"),
        F.col("l.city"),
        F.col("l.community_board"),
        F.col("l.council_district"),
        F.col("l.police_precinct"),
        F.col("l.latitude"),
        F.col("l.longitude"),

        F.col("m.total_requests"),
        F.col("m.open_requests"),
        F.col("m.closed_requests"),
        F.col("m.avg_resolution_hours"),
        F.col("m.median_resolution_hours"),
        F.col("m.overdue_open_requests")
    )
)
# Save the location reporting table.
(
    location_reporting.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.location_reporting"
    )
)

# COMMAND ----------

 #CREATE HOURLY REPORTING TABLE
# ============================================================

# Add a readable day-type label for downstream BI/reporting tools.
hourly_reporting = (
    hourly_patterns_df
    .withColumn(
        "day_type",
        F.when(
            F.col("weekend_flag") == 1,
            "Weekend"
        ).otherwise("Weekday")
    )
    .select(
        "created_hour",
        "weekend_flag",
        "day_type",
        "total_requests",
        "avg_resolution_hours"
    )
)
# Save the hourly reporting table.
(
    hourly_reporting.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "dc_311_analytics.gold.hourly_reporting"
    )
)

# COMMAND ----------

#VALIDATE REPORTING TABLE ROW COUNTS

reporting_tables = [
    "request_detail_reporting",
    "executive_summary_reporting",
    "problem_performance_reporting",
    "backlog_reporting",
    "location_reporting",
    "hourly_reporting"
]

for table_name in reporting_tables:
    row_count = spark.table(
        f"dc_311_analytics.gold.{table_name}"
    ).count()

    print(f"{table_name}: {row_count:,}")

#VALIDATE REQUEST-LEVEL TOTALS
detail_df = spark.table(
    "dc_311_analytics.gold.request_detail_reporting"
)

# Confirm the total still equals the valid Silver/fact total.
detail_total = (
    detail_df
    .agg(
        F.sum("request_count").alias("total_requests")
    )
    .first()["total_requests"]
)

print(f"Detail reporting total: {detail_total:,}")

# COMMAND ----------

# Confirm one row per request.
duplicate_request_ids = (
    spark.table(
        "dc_311_analytics.gold.request_detail_reporting"
    )
    .groupBy("request_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print(f"Duplicate request IDs: {duplicate_request_ids:,}")

# COMMAND ----------

# Check for failed joins to the dimensions.
detail_df = spark.table(
    "dc_311_analytics.gold.request_detail_reporting"
)

missing_agency_labels = detail_df.filter(
    F.col("agency").isNull()
).count()

missing_problem_labels = detail_df.filter(
    F.col("problem_type").isNull()
).count()

missing_calendar_dates = detail_df.filter(
    F.col("calendar_date").isNull()
).count()

print(f"Missing agency labels: {missing_agency_labels:,}")
print(f"Missing problem labels: {missing_problem_labels:,}")
print(f"Missing calendar dates: {missing_calendar_dates:,}")