-- Semantic layer views
--
-- These views sit on top of the materialized Gold reporting tables
-- (built in notebooks/gold/06_gold_reporting_layer.py) as a stable,
-- queryable interface for BI tools. They don't add any transformation
-- logic of their own — each one simply selects from its corresponding
-- materialized Delta table, so BI tools can point at a consistent view
-- name/schema even if the underlying materialized table is rebuilt.

CREATE OR REPLACE VIEW dc_311_analytics.gold.vw_request_detail_reporting AS
SELECT *
FROM dc_311_analytics.gold.request_detail_reporting;

CREATE OR REPLACE VIEW dc_311_analytics.gold.vw_executive_summary_reporting AS
SELECT *
FROM dc_311_analytics.gold.executive_summary_reporting;

CREATE OR REPLACE VIEW dc_311_analytics.gold.vw_problem_performance_reporting AS
SELECT *
FROM dc_311_analytics.gold.problem_performance_reporting;

CREATE OR REPLACE VIEW dc_311_analytics.gold.vw_backlog_reporting AS
SELECT *
FROM dc_311_analytics.gold.backlog_reporting;

CREATE OR REPLACE VIEW dc_311_analytics.gold.vw_location_reporting AS
SELECT *
FROM dc_311_analytics.gold.location_reporting;

CREATE OR REPLACE VIEW dc_311_analytics.gold.vw_hourly_reporting AS
SELECT *
FROM dc_311_analytics.gold.hourly_reporting;
