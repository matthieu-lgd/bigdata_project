"""
03_silver_to_gold_spark.py
Builds Gold analytical Iceberg tables to answer the research question:
'Which stations and districts suffer from chronic bike-flow imbalances
during peak hours and require priority fleet rebalancing?'
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
from config import create_spark_session, get_paths

t0 = time.time()
paths = get_paths()
spark = create_spark_session("BigDataProject-SilverToGold")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.project_gold")

# 1. Gold Table 1: Hourly net flow by district (morning vs evening rush)
spark.sql("""
CREATE OR REPLACE TABLE lakehouse.project_gold.district_hourly_flows AS
WITH departures AS (
    SELECT s.district, t.start_hour AS hour_of_day, COUNT(*) AS departures
    FROM lakehouse.project_silver.trips t
    JOIN lakehouse.project_silver.stations s ON t.start_station_id = s.station_id
    GROUP BY s.district, t.start_hour
),
arrivals AS (
    SELECT s.district, HOUR(t.end_ts) AS hour_of_day, COUNT(*) AS arrivals
    FROM lakehouse.project_silver.trips t
    JOIN lakehouse.project_silver.stations s ON t.end_station_id = s.station_id
    GROUP BY s.district, HOUR(t.end_ts)
)
SELECT
    COALESCE(d.district, a.district) AS district,
    COALESCE(d.hour_of_day, a.hour_of_day) AS hour_of_day,
    COALESCE(d.departures, 0) AS departures,
    COALESCE(a.arrivals, 0) AS arrivals,
    COALESCE(a.arrivals, 0) - COALESCE(d.departures, 0) AS net_flow
FROM departures d
FULL OUTER JOIN arrivals a
    ON d.district = a.district AND d.hour_of_day = a.hour_of_day
ORDER BY district, hour_of_day
""")

# 2. Gold Table 2: Station-level rebalancing priority (30-day window)
spark.sql("""
CREATE OR REPLACE TABLE lakehouse.project_gold.station_rebalancing_priority AS
WITH dep AS (
    SELECT start_station_id AS station_id, COUNT(*) AS total_departures
    FROM lakehouse.project_silver.trips
    GROUP BY start_station_id
),
arr AS (
    SELECT end_station_id AS station_id, COUNT(*) AS total_arrivals
    FROM lakehouse.project_silver.trips
    GROUP BY end_station_id
)
SELECT
    s.station_id,
    s.station_name,
    s.district,
    s.capacity,
    COALESCE(d.total_departures, 0) AS total_departures,
    COALESCE(a.total_arrivals, 0) AS total_arrivals,
    COALESCE(a.total_arrivals, 0) - COALESCE(d.total_departures, 0) AS net_balance_30d,
    ROUND((COALESCE(a.total_arrivals, 0) - COALESCE(d.total_departures, 0)) / 30.0, 2) AS avg_daily_net,
    CASE
        WHEN (COALESCE(a.total_arrivals, 0) - COALESCE(d.total_departures, 0)) < -15 THEN 'ADD_BIKES'
        WHEN (COALESCE(a.total_arrivals, 0) - COALESCE(d.total_departures, 0)) > 15 THEN 'REMOVE_BIKES'
        ELSE 'BALANCED'
    END AS rebalancing_action
FROM lakehouse.project_silver.stations s
LEFT JOIN dep d ON s.station_id = d.station_id
LEFT JOIN arr a ON s.station_id = a.station_id
ORDER BY ABS(COALESCE(a.total_arrivals, 0) - COALESCE(d.total_departures, 0)) DESC
""")

print("=== Top 10 Stations Requiring Rebalancing ===")
df_prio = spark.table("lakehouse.project_gold.station_rebalancing_priority")
df_prio.show(10, truncate=False)

print("=== Morning Peak (08h) Net Flow by District ===")
spark.sql("""
SELECT district, departures, arrivals, net_flow
FROM lakehouse.project_gold.district_hourly_flows
WHERE hour_of_day = 8
ORDER BY net_flow ASC
""").show(truncate=False)

# Export Gold rebalancing table to Parquet for independent DuckDB verification
df_prio.write.mode("overwrite").parquet(f"{paths['gold_parquet']}/station_rebalancing_priority")

elapsed = time.time() - t0
print(f"Gold layer built successfully in {elapsed:.2f} seconds.")
spark.stop()
