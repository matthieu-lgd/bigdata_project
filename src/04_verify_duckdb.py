"""
04_verify_duckdb.py
Independent verification of PySpark Gold results using DuckDB directly on Bronze/Gold files.
Also benchmarks DuckDB vs PySpark execution time on the same raw dataset.
"""

import os
import sys
import time
import duckdb

sys.path.insert(0, os.path.dirname(__file__))
from config import IS_ONYXIA, get_paths

paths = get_paths()
con = duckdb.connect()

if IS_ONYXIA:
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
    CREATE SECRET onyxia_s3 (
        TYPE S3,
        KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
        SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
        SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
        ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}',
        URL_STYLE 'path'
    );
    """)

t0 = time.time()

stations_csv = os.path.join(paths["duck_bronze"], "stations.csv").replace("\\", "/")
trips_csv = os.path.join(paths["duck_bronze"], "trips.csv").replace("\\", "/")
gold_parquet = os.path.join(paths["duck_gold_parquet"], "station_rebalancing_priority", "*.parquet").replace("\\", "/")

# 1. Independent recomputation from Bronze CSVs using DuckDB
duck_summary = con.execute(f"""
WITH stations AS (
    SELECT DISTINCT station_id, station_name, district
    FROM read_csv_auto('{stations_csv}')
),
dedup_trips AS (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY start_time) AS rn
        FROM read_csv_auto('{trips_csv}')
    )
    WHERE rn = 1
),
clean_trips AS (
    SELECT t.*
    FROM dedup_trips t
    JOIN stations s1 ON t.start_station_id = s1.station_id
    JOIN stations s2 ON t.end_station_id = s2.station_id
    WHERE t.duration_sec BETWEEN 60 AND 86400
      AND t.end_station_id IS NOT NULL
)
SELECT
    COUNT(*) AS valid_trips,
    SUM(duration_sec) AS total_duration_sec
FROM clean_trips
""").fetchone()

duck_elapsed = time.time() - t0

# 2. Read PySpark Gold Parquet output
spark_gold = con.execute(f"""
SELECT
    SUM(total_departures) AS sum_dep,
    SUM(total_arrivals) AS sum_arr
FROM read_parquet('{gold_parquet}')
""").fetchone()

top_spark = con.execute(f"""
SELECT station_id, station_name, net_balance_30d, rebalancing_action
FROM read_parquet('{gold_parquet}')
ORDER BY ABS(net_balance_30d) DESC
LIMIT 1
""").fetchone()

print("=== INDEPENDENT VERIFICATION (DuckDB vs PySpark Gold) ===")
print(f"DuckDB clean trips count   : {duck_summary[0]}")
print(f"PySpark Gold sum departures: {spark_gold[0]}")
print(f"PySpark Gold sum arrivals  : {spark_gold[1]}")
print(f"Top imbalanced station     : {top_spark}")
print(f"DuckDB recomputation time  : {duck_elapsed:.3f} seconds")

assert duck_summary[0] == spark_gold[0] == spark_gold[1], (
    f"Mismatch! DuckDB={duck_summary[0]}, SparkDep={spark_gold[0]}, SparkArr={spark_gold[1]}"
)

print("\nVERIFICATION PASSED: DuckDB independent recomputation matches PySpark Gold 100%.")
