"""
02_bronze_to_silver_spark.py
Reads raw Bronze CSV files from Onyxia S3, performs a detailed data quality audit,
cleans anomalies, and writes Iceberg tables into the Silver layer.
"""

import os
import sys
import time
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

sys.path.insert(0, os.path.dirname(__file__))
from config import create_spark_session, get_paths

t0 = time.time()
paths = get_paths()
spark = create_spark_session("BigDataProject-BronzeToSilver")

print(f"=== Running Bronze -> Silver (mode: {paths['mode']}) ===")

# 1. Read Bronze Stations
stations_schema = StructType([
    StructField("station_id", IntegerType(), False),
    StructField("station_name", StringType(), True),
    StructField("district", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

df_stations_raw = (
    spark.read.option("header", True)
    .schema(stations_schema)
    .csv(f"{paths['bronze']}/stations.csv")
)

# 2. Read Bronze Trips
trips_schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("start_time", StringType(), True),
    StructField("end_time", StringType(), True),
    StructField("duration_sec", IntegerType(), True),
    StructField("start_station_id", IntegerType(), True),
    StructField("end_station_id", IntegerType(), True),
    StructField("bike_type", StringType(), True),
    StructField("user_type", StringType(), True),
])

df_trips_raw = (
    spark.read.option("header", True)
    .schema(trips_schema)
    .csv(f"{paths['bronze']}/trips.csv")
    .cache()
)

raw_count = df_trips_raw.count()

# 3. Data Quality Audit (quantify each anomaly before cleaning)
dup_count = raw_count - df_trips_raw.dropDuplicates(["trip_id"]).count()
neg_zero_dur = df_trips_raw.filter(F.col("duration_sec") <= 0).count()
extreme_dur = df_trips_raw.filter(F.col("duration_sec") > 86400).count()
null_end_st = df_trips_raw.filter(F.col("end_station_id").isNull()).count()

valid_station_ids = df_stations_raw.select(F.col("station_id").alias("valid_sid"))
orphan_end_st = (
    df_trips_raw.filter(F.col("end_station_id").isNotNull())
    .join(valid_station_ids, df_trips_raw.end_station_id == valid_station_ids.valid_sid, "left_anti")
    .count()
)

print("\n--- DATA QUALITY AUDIT (BRONZE) ---")
print(f"Total raw trip rows           : {raw_count}")
print(f"Duplicate trip_id rows        : {dup_count}")
print(f"Negative or zero duration     : {neg_zero_dur}")
print(f"Extreme duration (> 24h)      : {extreme_dur}")
print(f"Missing end_station_id (NULL) : {null_end_st}")
print(f"Orphan end_station_id         : {orphan_end_st}")

# 4. Cleaning & Silver Transformations
df_trips_clean = (
    df_trips_raw
    .dropDuplicates(["trip_id"])
    .filter((F.col("duration_sec") >= 60) & (F.col("duration_sec") <= 86400))
    .filter(F.col("start_station_id").isNotNull() & F.col("end_station_id").isNotNull())
    .join(valid_station_ids.alias("vs_start"), F.col("start_station_id") == F.col("vs_start.valid_sid"), "inner")
    .drop("valid_sid")
    .join(valid_station_ids.alias("vs_end"), F.col("end_station_id") == F.col("vs_end.valid_sid"), "inner")
    .drop("valid_sid")
    .withColumn("start_ts", F.to_timestamp("start_time", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("end_ts", F.to_timestamp("end_time", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("trip_date", F.to_date("start_ts"))
    .withColumn("start_hour", F.hour("start_ts"))
    .withColumn("is_weekend", F.dayofweek("start_ts").isin([1, 7]))
    .drop("start_time", "end_time")
)

clean_count = df_trips_clean.count()
print(f"Clean Silver trip rows        : {clean_count} (Dropped {raw_count - clean_count} anomalous rows)")

# 5. Write Iceberg Silver Tables
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.project_silver")

df_stations_raw.writeTo("lakehouse.project_silver.stations").createOrReplace()
df_trips_clean.writeTo("lakehouse.project_silver.trips").createOrReplace()

# Also export Silver trips as Parquet for independent DuckDB verification
df_trips_clean.write.mode("overwrite").parquet(f"{paths['silver_parquet']}/trips")
df_stations_raw.write.mode("overwrite").parquet(f"{paths['silver_parquet']}/stations")

elapsed = time.time() - t0
print(f"\nSilver layer written successfully in {elapsed:.2f} seconds.")
spark.stop()
