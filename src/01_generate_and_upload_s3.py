"""
01_generate_and_upload_s3.py
Generates a realistic synthetic urban bike-sharing dataset (~2.5 MB total)
with controlled data quality anomalies, saves locally, and uploads to Onyxia S3.
"""

import csv
import os
import random
import shutil
import subprocess
from datetime import datetime, timedelta

# Deterministic seed for reproducibility
random.seed(42)

OUTPUT_DIR = "data_raw"
os.makedirs(OUTPUT_DIR, exist_ok=True)

NUM_STATIONS = 120
NUM_TRIPS = 28000  # ~2.5 MB CSV

DISTRICTS = [
    "Centre", "Nord", "Sud", "Est", "Ouest",
    "Gare", "Universite", "TechPark", "Riverside", "OldTown"
]

# 1. Generate stations.csv
stations_path = os.path.join(OUTPUT_DIR, "stations.csv")
stations = []
for sid in range(1, NUM_STATIONS + 1):
    district = DISTRICTS[(sid - 1) % len(DISTRICTS)]
    capacity = random.choice([15, 20, 25, 30, 40, 50])
    lat = round(48.80 + random.uniform(0.0, 0.12), 6)
    lon = round(2.25 + random.uniform(0.0, 0.18), 6)
    stations.append({
        "station_id": sid,
        "station_name": f"Station_{district}_{sid:03d}",
        "district": district,
        "capacity": capacity,
        "latitude": lat,
        "longitude": lon,
    })

with open(stations_path, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=["station_id", "station_name", "district", "capacity", "latitude", "longitude"]
    )
    writer.writeheader()
    writer.writerows(stations)

# 2. Generate trips.csv (~2.5 MB) with realistic data quality anomalies
trips_path = os.path.join(OUTPUT_DIR, "trips.csv")
base_date = datetime(2026, 10, 1, 0, 0, 0)

# Popular commuter stations (create realistic imbalance: residential -> TechPark/Centre)
residential_ids = [s["station_id"] for s in stations if s["district"] in ("Nord", "Sud", "OldTown")]
business_ids = [s["station_id"] for s in stations if s["district"] in ("Centre", "TechPark", "Gare")]
all_ids = [s["station_id"] for s in stations]

rows = []
anomalies_stats = {
    "duplicates": 0,
    "negative_or_zero_duration": 0,
    "extreme_duration_gt_24h": 0,
    "missing_end_station": 0,
    "orphan_station_id": 0,
}

for i in range(1, NUM_TRIPS + 1):
    trip_id = f"TRP-{i:06d}"
    day_offset = random.randint(0, 29)
    hour = random.choices(
        range(24),
        weights=[1, 1, 1, 1, 1, 2, 4, 8, 12, 10, 6, 5, 7, 6, 5, 6, 8, 12, 11, 7, 5, 3, 2, 1],
        k=1
    )[0]
    minute = random.randint(0, 59)
    second = random.randint(0, 59)
    start_dt = base_date + timedelta(days=day_offset, hours=hour, minutes=minute, seconds=second)

    # Morning rush: residential -> business; Evening rush: business -> residential
    if 7 <= hour <= 10 and random.random() < 0.70:
        start_st = random.choice(residential_ids)
        end_st = random.choice(business_ids)
    elif 17 <= hour <= 20 and random.random() < 0.70:
        start_st = random.choice(business_ids)
        end_st = random.choice(residential_ids)
    else:
        start_st = random.choice(all_ids)
        end_st = random.choice(all_ids)

    duration_sec = int(random.gauss(960, 420))
    if duration_sec < 120:
        duration_sec = random.randint(120, 480)

    user_type = random.choices(["subscriber", "casual"], weights=[0.75, 0.25], k=1)[0]
    bike_type = random.choices(["classic", "electric"], weights=[0.60, 0.40], k=1)[0]

    # Inject controlled data quality issues (~3.5% of rows)
    r = random.random()
    if r < 0.008:
        # Negative or zero duration (sensor/clock glitch)
        duration_sec = random.choice([0, -45, -180, -600])
        anomalies_stats["negative_or_zero_duration"] += 1
    elif r < 0.014:
        # Extreme duration > 24h (unreturned bike)
        duration_sec = random.randint(90000, 250000)
        anomalies_stats["extreme_duration_gt_24h"] += 1
    elif r < 0.022:
        # Missing end_station_id
        end_st = ""
        anomalies_stats["missing_end_station"] += 1
    elif r < 0.028:
        # Orphan station_id (not in stations.csv)
        end_st = random.choice([999, 888, 9999])
        anomalies_stats["orphan_station_id"] += 1

    end_dt = start_dt + timedelta(seconds=max(duration_sec, 0))

    row = {
        "trip_id": trip_id,
        "start_time": start_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "end_time": end_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": duration_sec,
        "start_station_id": start_st,
        "end_station_id": end_st,
        "bike_type": bike_type,
        "user_type": user_type,
    }
    rows.append(row)

    # Inject ~0.7% exact duplicates
    if random.random() < 0.007:
        rows.append(row.copy())
        anomalies_stats["duplicates"] += 1

with open(trips_path, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=[
            "trip_id", "start_time", "end_time", "duration_sec",
            "start_station_id", "end_station_id", "bike_type", "user_type"
        ]
    )
    writer.writeheader()
    writer.writerows(rows)

stations_size_kb = os.path.getsize(stations_path) / 1024
trips_size_mb = os.path.getsize(trips_path) / (1024 * 1024)
total_mb = (os.path.getsize(stations_path) + os.path.getsize(trips_path)) / (1024 * 1024)

print(f"Generated {stations_path}: {len(stations)} rows ({stations_size_kb:.1f} KB)")
print(f"Generated {trips_path}: {len(rows)} rows ({trips_size_mb:.2f} MB)")
print(f"Total raw dataset size: {total_mb:.2f} MB (Constraint: 1 MB - 5 MB)")
print("Injected anomalies summary:", anomalies_stats)

# 3. Upload to Onyxia S3 if running inside Onyxia cluster, otherwise stage to local Bronze layer
bucket = os.environ.get("KUBERNETES_NAMESPACE")
if bucket and os.environ.get("AWS_S3_ENDPOINT"):
    s3_prefix = f"s3://{bucket}/project/bronze"
    print(f"Uploading raw files to {s3_prefix}/ ...")
    subprocess.run(["aws", "s3", "cp", stations_path, f"{s3_prefix}/stations.csv"], check=True)
    subprocess.run(["aws", "s3", "cp", trips_path, f"{s3_prefix}/trips.csv"], check=True)
    subprocess.run(["aws", "s3", "ls", f"{s3_prefix}/"], check=True)
    print("Upload to Onyxia S3 complete.")
else:
    bronze_dir = os.path.join("lakehouse", "bronze")
    os.makedirs(bronze_dir, exist_ok=True)
    shutil.copy2(stations_path, os.path.join(bronze_dir, "stations.csv"))
    shutil.copy2(trips_path, os.path.join(bronze_dir, "trips.csv"))
    print(f"Local mode (without Onyxia): staged raw files to {os.path.abspath(bronze_dir)}")
