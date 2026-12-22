#!/usr/bin/env bash
set -euo pipefail

echo "=== [1/4] Generating dataset and uploading to Onyxia S3 ==="
python3 src/01_generate_and_upload_s3.py

echo "=== [2/4] Running PySpark Bronze -> Silver (Iceberg + Data Quality Audit) ==="
python3 src/02_bronze_to_silver_spark.py

echo "=== [3/4] Running PySpark Silver -> Gold (Analytical Aggregations) ==="
python3 src/03_silver_to_gold_spark.py

echo "=== [4/4] Running DuckDB Independent Verification & Benchmark ==="
python3 src/04_verify_duckdb.py

echo "=== Pipeline completed successfully ==="
