"""
Cross-platform pipeline runner (Windows, Linux, macOS).
Executes steps 01 through 04 sequentially using the current Python interpreter.
"""

import os
import subprocess
import sys

STEPS = [
    ("1/4", "Generating dataset and staging Bronze layer", "src/01_generate_and_upload_s3.py"),
    ("2/4", "Running PySpark Bronze -> Silver (Iceberg + Data Quality Audit)", "src/02_bronze_to_silver_spark.py"),
    ("3/4", "Running PySpark Silver -> Gold (Analytical Aggregations)", "src/03_silver_to_gold_spark.py"),
    ("4/4", "Running DuckDB Independent Verification & Benchmark", "src/04_verify_duckdb.py"),
]

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
os.chdir(project_root)

for num, desc, script in STEPS:
    print(f"\n=== [{num}] {desc} ===")
    subprocess.run([sys.executable, script], check=True)

print("\n=== Pipeline completed successfully ===")
