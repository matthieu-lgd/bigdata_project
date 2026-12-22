#!/usr/bin/env bash
set -euo pipefail

PYTHON_BIN="python3"

# Onyxia pods upgraded to Spark >= 4.2 (e.g. 4.3.0) lack a compatible Apache Iceberg runtime.
# When detected, use an isolated Spark 4.1.4 venv so Iceberg 4.1_2.13:1.11.0 runs cleanly.
SPARK_VER=$(python3 -c "import pyspark; print(pyspark.__version__)" 2>/dev/null || echo "")
if [[ "$SPARK_VER" =~ ^4\.[2-9] ]]; then
    echo "Detected PySpark $SPARK_VER (no official Iceberg runtime yet). Setting up Spark 4.1.4 venv..."
    VENV_DIR="/tmp/venv-spark41"
    if [[ ! -x "$VENV_DIR/bin/python" ]]; then
        python3 -m venv "$VENV_DIR"
        "$VENV_DIR/bin/pip" install --quiet --upgrade pip
        "$VENV_DIR/bin/pip" install --quiet "pyspark==4.1.4" duckdb
    fi
    unset SPARK_HOME
    if [[ -n "${PYTHONPATH:-}" ]]; then
        PYTHONPATH=$(echo "$PYTHONPATH" | tr ':' '\n' | grep -v '/opt/spark' | paste -sd ':' -)
        export PYTHONPATH
    fi
    PYTHON_BIN="$VENV_DIR/bin/python"
fi

echo "=== [1/4] Generating dataset and uploading to Onyxia S3 ==="
"$PYTHON_BIN" src/01_generate_and_upload_s3.py

echo "=== [2/4] Running PySpark Bronze -> Silver (Iceberg + Data Quality Audit) ==="
"$PYTHON_BIN" src/02_bronze_to_silver_spark.py

echo "=== [3/4] Running PySpark Silver -> Gold (Analytical Aggregations) ==="
"$PYTHON_BIN" src/03_silver_to_gold_spark.py

echo "=== [4/4] Running DuckDB Independent Verification & Benchmark ==="
"$PYTHON_BIN" src/04_verify_duckdb.py

echo "=== Pipeline completed successfully ==="
