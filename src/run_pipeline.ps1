$ErrorActionPreference = "Stop"

$PythonExe = if (Test-Path ".venv\Scripts\python.exe") { ".venv\Scripts\python.exe" } else { "python" }

Write-Host "=== [1/4] Generating dataset and staging Bronze layer ===" -ForegroundColor Cyan
& $PythonExe src/01_generate_and_upload_s3.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== [2/4] Running PySpark Bronze -> Silver (Iceberg + Data Quality Audit) ===" -ForegroundColor Cyan
& $PythonExe src/02_bronze_to_silver_spark.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== [3/4] Running PySpark Silver -> Gold (Analytical Aggregations) ===" -ForegroundColor Cyan
& $PythonExe src/03_silver_to_gold_spark.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== [4/4] Running DuckDB Independent Verification & Benchmark ===" -ForegroundColor Cyan
& $PythonExe src/04_verify_duckdb.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== Pipeline completed successfully ===" -ForegroundColor Green
