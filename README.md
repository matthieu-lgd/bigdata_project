# Urban Bike-Sharing Fleet Rebalancing Pipeline (Big Data Project)

- **Authors:** LEGRAND Matthieu, CAUCHY Florian (Gr06)
- **Prerequisites:** Python 3.11+, Java 8+, PySpark 3.5.3 (with Apache Iceberg 1.5.2), `duckdb` 2.0.1. Runs **100% locally without Onyxia** (and optionally supports Onyxia S3 if `KUBERNETES_NAMESPACE` and `AWS_S3_ENDPOINT` are set).
- **Dataset:** Synthetic Urban Bike-Sharing Telemetry (`stations.csv` + `trips.csv`), generated deterministically (`seed=42`) by `src/01_generate_and_upload_s3.py`, license MIT, generated on 2026-12-21, total size **2.19 MB** (within the 1 MB - 5 MB constraint).
- **Problem statement:** Urban bike-sharing networks suffer from asymmetric commuter flows between residential and business districts during rush hours. How can we quantify and clean telemetry anomalies in a Lakehouse pipeline to identify which stations experience chronic net deficits or surpluses and require priority truck rebalancing?
- **Lakehouse paths (local mode, default):**
  - Raw (Bronze): `lakehouse/bronze/stations.csv` and `lakehouse/bronze/trips.csv`
  - Processed (Silver & Gold Iceberg): `lakehouse/warehouse/` (`project_silver.*` and `project_gold.*`)
  - Verification Parquet exports: `lakehouse/silver_parquet/` and `lakehouse/gold_parquet/`
- **Procedure for reproduction:**
  1. Clone the repository and create/activate a Python virtual environment with `pyspark==3.5.3` and `duckdb`.
  2. Run the full pipeline: `python src/run_pipeline.py` (or run scripts `01` to `04` sequentially).
  3. To restart cleanly, delete `data_raw/` and `lakehouse/` and re-run `python src/run_pipeline.py`.
