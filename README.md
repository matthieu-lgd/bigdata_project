# Urban Bike-Sharing Fleet Rebalancing Pipeline (Big Data Project)

- **Authors:** LEGRAND Matthieu, [NOM_COLLEGUE Prénom_Collègue]
- **Prerequisites:** Onyxia Kubernetes pod (`vscode-pyspark` with Python 3.10+, PySpark 3.5, `duckdb`, `awscli`, and active Onyxia S3 STS credentials `$AWS_S3_ENDPOINT`, `$KUBERNETES_NAMESPACE`).
- **Dataset:** Synthetic Urban Bike-Sharing Telemetry (`stations.csv` + `trips.csv`), generated deterministically (`seed=42`) by `src/01_generate_and_upload_s3.py`, license MIT, generated on 2026-12-12, total size ~2.2 MB (within the 1 MB - 5 MB constraint).
- **Problem statement:** Urban bike-sharing networks suffer from asymmetric commuter flows between residential and business districts during rush hours. How can we quantify and clean telemetry anomalies in a Lakehouse pipeline to identify which stations experience chronic net deficits or surpluses and require priority truck rebalancing?
- **S3 paths:**
  - Raw (Bronze): `s3://$KUBERNETES_NAMESPACE/project/bronze/stations.csv` and `trips.csv`
  - Processed (Silver & Gold Iceberg): `s3://$KUBERNETES_NAMESPACE/project/warehouse/`
  - Verification Parquet exports: `s3://$KUBERNETES_NAMESPACE/project/silver_parquet/` and `gold_parquet/`
- **Procedure for reproduction:**
  1. Clone the repository and open a terminal on Onyxia (`vscode-pyspark` pod).
  2. Install DuckDB if needed: `pip install duckdb`
  3. Run the full pipeline: `bash src/run_pipeline.sh` (or run scripts `01` to `04` sequentially).
  4. To restart cleanly, delete S3 prefixes (`aws s3 rm --recursive s3://$KUBERNETES_NAMESPACE/project/`) and re-run `bash src/run_pipeline.sh`.
