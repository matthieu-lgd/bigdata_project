# Evidence Directory

Place your numbered Onyxia screenshots here before pushing:

- `01_s3_bucket.png` — `aws s3 ls` showing raw (`bronze/`) and processed (`warehouse/`, `gold_parquet/`) objects, with visible Onyxia ID/namespace and `date`.
- `02_spark_silver_quality.png` — Terminal output of `02_bronze_to_silver_spark.py` showing the Data Quality Audit counts, with visible Onyxia ID/namespace and `date`.
- `03_spark_gold_results.png` — Terminal output of `03_silver_to_gold_spark.py` showing the top 10 rebalancing stations and morning peak flows, with visible Onyxia ID/namespace and `date`.
- `04_duckdb_verification.png` — Terminal output of `04_verify_duckdb.py` confirming `VERIFICATION PASSED` and execution timing, with visible Onyxia ID/namespace and `date`.
