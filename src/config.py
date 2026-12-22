"""
Shared configuration and SparkSession builder for the Urban Bike-Sharing Lakehouse pipeline.
Supports local execution (default, without Onyxia) and optional Onyxia S3 mode.
"""

import glob
import os
import pyspark
from pyspark.sql import SparkSession

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
LOCAL_LAKEHOUSE_DIR = os.path.join(PROJECT_ROOT, "lakehouse")

IS_ONYXIA = bool(
    os.environ.get("KUBERNETES_NAMESPACE") and os.environ.get("AWS_S3_ENDPOINT")
)


def get_paths() -> dict:
    """Return Bronze, Warehouse, and Parquet URIs for local or Onyxia S3 mode."""
    if IS_ONYXIA:
        bucket = os.environ["KUBERNETES_NAMESPACE"]
        base = f"s3a://{bucket}/project"
        duck_base = f"s3://{bucket}/project"
        return {
            "mode": "onyxia_s3",
            "bronze": f"{base}/bronze",
            "duck_bronze": f"{duck_base}/bronze",
            "warehouse": f"{base}/warehouse",
            "silver_parquet": f"{base}/silver_parquet",
            "gold_parquet": f"{base}/gold_parquet",
            "duck_gold_parquet": f"{duck_base}/gold_parquet",
        }

    return {
        "mode": "local",
        "bronze": os.path.join(LOCAL_LAKEHOUSE_DIR, "bronze"),
        "duck_bronze": os.path.join(LOCAL_LAKEHOUSE_DIR, "bronze"),
        "warehouse": os.path.join(LOCAL_LAKEHOUSE_DIR, "warehouse"),
        "silver_parquet": os.path.join(LOCAL_LAKEHOUSE_DIR, "silver_parquet"),
        "gold_parquet": os.path.join(LOCAL_LAKEHOUSE_DIR, "gold_parquet"),
        "duck_gold_parquet": os.path.join(LOCAL_LAKEHOUSE_DIR, "gold_parquet"),
    }


def create_spark_session(app_name: str) -> SparkSession:
    """Create a SparkSession configured with Apache Iceberg 1.5.2."""
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        local_hadoop = os.path.join(PROJECT_ROOT, ".hadoop")
        if os.path.isdir(os.path.join(local_hadoop, "bin")):
            os.environ["HADOOP_HOME"] = local_hadoop
            os.environ["PATH"] = (
                os.path.join(local_hadoop, "bin") + os.pathsep + os.environ.get("PATH", "")
            )

    paths = get_paths()
    spark_ver = pyspark.__version__
    if spark_ver.startswith("4.0"):
        iceberg_pkg = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0"
    elif spark_ver.startswith("4."):
        iceberg_pkg = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
    else:
        iceberg_pkg = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"

    packages = [iceberg_pkg]
    if IS_ONYXIA:
        spark_home = os.environ.get("SPARK_HOME") or os.path.dirname(pyspark.__file__)
        has_hadoop_aws = bool(glob.glob(os.path.join(spark_home, "jars", "*hadoop-aws*.jar")))
        if not has_hadoop_aws:
            hadoop_aws_ver = "3.4.1" if spark_ver.startswith("4.") else "3.3.4"
            packages.append(f"org.apache.hadoop:hadoop-aws:{hadoop_aws_ver}")

    print(f"PySpark {spark_ver} | Packages: {','.join(packages)}")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", ",".join(packages))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", paths["warehouse"])
    )

    if IS_ONYXIA:
        s3_endpoint = f"https://{os.environ['AWS_S3_ENDPOINT']}"
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
