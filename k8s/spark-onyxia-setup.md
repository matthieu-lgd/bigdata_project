# Onyxia Kubernetes Environment Notes

This project runs on the ECE Paris Onyxia Kubernetes cluster using a **VSCode-PySpark** service pod.

- **Namespace / Bucket:** `$KUBERNETES_NAMESPACE`
- **Object Storage:** Onyxia S3 (`$AWS_S3_ENDPOINT`) using STS temporary credentials (`TemporaryAWSCredentialsProvider`).
- **Compute:** Local-mode Spark 3.5 inside the Kubernetes pod (2 vCPU / 8 GiB RAM) with Apache Iceberg 1.5.2 and `hadoop-aws` 3.3.4 packages.
- **Verification Engine:** DuckDB >= 1.0 with `httpfs` extension reading directly from S3.
