"""Core Iceberg lab only. Uses Polaris because the existing table is registered there.
Run without arguments to inspect; --complete performs the missing core steps once.
Credentials are loaded from the process environment, never written in this script.
"""
import json
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

bucket = os.environ["KUBERNETES_NAMESPACE"]
endpoint = os.environ["AWS_S3_ENDPOINT"].strip()
if not endpoint.startswith(("http://", "https://")):
    endpoint = "https://" + endpoint
spark = (SparkSession.builder.appName("lab-iceberg-core").master("local[*]")
    .config("spark.driver.memory", "512m")
    .config("spark.executor.memory", "512m")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{bucket}/warehouse")
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", "http://polaris:8181/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", bucket)
    .config("spark.sql.catalog.polaris.credential", os.environ["POLARIS_DEV_CREDENTIAL"])
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
table = "polaris.silver.orders"
def rows(sql):
    return [r.asDict(recursive=True) for r in spark.sql(sql).collect()]
def output(label, data):
    print(label + " " + json.dumps(data, default=str), flush=True)
def files():
    return {r["file_path"] for r in rows(f"SELECT file_path FROM {table}.files")}
try:
    output("SPARK", spark.version)
    output("NAMESPACES", rows("SHOW NAMESPACES IN lab"))
    output("TABLES", rows("SHOW TABLES IN polaris.silver"))
    before = rows(f"SELECT count(*) AS orders, sum(quantity) AS quantity FROM {table}")[0]
    output("BEFORE", before)
    output("SCHEMA_BEFORE", spark.table(table).schema.simpleString())
    snapshots = rows(f"SELECT snapshot_id, parent_id, operation, committed_at FROM {table}.snapshots ORDER BY committed_at")
    output("SNAPSHOTS_BEFORE", snapshots)
    output("FILES_BEFORE", rows(f"SELECT file_path, file_format, record_count, file_size_in_bytes FROM {table}.files"))
    if "--complete" not in sys.argv and "--resume-after-append" not in sys.argv:
        output("INSPECTION", "OK")
    else:
        resume = "--resume-after-append" in sys.argv
        assert before["orders"] == (2833 if resume else 2830), "Unexpected baseline. Inspect before writing."
        assert "source" not in spark.table(table).columns, "Schema step already done; do not repeat writes."
        original_files = files()
        first_snapshot = snapshots[0]["snapshot_id"]
        previous_snapshot = snapshots[-2 if resume else -1]["snapshot_id"]
        stg_orders = spark.table(table)
        output("SAMPLE", [r.asDict() for r in stg_orders.limit(5).collect()])
        new_orders = stg_orders.limit(3).withColumn("order_id", F.expr("uuid()"))
        if not resume:
            new_orders.writeTo(table).append()
        appended = spark.table(table).count()
        output("AFTER_THREE_ORDERS", appended)
        assert appended == 2833
        assert original_files <= files(), "Original files must remain."
        first_count = rows(f"SELECT count(*) AS orders FROM {table} VERSION AS OF {first_snapshot}")[0]["orders"]
        previous_count = rows(f"SELECT count(*) AS orders FROM {table} VERSION AS OF {previous_snapshot}")[0]["orders"]
        output("TIME_TRAVEL", {"first_snapshot": first_snapshot, "first_count": first_count, "before_batch_snapshot": previous_snapshot, "before_batch_count": previous_count, "after_batch_count": appended})
        assert first_count == 2829 and previous_count == 2830
        before_schema_files = files()
        spark.sql(f"ALTER TABLE {table} ADD COLUMN source STRING")
        output("SCHEMA_AFTER", rows(f"DESCRIBE {table}"))
        assert files() == before_schema_files, "Schema evolution must not rewrite data files."
        output("SCHEMA_REWROTE_DATA_FILES", False)
        spark.sql(f"INSERT INTO {table} SELECT order_id, user_id, ordered_at, quantity, product, 'spark' FROM {table} LIMIT 1")
        final = rows(f"SELECT count(*) AS orders, sum(quantity) AS quantity FROM {table}")[0]
        output("FINAL", final)
        assert final["orders"] == appended + 1
        output("SOURCE_COUNTS", rows(f"SELECT source, count(*) AS orders FROM {table} GROUP BY source"))
        output("SNAPSHOTS_AFTER", rows(f"SELECT snapshot_id, parent_id, operation, committed_at FROM {table}.snapshots ORDER BY committed_at"))
        output("FILES_AFTER", rows(f"SELECT file_path, file_format, record_count, file_size_in_bytes FROM {table}.files"))
        output("METADATA_LOG", rows(f"SELECT timestamp, file FROM {table}.metadata_log_entries ORDER BY timestamp"))
        parquet = f"s3a://{bucket}/silver/spark/orders.parquet"
        output("PLAIN_PARQUET_COUNT", spark.read.parquet(parquet).count())
        output("COMPARISON", "Parquet stores rows in files. Iceberg adds schemas, manifests and snapshots. Time travel resolves the chosen snapshot and its existing data files; it requires those files to remain available. Schema evolution updates table metadata without rewriting existing files. A catalog coordinates the current metadata pointer for atomic commits across engines.")
        output("ADAPTATIONS", "Existing table kept; all writes use Polaris to preserve its catalog pointer. The SQL insert intentionally follows the lab, reusing an existing order_id. Exercises and warehouse deletion are excluded; warehouse is retained for Polaris/Trino.")
        output("CORE_LAB", "OK")
finally:
    spark.stop()
