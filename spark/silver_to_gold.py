"""Silver -> Gold: behaviour features per IP (gold_ip_behavior).  Issue #18.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_ACCESS = "s3a://silver/access_logs"
GOLD_IP_BEHAVIOR = "s3a://gold/ip_behavior"

GOLD_COLUMNS = [
    "ip", "total_requests", "unique_urls", "get_requests", "post_requests",
    "error_requests", "avg_bytes", "requests_per_minute", "unique_user_agents",
]


def build_spark():
    return (SparkSession.builder.appName("silver_to_gold")
            .config("spark.hadoop.fs.s3a.endpoint",
                    os.environ.get("S3_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key",
                    os.environ.get("MINIO_ROOT_USER", "minioadmin"))
            .config("spark.hadoop.fs.s3a.secret.key",
                    os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            # Hudi
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())


def compute_ip_behavior(silver):
    """silver_access_logs -> gold_ip_behavior (one row per ip). Pure DataFrame logic."""
    agg = silver.groupBy("ip").agg(
        F.count(F.lit(1)).alias("total_requests"),
        F.countDistinct("url").alias("unique_urls"),
        F.sum(F.when(F.upper("method") == "GET", 1).otherwise(0))
         .cast("long").alias("get_requests"),
        F.sum(F.when(F.upper("method") == "POST", 1).otherwise(0))
         .cast("long").alias("post_requests"),
        F.sum(F.when(F.col("status").between(400, 599), 1).otherwise(0))
         .cast("long").alias("error_requests"),
        F.avg("bytes").alias("avg_bytes"),
        F.countDistinct("user_agent").alias("unique_user_agents"),
        F.min("ts").alias("_first_ts"),
        F.max("ts").alias("_last_ts"),
    )
    active_minutes = (F.unix_timestamp("_last_ts") - F.unix_timestamp("_first_ts")) / 60.0
    return (agg
            .withColumn("requests_per_minute",
                        F.col("total_requests") / F.greatest(active_minutes, F.lit(1.0)))
            .select(*GOLD_COLUMNS))


def write_gold(df, path):
    opts = {
        "hoodie.table.name": "gold_ip_behavior",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "ip",
        "hoodie.datasource.write.precombine.field": "computed_at",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.keygenerator.class":
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.upsert.shuffle.parallelism": "8",
        "hoodie.insert.shuffle.parallelism": "8",
    }
    (df.withColumn("computed_at", F.current_timestamp())
       .write.format("hudi").options(**opts).mode("append").save(path))


def main():
    spark = build_spark()

    silver = spark.read.format("hudi").load(SILVER_ACCESS)
    silver_rows = silver.count()

    gold = compute_ip_behavior(silver)
    write_gold(gold, GOLD_IP_BEHAVIOR)

    out = spark.read.format("hudi").load(GOLD_IP_BEHAVIOR)
    print("silver_access_logs rows:", silver_rows)
    print("gold_ip_behavior rows (distinct IPs):", out.count())
    total = out.agg(F.sum("total_requests")).first()[0]
    print("sum(total_requests):", total,
          "(must equal silver rows)" if total != silver_rows else "OK = silver rows")
    spark.stop()


if __name__ == "__main__":
    main()