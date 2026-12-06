"""Bronze -> Silver (Apache Hudi).  Issue #17.
"""
import argparse
import os
import sys

COMMON_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "common")
sys.path.insert(0, COMMON_DIR)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from csic_parser import SILVER_COLUMNS as CSIC_COLUMNS, load_csic
from log_parser import parse_line

BRONZE_ACCESS = "s3a://bronze/access_logs"
SILVER_ACCESS = "s3a://silver/access_logs"
SILVER_CSIC = "s3a://silver/csic_requests"
REJECTED_ACCESS = "s3a://silver/_rejected/access_logs"

# Fields returned by log_parser.parse_line (same names, same types).
LOG_SCHEMA = StructType([
    StructField("ip", StringType()),
    StructField("ts", TimestampType()),
    StructField("method", StringType()),
    StructField("url", StringType()),
    StructField("protocol", StringType()),
    StructField("status", IntegerType()),
    StructField("bytes", LongType()),
    StructField("referrer", StringType()),
    StructField("user_agent", StringType()),
])

# Fields returned by csic_parser.parse_row, in SILVER_COLUMNS order.
CSIC_TYPES = {
    "method": StringType(), "url": StringType(), "user_agent": StringType(),
    "cookie": StringType(), "content_type": StringType(),
    "content_length": IntegerType(), "body": StringType(), "label": IntegerType(),
}
CSIC_SCHEMA = StructType(
    [StructField("request_id", StringType(), False)]
    + [StructField(c, CSIC_TYPES[c]) for c in CSIC_COLUMNS]
)


def build_spark():
    return (SparkSession.builder.appName("bronze_to_silver")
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
            # Same instant everywhere; small container -> few shuffle partitions
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())


def hudi_options(table, key, precombine, partition=None):
    opts = {
        "hoodie.table.name": table,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.upsert.shuffle.parallelism": "8",
        "hoodie.insert.shuffle.parallelism": "8",
    }
    if partition:
        opts["hoodie.datasource.write.partitionpath.field"] = partition
        opts["hoodie.datasource.write.hive_style_partitioning"] = "true"
    else:
        opts["hoodie.datasource.write.partitionpath.field"] = ""
        opts["hoodie.datasource.write.keygenerator.class"] = \
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    return opts


def write_hudi(df, path, options):
    df.write.format("hudi").options(**options).mode("append").save(path)


# --------------------------------------------------------------------------
# silver_access_logs
# --------------------------------------------------------------------------
def transform_access_logs(bronze):
    """raw_line -> (silver rows, rejected rows). Pure DataFrame logic."""
    parse_udf = F.udf(lambda line: parse_line(line) if line is not None else None,
                      LOG_SCHEMA)
    parsed = bronze.withColumn("p", parse_udf("raw_line"))

    rejected = parsed.where(F.col("p").isNull()).select("raw_line", "kafka_ts")

    silver = (parsed.where(F.col("p").isNotNull())
              .select("p.*", "raw_line")
              # data dictionary: "-" -> NULL for optional text fields
              .withColumn("user_agent",
                          F.when(F.col("user_agent").isin("-", ""), None)
                           .otherwise(F.col("user_agent")))
              # hostname comes from client_hostname.csv (not joined yet) -> NULL
              .withColumn("hostname", F.lit(None).cast("string"))
              # Hudi bookkeeping: key = hash of the exact line, partition = day
              .withColumn("record_key", F.sha2(F.col("raw_line"), 256))
              .withColumn("dt", F.date_format("ts", "yyyy-MM-dd"))
              .drop("raw_line"))
    return silver, rejected


def run_access_logs(spark):
    bronze = spark.read.parquet(BRONZE_ACCESS)
    silver, rejected = transform_access_logs(bronze)

    rejected.write.mode("overwrite").parquet(REJECTED_ACCESS)
    write_hudi(silver, SILVER_ACCESS,
               hudi_options("silver_access_logs", "record_key", "ts", "dt"))

    out = spark.read.format("hudi").load(SILVER_ACCESS)
    print("silver_access_logs rows:", out.count())
    print("rejected lines:", spark.read.parquet(REJECTED_ACCESS).count())


# --------------------------------------------------------------------------
# silver_csic_requests
# --------------------------------------------------------------------------
def run_csic(spark, csv_path):
    records = load_csic(csv_path)   # skips rows without a valid label
    # request_id: row position in the file -> unique and reproducible,
    # so re-running upserts the same rows instead of adding new ones.
    rows = [(f"csic-{i:06d}",) + tuple(r[c] for c in CSIC_COLUMNS)
            for i, r in enumerate(records)]
    df = spark.createDataFrame(rows, CSIC_SCHEMA)

    write_hudi(df, SILVER_CSIC,
               hudi_options("silver_csic_requests", "request_id", "request_id"))

    out = spark.read.format("hudi").load(SILVER_CSIC)
    print("silver_csic_requests rows:", out.count())
    out.groupBy("label").count().show()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["access", "csic", "all"], default="all")
    ap.add_argument("--csic-path", default="/data/raw/csic/csic_database.csv")
    args = ap.parse_args()

    spark = build_spark()
    # python workers must be able to import the parser used inside the UDF
    spark.sparkContext.addPyFile(os.path.join(COMMON_DIR, "log_parser.py"))

    if args.only in ("access", "all"):
        run_access_logs(spark)
    if args.only in ("csic", "all"):
        run_csic(spark, args.csic_path)
    spark.stop()


if __name__ == "__main__":
    main()