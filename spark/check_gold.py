"""Quick look at gold_ip_behavior (same role as check_bronze.py / check_silver.py)."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.appName("check_gold")
         .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://minio:9000"))
         .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin"))
         .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"))
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .getOrCreate())

df = spark.read.format("hudi").load("s3a://gold/ip_behavior")
df = df.drop(*[c for c in df.columns if c.startswith("_hoodie")])

print("gold_ip_behavior rows:", df.count())
df.printSchema()
print("-- top 10 IPs by total_requests")
df.orderBy(F.desc("total_requests")).show(10, truncate=40)
print("-- top 10 IPs by requests_per_minute")
df.orderBy(F.desc("requests_per_minute")).show(10, truncate=40)
print("-- IPs with the most errors")
df.orderBy(F.desc("error_requests")).show(10, truncate=40)

silver = spark.read.format("hudi").load("s3a://silver/access_logs")
print("consistency: sum(total_requests) =", df.agg(F.sum("total_requests")).first()[0],
      "| silver rows =", silver.count())