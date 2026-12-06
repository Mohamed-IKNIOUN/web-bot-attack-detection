"""Quick look at the Silver tables (same role as check_bronze.py)."""
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("check_silver")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .getOrCreate())

for name, path in [("silver_access_logs", "s3a://silver/access_logs"),
                   ("silver_csic_requests", "s3a://silver/csic_requests")]:
    df = spark.read.format("hudi").load(path)
    df = df.drop(*[c for c in df.columns if c.startswith("_hoodie")])
    print(f"== {name}: {df.count()} rows")
    df.printSchema()
    df.show(5, truncate=60)