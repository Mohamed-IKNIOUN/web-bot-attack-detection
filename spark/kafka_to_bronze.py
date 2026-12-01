from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("kafka_to_bronze")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .getOrCreate())

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "acces_web")
       .option("startingOffsets", "earliest")
       .load())

# Bronze = the line exactly as received + when Kafka got it. No parsing.
bronze = raw.selectExpr("CAST(value AS STRING) AS raw_line", "timestamp AS kafka_ts")

query = (bronze.writeStream
         .format("parquet")
         .option("path", "s3a://bronze/access_logs")
         .option("checkpointLocation", "s3a://bronze/_checkpoints/access_logs")
         .outputMode("append")
         .trigger(availableNow=True)   # process everything available, then stop
         .start())
query.awaitTermination()