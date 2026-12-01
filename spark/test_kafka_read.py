from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test_kafka_read").getOrCreate()

df = (spark.read.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:29092")
      .option("subscribe", "acces_web")
      .option("startingOffsets", "earliest")
      .load())

print("rows in Kafka:", df.count())
df.selectExpr("CAST(value AS STRING) AS raw_line", "timestamp AS kafka_ts") \
  .show(5, truncate=False)