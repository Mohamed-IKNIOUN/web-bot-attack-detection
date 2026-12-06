"""Structured Streaming: requests per IP in sliding windows, with a watermark.  Issue #21.
"""
import argparse
import os

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from bronze_to_silver import COMMON_DIR, LOG_SCHEMA   # also puts spark/common on sys.path
from log_parser import parse_line
from silver_to_gold import build_spark                # same MinIO / Hudi settings

DEFAULT_TOPICS = {"apache": "acces_web", "json": "web-access-logs"}
IP_WINDOWS_OUT = "s3a://gold/streaming/ip_windows"
IP_WINDOWS_CHECKPOINT = "s3a://gold/_checkpoints/ip_windows"

ERROR_BURST_MIN_REQUESTS = 20
ERROR_BURST_MIN_RATE = 0.30

# fields of src/producer/simulator.py events that we use
JSON_SCHEMA = StructType([
    StructField("timestamp", StringType()),
    StructField("client_ip", StringType()),
    StructField("method", StringType()),
    StructField("path", StringType()),
    StructField("status_code", IntegerType()),
])


def read_events(spark, fmt, bootstrap, topic, from_beginning):
    """Kafka -> normalised events: ip, ts (event time), method, url, status."""
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest" if from_beginning else "latest")
           .option("failOnDataLoss", "false")
           .load())
    value = F.col("value").cast("string")

    if fmt == "apache":
        parse = F.udf(lambda line: parse_line(line) if line is not None else None, LOG_SCHEMA)
        events = (raw.select(parse(value).alias("p")).where(F.col("p").isNotNull())
                  .select("p.ip", "p.ts", "p.method", "p.url", "p.status"))
    else:
        events = (raw.select(F.from_json(value, JSON_SCHEMA).alias("j"))
                  .where(F.col("j").isNotNull())
                  .select(F.col("j.client_ip").alias("ip"),
                          F.to_timestamp("j.timestamp").alias("ts"),
                          F.col("j.method").alias("method"),
                          F.col("j.path").alias("url"),
                          F.col("j.status_code").alias("status")))
    return events.where(F.col("ts").isNotNull() & F.col("ip").isNotNull())


def windowed_counts(events, window, slide, watermark, burst_threshold):
    """Requests per IP in sliding event-time windows."""
    agg = (events.withWatermark("ts", watermark)
           .groupBy(F.window("ts", window, slide).alias("w"), "ip")
           .agg(F.count(F.lit(1)).alias("requests"),
                F.sum(F.when(F.col("status") >= 400, 1).otherwise(0)).cast("long")
                 .alias("error_requests"),
                F.sum(F.when(F.upper("method") == "POST", 1).otherwise(0)).cast("long")
                 .alias("post_requests")))
    error_rate = F.col("error_requests") / F.col("requests")
    return agg.select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
        "ip", "requests", "error_requests", "post_requests",
        error_rate.alias("error_rate"),
        (F.col("requests") >= burst_threshold).alias("is_burst"),
        ((F.col("requests") >= ERROR_BURST_MIN_REQUESTS)
         & (error_rate >= ERROR_BURST_MIN_RATE)).alias("is_error_burst"))


def start_sink(result, sink, trigger):
    if sink == "console":
        alerts = result.where("is_burst OR is_error_burst")
        return (alerts.writeStream.outputMode("update").format("console")
                .option("truncate", "false").option("numRows", "30")
                .trigger(processingTime=trigger).start())
    return (result.writeStream.outputMode("append").format("parquet")
            .option("path", IP_WINDOWS_OUT)
            .option("checkpointLocation", IP_WINDOWS_CHECKPOINT)
            .trigger(processingTime=trigger).start())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--format", choices=["apache", "json"], default="apache")
    ap.add_argument("--topic", default="", help="default depends on --format")
    ap.add_argument("--sink", choices=["console", "parquet"], default="console")
    ap.add_argument("--window", default="1 minute")
    ap.add_argument("--slide", default="10 seconds")
    ap.add_argument("--watermark", default="2 minutes")
    ap.add_argument("--burst-threshold", type=int, default=100)
    ap.add_argument("--trigger", default="10 seconds", help="micro-batch interval")
    ap.add_argument("--from-beginning", action="store_true",
                    help="read the topic from the start (replay) instead of only new messages")
    ap.add_argument("--timeout", type=int, default=0, help="stop after N seconds (0 = run until stopped)")
    args = ap.parse_args()

    topic = args.topic or DEFAULT_TOPICS[args.format]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

    spark = build_spark()
    spark.sparkContext.addPyFile(os.path.join(COMMON_DIR, "log_parser.py"))
    spark.sparkContext.setLogLevel("WARN")

    events = read_events(spark, args.format, bootstrap, topic, args.from_beginning)
    result = windowed_counts(events, args.window, args.slide, args.watermark, args.burst_threshold)

    print(f"streaming: topic={topic} format={args.format} kafka={bootstrap} "
          f"window={args.window}/{args.slide} watermark={args.watermark} sink={args.sink}")
    query = start_sink(result, args.sink, args.trigger)
    if args.timeout:
        query.awaitTermination(args.timeout)
        query.stop()
    else:
        query.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()