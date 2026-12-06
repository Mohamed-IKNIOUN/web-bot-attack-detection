"""Gold: suspect IP list (gold_suspect_ips).  Issue #19.
"""
from pyspark.sql import functions as F

from silver_to_gold import build_spark   # same MinIO / Hudi settings

SILVER_ACCESS = "s3a://silver/access_logs"
GOLD_IP_BEHAVIOR = "s3a://gold/ip_behavior"
GOLD_SUSPECT_IPS = "s3a://gold/suspect_ips"

MIN_SCORE = 2
RATE_MIN_RPM, RATE_MIN_REQUESTS = 100, 100
ERROR_MIN_RATE, ERROR_MIN_REQUESTS = 0.30, 20
SCRAPING_MIN_URL_RATIO, SCRAPING_MIN_REQUESTS = 0.90, 500
POST_MIN_REQUESTS, POST_MIN_RATIO = 20, 0.50
UA_ROTATION_MIN = 5

CRAWLER_UA_REGEX = (r"(?i)(googlebot|bingbot|msnbot|adidxbot|baiduspider|yandexbot"
                    r"|duckduckbot|ahrefsbot|semrushbot|mj12bot)")


def declared_crawlers(silver):
    """One row per IP: does any of its user agents claim to be a known crawler?"""
    flag = F.max(F.col("user_agent").rlike(CRAWLER_UA_REGEX).cast("int"))
    return (silver.groupBy("ip")
            .agg(F.coalesce(flag, F.lit(0)).alias("c"))
            .select("ip", (F.col("c") == 1).alias("declared_crawler")))


def compute_suspects(behavior, crawlers):
    """gold_ip_behavior (+ crawler flag) -> suspect IPs with score and reasons."""
    b = (behavior.join(crawlers, "ip", "left")
         .withColumn("declared_crawler", F.coalesce("declared_crawler", F.lit(False)))
         .withColumn("error_rate", F.col("error_requests") / F.col("total_requests"))
         .withColumn("post_ratio", F.col("post_requests") / F.col("total_requests"))
         .withColumn("url_ratio", F.col("unique_urls") / F.col("total_requests")))

    rules = [  # (name, weight, condition)
        ("HIGH_REQUEST_RATE", 2,
         (F.col("requests_per_minute") >= RATE_MIN_RPM)
         & (F.col("total_requests") >= RATE_MIN_REQUESTS)),
        ("HIGH_ERROR_RATE", 2,
         (F.col("error_rate") >= ERROR_MIN_RATE)
         & (F.col("total_requests") >= ERROR_MIN_REQUESTS)),
        ("SCRAPING", 2,
         (F.col("url_ratio") >= SCRAPING_MIN_URL_RATIO)
         & (F.col("total_requests") >= SCRAPING_MIN_REQUESTS)
         & ~F.col("declared_crawler")),
        ("POST_FLOOD", 2,
         (F.col("post_requests") >= POST_MIN_REQUESTS)
         & (F.col("post_ratio") >= POST_MIN_RATIO)),
        ("UA_ROTATION", 1, F.col("unique_user_agents") >= UA_ROTATION_MIN),
    ]

    score = sum((F.when(cond, w).otherwise(0) for _, w, cond in rules), F.lit(0))
    reasons = F.concat_ws(",", *[F.when(cond, F.lit(name)) for name, _, cond in rules])

    return (b.withColumn("score", score.cast("int"))
             .withColumn("reasons", reasons)
             .where(F.col("score") >= MIN_SCORE)
             .select("ip", "score", "reasons", "declared_crawler",
                     "total_requests", "requests_per_minute", "error_rate",
                     "unique_urls", "unique_user_agents"))


def write_gold(df, path):
    opts = {
        "hoodie.table.name": "gold_suspect_ips",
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
    # overwrite: the list is fully recomputed, stale suspects must disappear
    (df.withColumn("computed_at", F.current_timestamp())
       .write.format("hudi").options(**opts).mode("overwrite").save(path))


def main():
    spark = build_spark()

    behavior = spark.read.format("hudi").load(GOLD_IP_BEHAVIOR)
    silver = spark.read.format("hudi").load(SILVER_ACCESS)

    suspects = compute_suspects(behavior, declared_crawlers(silver))
    write_gold(suspects, GOLD_SUSPECT_IPS)

    out = spark.read.format("hudi").load(GOLD_SUSPECT_IPS)
    print("IPs analysed:", behavior.count())
    print("suspect IPs :", out.count())
    print("-- suspects per rule")
    (out.select(F.explode(F.split("reasons", ",")).alias("rule"))
        .groupBy("rule").count().orderBy(F.desc("count")).show(truncate=False))
    print("-- top 20 suspects")
    (out.drop(*[c for c in out.columns if c.startswith("_hoodie")])
        .orderBy(F.desc("score"), F.desc("total_requests")).show(20, truncate=40))
    spark.stop()


if __name__ == "__main__":
    main()