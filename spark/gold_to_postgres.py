"""Export the Gold tables to PostgreSQL (serving layer for Grafana).  Issue #20.
"""
import os

from silver_to_gold import build_spark   # same MinIO / Hudi settings

GOLD_IP_BEHAVIOR = "s3a://gold/ip_behavior"
GOLD_SUSPECT_IPS = "s3a://gold/suspect_ips"
GOLD_TOP_PAGES = "s3a://gold/top_pages"
GOLD_TOP_ERROR_URLS = "s3a://gold/top_error_urls"
GOLD_IP_CLUSTERS = "s3a://gold/ip_clusters"

# (Hudi path, PostgreSQL table, columns in the PostgreSQL table order)
EXPORTS = [
    (GOLD_IP_BEHAVIOR, "gold_ip_behavior",
     ["ip", "total_requests", "unique_urls", "get_requests", "post_requests",
      "error_requests", "avg_bytes", "requests_per_minute", "unique_user_agents",
      "computed_at"]),
    (GOLD_SUSPECT_IPS, "gold_suspect_ips",
     ["ip", "score", "reasons", "declared_crawler", "total_requests",
      "requests_per_minute", "error_rate", "unique_urls", "unique_user_agents",
      "computed_at"]),
    (GOLD_TOP_PAGES, "gold_top_pages",
     ["top_rank", "url", "hits", "unique_ips", "error_hits", "computed_at"]),
    (GOLD_TOP_ERROR_URLS, "gold_top_error_urls",
     ["top_rank", "url", "status", "hits", "unique_ips", "computed_at"]),
    (GOLD_IP_CLUSTERS, "gold_ip_clusters",
     ["ip", "cluster_id", "cluster_size", "cluster_share", "distance_to_center",
      "is_small_cluster", "is_far_from_center", "is_anomalous", "computed_at"]),
]


def jdbc_settings():
    host = os.environ.get("POSTGRES_HOST", "postgres")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "security_db")
    url = f"jdbc:postgresql://{host}:{port}/{db}"
    props = {
        "user": os.environ.get("POSTGRES_USER", "security_user"),
        "password": os.environ.get("POSTGRES_PASSWORD", "security_pass"),
        "driver": "org.postgresql.Driver",
    }
    return url, props


def export_table(spark, hudi_path, table, columns, url, props):
    df = spark.read.format("hudi").load(hudi_path).select(*columns)  # drops _hoodie_* columns
    n = df.count()
    (df.write
       .mode("overwrite")
       .option("truncate", "true")          # keep the table definition, replace the rows
       .option("batchsize", "5000")
       .jdbc(url, table, properties=props))
    in_pg = spark.read.jdbc(url, table, properties=props).count()
    status = "OK" if in_pg == n else "MISMATCH"
    print(f"{table}: lake rows = {n} | postgres rows = {in_pg} -> {status}")
    return in_pg == n


def main():
    spark = build_spark()
    url, props = jdbc_settings()
    ok = all([export_table(spark, p, t, c, url, props) for p, t, c in EXPORTS])
    spark.stop()
    if not ok:
        raise SystemExit("export finished with a row-count mismatch")


if __name__ == "__main__":
    main()