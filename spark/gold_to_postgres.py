"""Export the Gold tables to PostgreSQL (serving layer for Grafana).  Issue #20.

Reads  s3a://gold/ip_behavior   -> PostgreSQL table gold_ip_behavior
       s3a://gold/suspect_ips   -> PostgreSQL table gold_suspect_ips

The tables are created by scripts/init_db.sql (sections 5 and 6). Each run
replaces the whole content (JDBC overwrite with truncate=true: the table, its
primary key and its indexes are kept, only the rows are replaced), which matches
how the Gold jobs recompute everything at every run.

Needs the PostgreSQL JDBC driver in --packages. Run:
  /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 1g \
    --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.postgresql:postgresql:42.7.3 \
    /opt/spark-jobs/gold_to_postgres.py

Settings come from environment variables (defaults = the current docker-compose):
  POSTGRES_HOST (postgres)  POSTGRES_PORT (5432)  POSTGRES_DB (security_db)
  POSTGRES_USER (security_user)  POSTGRES_PASSWORD (security_pass)
  + the MinIO variables used by silver_to_gold.py
Inside the compose network use the container port 5432, not the host port.
"""
import os

from silver_to_gold import build_spark   # same MinIO / Hudi settings

GOLD_IP_BEHAVIOR = "s3a://gold/ip_behavior"
GOLD_SUSPECT_IPS = "s3a://gold/suspect_ips"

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