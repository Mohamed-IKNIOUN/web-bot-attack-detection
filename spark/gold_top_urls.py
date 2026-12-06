"""Gold: most targeted pages and top error URLs, with Spark SQL.  Issue #26.
"""
from silver_to_gold import build_spark   # same MinIO / Hudi settings

SILVER_ACCESS = "s3a://silver/access_logs"
GOLD_TOP_PAGES = "s3a://gold/top_pages"
GOLD_TOP_ERROR_URLS = "s3a://gold/top_error_urls"

TOP_N = 100
# a "page" is not a static file: extension list, or the /image/ endpoint of the site
STATIC_REGEX = "(?i)([.](css|js|map|png|jpe?g|gif|webp|svg|ico|woff2?|ttf)$)|(^/image/)"

TOP_PAGES_SQL = f"""
SELECT ROW_NUMBER() OVER (ORDER BY hits DESC, url) AS top_rank,
       url, hits, unique_ips, error_hits, CURRENT_TIMESTAMP() AS computed_at
FROM (
    SELECT path AS url,
           COUNT(*)                                          AS hits,
           COUNT(DISTINCT ip)                                AS unique_ips,
           SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END)    AS error_hits
    FROM requests
    WHERE NOT (path RLIKE '{STATIC_REGEX}')
    GROUP BY path
) pages
ORDER BY top_rank
LIMIT {TOP_N}
"""

TOP_ERROR_URLS_SQL = f"""
SELECT ROW_NUMBER() OVER (ORDER BY hits DESC, url, status) AS top_rank,
       url, status, hits, unique_ips, CURRENT_TIMESTAMP() AS computed_at
FROM (
    SELECT path AS url, status,
           COUNT(*)           AS hits,
           COUNT(DISTINCT ip) AS unique_ips
    FROM requests
    WHERE status >= 400
    GROUP BY path, status
) errors
ORDER BY top_rank
LIMIT {TOP_N}
"""


def prepare_requests(spark):
    """Temp view `requests` = silver rows with the query string / fragment removed."""
    (spark.read.format("hudi").load(SILVER_ACCESS)
          .createOrReplaceTempView("silver_access_logs"))
    spark.sql("""
        SELECT ip, status, REGEXP_REPLACE(url, '[?#].*$', '') AS path
        FROM silver_access_logs
    """).createOrReplaceTempView("requests")


def write_gold(df, path, table):
    opts = {
        "hoodie.table.name": table,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "top_rank",
        "hoodie.datasource.write.precombine.field": "computed_at",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.keygenerator.class":
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.upsert.shuffle.parallelism": "8",
        "hoodie.insert.shuffle.parallelism": "8",
    }
    # overwrite: a top-N list is fully recomputed, old ranks must not survive
    df.write.format("hudi").options(**opts).mode("overwrite").save(path)


def main():
    spark = build_spark()
    prepare_requests(spark)

    pages = spark.sql(TOP_PAGES_SQL)
    errors = spark.sql(TOP_ERROR_URLS_SQL)
    write_gold(pages, GOLD_TOP_PAGES, "gold_top_pages")
    write_gold(errors, GOLD_TOP_ERROR_URLS, "gold_top_error_urls")

    for title, path in [("top pages", GOLD_TOP_PAGES), ("top error URLs", GOLD_TOP_ERROR_URLS)]:
        out = spark.read.format("hudi").load(path)
        out = out.drop(*[c for c in out.columns if c.startswith("_hoodie")])
        print(f"-- {title}: {out.count()} rows")
        out.orderBy("top_rank").show(10, truncate=60)
    spark.stop()


if __name__ == "__main__":
    main()