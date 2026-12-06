"""Feature engineering for the ML jobs: assemble and scale features.  Issue #22.
"""
import argparse

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from silver_to_gold import build_spark   # same MinIO / Hudi settings

GOLD_IP_BEHAVIOR = "s3a://gold/ip_behavior"
SILVER_CSIC = "s3a://silver/csic_requests"
IP_FEATURES_OUT = "s3a://gold/ml/ip_features"
IP_SCALER_OUT = "s3a://gold/ml/models/ip_scaler"
CSIC_FEATURES_OUT = "s3a://gold/ml/csic_features"
CSIC_SCALER_OUT = "s3a://gold/ml/models/csic_scaler"

TRAIN_PERCENT = 80

IP_FEATURES = [
    "log_total_requests", "log_requests_per_minute", "url_ratio",
    "error_rate", "post_ratio", "log_avg_bytes", "log_unique_user_agents",
]

CSIC_FEATURES = [
    "url_length", "body_length", "n_params", "n_special_chars", "n_sql_keywords",
    "n_xss_patterns", "n_path_traversal", "digit_ratio", "is_post", "is_get",
]

# Java regexes, applied to the decoded, lower-cased url + body
SPECIAL_CHARS_NOT = r"[^;'\"<>()|`$%{}\[\]\\]"      # everything except special chars
SQL_REGEX = (r"(select|union|insert|update|delete|drop|alter|exec|sleep|benchmark|"
             r"waitfor|information_schema|or\s+1\s*=\s*1|and\s+1\s*=\s*1|--|/\*|#)")
XSS_REGEX = r"(<script|</script|alert\s*\(|onerror|onload|javascript:|<img|<iframe|<svg)"
TRAVERSAL_REGEX = r"(\.\./|\.\.\\|/etc/passwd|boot\.ini|cmd\.exe|/bin/sh)"

# the few percent-encodings that matter for attacks, decoded before counting.
# (Java replacement strings: a literal backslash must be written as two)
_DECODE = [("%27", "'"), ("%22", '"'), ("%3c", "<"), ("%3e", ">"), ("%3b", ";"),
           ("%28", "("), ("%29", ")"), ("%2f", "/"), ("%5c", "\\\\"), ("%2d", "-"),
           ("%23", "#"), ("%3d", "="), ("%26", "&"), ("%20", " "), ("+", " ")]


# --------------------------------------------------------------------------
# 1) IP behaviour
# --------------------------------------------------------------------------
def build_ip_features(behavior):
    """gold_ip_behavior -> one numeric column per feature (not scaled yet)."""
    total = F.col("total_requests")
    return behavior.select(
        "ip",
        F.log1p(total).alias("log_total_requests"),
        F.log1p("requests_per_minute").alias("log_requests_per_minute"),
        (F.col("unique_urls") / total).alias("url_ratio"),
        (F.col("error_requests") / total).alias("error_rate"),
        (F.col("post_requests") / total).alias("post_ratio"),
        F.log1p(F.coalesce("avg_bytes", F.lit(0.0))).alias("log_avg_bytes"),
        F.log1p("unique_user_agents").alias("log_unique_user_agents"),
    )


# --------------------------------------------------------------------------
# 2) CSIC requests
# --------------------------------------------------------------------------
def _decoded_text(url, body):
    text = F.lower(F.concat_ws(" ", F.coalesce(url, F.lit("")), F.coalesce(body, F.lit(""))))
    for enc, dec in _DECODE:
        text = F.regexp_replace(text, F.lit(enc if enc != "+" else r"\+"), F.lit(dec))
    return text


def build_csic_features(csic):
    """silver_csic_requests -> request_id, label, is_train + numeric features."""
    url, body = F.col("url"), F.col("body")
    text = _decoded_text(url, body)
    length = F.greatest(F.length(text), F.lit(1))
    method = F.upper(F.coalesce("method", F.lit("")))

    return csic.select(
        "request_id",
        F.col("label").cast("int").alias("label"),
        (F.pmod(F.hash("request_id"), F.lit(100)) < TRAIN_PERCENT).alias("is_train"),
        F.length(F.coalesce(url, F.lit(""))).cast("double").alias("url_length"),
        F.coalesce(F.col("content_length"), F.length(body), F.lit(0)).cast("double")
         .alias("body_length"),
        F.regexp_count(text, F.lit("=")).cast("double").alias("n_params"),
        # delete everything that is NOT a special char, what is left is the count
        F.length(F.regexp_replace(text, F.lit(SPECIAL_CHARS_NOT), F.lit("")))
         .cast("double").alias("n_special_chars"),
        F.regexp_count(text, F.lit(SQL_REGEX)).cast("double").alias("n_sql_keywords"),
        F.regexp_count(text, F.lit(XSS_REGEX)).cast("double").alias("n_xss_patterns"),
        F.regexp_count(text, F.lit(TRAVERSAL_REGEX)).cast("double").alias("n_path_traversal"),
        ((F.length(text) - F.length(F.regexp_replace(text, F.lit(r"[0-9]"), F.lit(""))))
         / length).alias("digit_ratio"),
        (method == "POST").cast("double").alias("is_post"),
        (method == "GET").cast("double").alias("is_get"),
    )


# --------------------------------------------------------------------------
# shared: assemble + scale
# --------------------------------------------------------------------------
def fit_scaler(df_to_fit, feature_cols):
    """VectorAssembler -> StandardScaler (mean 0, std 1) fitted on df_to_fit."""
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw",
                                handleInvalid="error")   # fail loudly on null / NaN
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=True, withStd=True)
    return Pipeline(stages=[assembler, scaler]).fit(df_to_fit)


def save(df, path):
    df.write.mode("overwrite").parquet(path)


def run_ip(spark):
    behavior = spark.read.format("hudi").load(GOLD_IP_BEHAVIOR)
    feats = build_ip_features(behavior).cache()
    model = fit_scaler(feats, IP_FEATURES)
    out = model.transform(feats).drop("features_raw")

    model.write().overwrite().save(IP_SCALER_OUT)
    save(out, IP_FEATURES_OUT)

    print(f"ip_features: {out.count()} rows, {len(IP_FEATURES)} features -> {IP_FEATURES_OUT}")
    feats.select(IP_FEATURES).describe().show(truncate=False)


def run_csic(spark):
    csic = spark.read.format("hudi").load(SILVER_CSIC)
    feats = build_csic_features(csic).cache()
    train = feats.where("is_train")
    model = fit_scaler(train, CSIC_FEATURES)          # fitted on train rows only
    out = model.transform(feats).drop("features_raw")

    model.write().overwrite().save(CSIC_SCALER_OUT)
    save(out, CSIC_FEATURES_OUT)

    print(f"csic_features: {out.count()} rows, {len(CSIC_FEATURES)} features -> {CSIC_FEATURES_OUT}")
    print("-- rows per split and label")
    out.groupBy("is_train", "label").count().orderBy("is_train", "label").show()
    print("-- feature means per label (attacks should stand out)")
    (feats.groupBy("label")
          .agg(*[F.round(F.avg(c), 2).alias(c) for c in CSIC_FEATURES])
          .orderBy("label").show(truncate=False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["ip", "csic", "all"], default="all")
    args = ap.parse_args()

    spark = build_spark()
    if args.only in ("ip", "all"):
        run_ip(spark)
    if args.only in ("csic", "all"):
        run_csic(spark)
    spark.stop()


if __name__ == "__main__":
    main()