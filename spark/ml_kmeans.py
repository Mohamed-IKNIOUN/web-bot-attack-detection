"""KMeans clustering to detect anomalous IPs.  Issue #23.
"""
import argparse
import math

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from ml_features import IP_FEATURES, IP_FEATURES_OUT
from silver_to_gold import build_spark   # same MinIO / Hudi settings

GOLD_SUSPECT_IPS = "s3a://gold/suspect_ips"
GOLD_IP_CLUSTERS = "s3a://gold/ip_clusters"
KMEANS_MODEL_OUT = "s3a://gold/ml/models/ip_kmeans"

K_RANGE = range(2, 9)
SEED = 42
MAX_ITER = 50
SMALL_CLUSTER_SHARE = 0.02    # cluster with < 2 % of the IPs
FAR_QUANTILE = 0.99           # top 1 % of the distances to the centre


def new_kmeans(k):
    return KMeans(k=k, seed=SEED, maxIter=MAX_ITER,
                  featuresCol="features", predictionCol="cluster_id")


def choose_k(feats):
    """Silhouette (squared euclidean) for each k; returns (best_k, {k: score})."""
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster_id",
                                    metricName="silhouette",
                                    distanceMeasure="squaredEuclidean")
    scores = {}
    for k in K_RANGE:
        scores[k] = evaluator.evaluate(new_kmeans(k).fit(feats).transform(feats))
    return max(scores, key=scores.get), scores


def assign_clusters(spark, model, feats):
    """feats + model -> one row per IP with cluster, sizes, distance and flags."""
    centers = [c.tolist() for c in model.clusterCenters()]
    bc = spark.sparkContext.broadcast(centers)
    distance = F.udf(
        lambda v, c: float(math.sqrt(sum((a - b) ** 2
                                         for a, b in zip(v.toArray(), bc.value[c])))),
        DoubleType())

    pred = (model.transform(feats)
            .withColumn("distance_to_center", distance("features", "cluster_id"))
            .withColumn("cluster_size", F.count(F.lit(1)).over(Window.partitionBy("cluster_id")))
            .withColumn("cluster_share", F.col("cluster_size") / F.count(F.lit(1)).over(Window.partitionBy())))

    far_threshold = pred.approxQuantile("distance_to_center", [FAR_QUANTILE], 0.001)[0]
    return (pred
            .withColumn("is_small_cluster", F.col("cluster_share") < SMALL_CLUSTER_SHARE)
            .withColumn("is_far_from_center", F.col("distance_to_center") > far_threshold)
            .withColumn("is_anomalous", F.col("is_small_cluster") | F.col("is_far_from_center"))
            ), far_threshold


def write_gold(df, path):
    opts = {
        "hoodie.table.name": "gold_ip_clusters",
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
    # overwrite: clusters are recomputed from scratch, old assignments must not survive
    (df.withColumn("computed_at", F.current_timestamp())
       .write.format("hudi").options(**opts).mode("overwrite").save(path))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--k", type=int, default=0, help="force k instead of choosing it")
    args = ap.parse_args()

    spark = build_spark()
    feats = spark.read.parquet(IP_FEATURES_OUT).cache()
    print("IPs to cluster:", feats.count())

    if args.k:
        k, scores = args.k, {}
    else:
        k, scores = choose_k(feats)
        print("-- silhouette per k (closer to 1 = better separated clusters)")
        for kk, s in scores.items():
            print(f"   k={kk}: {s:.4f}{'   <- chosen' if kk == k else ''}")

    model = new_kmeans(k).fit(feats)
    model.write().overwrite().save(KMEANS_MODEL_OUT)
    result, far_threshold = assign_clusters(spark, model, feats)
    print(f"k = {k} | far-from-centre threshold (distance) = {far_threshold:.3f}")

    out = result.select("ip", "cluster_id", "cluster_size", "cluster_share",
                        "distance_to_center", "is_small_cluster",
                        "is_far_from_center", "is_anomalous")
    write_gold(out, GOLD_IP_CLUSTERS)

    print("-- cluster profiles (means of the unscaled features; log_* are natural logs)")
    (result.groupBy("cluster_id")
           .agg(F.count(F.lit(1)).alias("ips"),
                F.round(F.avg("distance_to_center"), 2).alias("avg_dist"),
                *[F.round(F.avg(c), 2).alias(c) for c in IP_FEATURES])
           .orderBy("cluster_id").show(truncate=False))

    n_anom = result.where("is_anomalous").count()
    print(f"anomalous IPs: {n_anom} "
          f"(small cluster: {result.where('is_small_cluster').count()}, "
          f"far from centre: {result.where('is_far_from_center').count()})")

    try:   # compare with the rule-based list from gold_suspect_ips.py
        suspects = (spark.read.format("hudi").load(GOLD_SUSPECT_IPS)
                    .select("ip").distinct().withColumn("is_suspect", F.lit(True)))
        both = result.join(suspects, "ip", "left").withColumn(
            "is_suspect", F.coalesce("is_suspect", F.lit(False)))
        print("-- overlap with the rule-based suspect list")
        both.groupBy("is_anomalous", "is_suspect").count().orderBy("is_anomalous", "is_suspect").show()
    except Exception as e:   # list not built yet: the clustering itself is done
        print("suspect list not available, overlap skipped:", type(e).__name__)

    print("-- 15 most anomalous IPs")
    (result.where("is_anomalous").orderBy(F.desc("distance_to_center"))
           .select("ip", "cluster_id", "cluster_size", "distance_to_center",
                   "is_small_cluster", "is_far_from_center").show(15, truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()