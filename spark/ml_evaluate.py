"""Evaluate and compare the ML models.  Issue #25.
"""
import argparse
import time

from pyspark.ml.classification import (DecisionTreeClassifier, LogisticRegression,
                                       RandomForestClassificationModel)
from pyspark.ml.clustering import KMeansModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator, ClusteringEvaluator
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from gold_to_postgres import jdbc_settings
from ml_features import CSIC_FEATURES_OUT, IP_FEATURES_OUT
from ml_kmeans import KMEANS_MODEL_OUT
from ml_random_forest import RF_MODEL_OUT
from silver_to_gold import build_spark   # same MinIO / Hudi settings

COMPARISON_OUT = "s3a://gold/ml/model_comparison"
SEED = 42

COLUMNS = ["model", "accuracy", "precision", "recall", "f1", "auc_roc", "auc_pr",
           "tp", "fp", "fn", "tn", "silhouette"]


def divide(a, b):
    return float(a) / b if b else 0.0


def classifier_row(name, pred):
    """Metrics of one prediction DataFrame (columns label, prediction, rawPrediction)."""
    label, prediction = F.col("label"), F.col("prediction")

    def count(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    c = pred.agg(count((label == 1) & (prediction == 1)).alias("tp"),
                 count((label == 0) & (prediction == 1)).alias("fp"),
                 count((label == 1) & (prediction == 0)).alias("fn"),
                 count((label == 0) & (prediction == 0)).alias("tn")).first()
    tp, fp, fn, tn = (int(c[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    precision, recall = divide(tp, tp + fp), divide(tp, tp + fn)
    f1 = divide(2 * precision * recall, precision + recall)

    def auc(metric):
        return BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                             metricName=metric).evaluate(pred)

    return {"model": name, "accuracy": divide(tp + tn, tp + fp + fn + tn),
            "precision": precision, "recall": recall, "f1": f1,
            "auc_roc": auc("areaUnderROC"), "auc_pr": auc("areaUnderPR"),
            "tp": tp, "fp": fp, "fn": fn, "tn": tn, "silhouette": None}


def kmeans_row(spark):
    feats = spark.read.parquet(IP_FEATURES_OUT)
    model = KMeansModel.load(KMEANS_MODEL_OUT)
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol=model.getPredictionCol(),
                                    metricName="silhouette", distanceMeasure="squaredEuclidean")
    row = dict.fromkeys(COLUMNS)
    row.update(model="kmeans", silhouette=float(evaluator.evaluate(model.transform(feats))))
    return row


def print_table(rows):
    cls = [r for r in rows if r["silhouette"] is None]
    print("\n== Classifiers on the test rows (positive class = attack) ==")
    print(f"{'model':20} {'accuracy':>8} {'precision':>9} {'recall':>7} {'f1':>7} "
          f"{'auc_roc':>8} {'auc_pr':>7} {'TP':>6} {'FP':>6} {'FN':>6} {'TN':>6}")
    for r in sorted(cls, key=lambda r: -r["f1"]):
        print(f"{r['model']:20} {r['accuracy']:8.4f} {r['precision']:9.4f} {r['recall']:7.4f} "
              f"{r['f1']:7.4f} {r['auc_roc']:8.4f} {r['auc_pr']:7.4f} "
              f"{r['tp']:6d} {r['fp']:6d} {r['fn']:6d} {r['tn']:6d}")
    if cls:
        best = max(cls, key=lambda r: r["f1"])
        print(f"best F1: {best['model']} ({best['f1']:.4f}); missed attacks (FN): "
              + ", ".join(f"{r['model']}={r['fn']}" for r in cls))
    for r in rows:
        if r["silhouette"] is not None:
            print(f"\n== Clustering ==\n{r['model']}: silhouette = {r['silhouette']:.4f} "
                  "(1 = well separated, 0 = overlapping, < 0 = badly assigned)")


def to_postgres(spark, rows, version):
    schema = StructType([StructField("model_name", StringType()), StructField("model_version", StringType()),
                         StructField("silhouette_score", DoubleType()), StructField("f1_score", DoubleType()),
                         StructField("precision_score", DoubleType()), StructField("recall_score", DoubleType())])
    data = [(r["model"], version, r["silhouette"], r["f1"], r["precision"], r["recall"]) for r in rows]
    url, props = jdbc_settings()
    spark.createDataFrame(data, schema).write.mode("append").jdbc(url, "ml_model_metrics", properties=props)
    print(f"appended {len(data)} rows to ml_model_metrics (model_version = {version})")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--to-postgres", action="store_true", help="also append the metrics to ml_model_metrics")
    ap.add_argument("--version", default=time.strftime("%Y%m%d"), help="model_version written to PostgreSQL")
    args = ap.parse_args()

    spark = build_spark()
    data = spark.read.parquet(CSIC_FEATURES_OUT).withColumn("label", F.col("label").cast("double"))
    train, test = data.where("is_train"), data.where(~F.col("is_train"))
    print(f"train rows: {train.count()} | test rows: {test.count()} (same split for every model)")

    models = {
        "random_forest": RandomForestClassificationModel.load(RF_MODEL_OUT),
        "logistic_regression": LogisticRegression(featuresCol="features", labelCol="label",
                                                  maxIter=100).fit(train),
        "decision_tree": DecisionTreeClassifier(featuresCol="features", labelCol="label",
                                                maxDepth=10, seed=SEED).fit(train),
    }
    rows = [classifier_row(name, m.transform(test)) for name, m in models.items()]
    rows.append(kmeans_row(spark))

    print_table(rows)
    (spark.createDataFrame([tuple(r[c] for c in COLUMNS) for r in rows],
                           "model string, accuracy double, precision double, recall double, f1 double,"
                           " auc_roc double, auc_pr double, tp long, fp long, fn long, tn long,"
                           " silhouette double")
          .write.mode("overwrite").parquet(COMPARISON_OUT))
    print("\nsaved:", COMPARISON_OUT)
    if args.to_postgres:
        to_postgres(spark, rows, args.version)
    spark.stop()


if __name__ == "__main__":
    main()