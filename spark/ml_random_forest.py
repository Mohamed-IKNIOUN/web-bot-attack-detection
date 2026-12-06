"""Random Forest classifier on CSIC 2010 (supervised attack detection).  Issue #24.
"""
import argparse

from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ml_features import CSIC_FEATURES, CSIC_FEATURES_OUT
from silver_to_gold import build_spark   # same MinIO / Hudi settings

RF_MODEL_OUT = "s3a://gold/ml/models/csic_rf"
RF_PREDICTIONS_OUT = "s3a://gold/ml/csic_rf_predictions"

SEED = 42
DEFAULT_TREES = 100
DEFAULT_DEPTH = 10


def train_rf(train, trees, depth):
    rf = RandomForestClassifier(featuresCol="features", labelCol="label",
                                numTrees=trees, maxDepth=depth, seed=SEED)
    return rf.fit(train)


def quick_metrics(pred):
    """accuracy, F1 and area under ROC of a prediction DataFrame."""
    multi = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                        metricName="areaUnderROC")
    return {"accuracy": multi.evaluate(pred, {multi.metricName: "accuracy"}),
            "f1": multi.evaluate(pred, {multi.metricName: "f1"}),
            "auc": auc.evaluate(pred)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trees", type=int, default=DEFAULT_TREES)
    ap.add_argument("--depth", type=int, default=DEFAULT_DEPTH)
    args = ap.parse_args()

    spark = build_spark()
    data = (spark.read.parquet(CSIC_FEATURES_OUT)
            .withColumn("label", F.col("label").cast("double")))
    train, test = data.where("is_train"), data.where(~F.col("is_train"))
    print(f"train rows: {train.count()} | test rows: {test.count()}")
    print("-- label balance in train / test")
    data.groupBy("is_train", "label").count().orderBy("is_train", "label").show()

    model = train_rf(train, args.trees, args.depth)
    model.write().overwrite().save(RF_MODEL_OUT)

    pred_train, pred_test = model.transform(train), model.transform(test)
    m_train, m_test = quick_metrics(pred_train), quick_metrics(pred_test)
    print(f"RandomForest trees={args.trees} depth={args.depth}")
    print("            accuracy      f1     auc")
    print(f"   train     {m_train['accuracy']:.4f}  {m_train['f1']:.4f}  {m_train['auc']:.4f}")
    print(f"   test      {m_test['accuracy']:.4f}  {m_test['f1']:.4f}  {m_test['auc']:.4f}")
    if m_train["accuracy"] - m_test["accuracy"] > 0.05:
        print("   WARNING: train accuracy is much higher than test accuracy (overfitting): "
              "try a smaller --depth")

    print("-- confusion matrix on the test rows (label x prediction)")
    pred_test.groupBy("label", "prediction").count().orderBy("label", "prediction").show()

    print("-- feature importances")
    importances = sorted(zip(CSIC_FEATURES, model.featureImportances.toArray()),
                         key=lambda x: -x[1])
    for name, value in importances:
        print(f"   {name:18} {value:.4f}")

    (pred_test.select("request_id", "label", "prediction",
                      vector_to_array("probability")[1].alias("attack_probability"))
              .write.mode("overwrite").parquet(RF_PREDICTIONS_OUT))
    print("saved:", RF_MODEL_OUT, "and", RF_PREDICTIONS_OUT)
    spark.stop()


if __name__ == "__main__":
    main()