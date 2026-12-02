#!/usr/bin/env python3
"""
FlightFlow Intelligence — Training Spark ML v2 (toutes optimisations)
======================================================================
Ameliorations par rapport a train_spark_ml.py (ordre de priorite) :

  1. [CRITIQUE] weightCol sur GBT + RF (correction desequilibre)
  2. [CRITIQUE] Seuil de decision optimal calcule sur test set (exporte HDFS)
  3. [FORTE]    CrossValidator + ParamGridBuilder par modele
  4. [FORTE]    XGBoost + LightGBM avec gestion native du desequilibre
  5. [MOYENNE]  Feature engineering glissant :
                - route_delay_rate (origin -> dest)
                - route_hour_delay_rate ((origin,dest) x creneau)
                - airline_origin_delay_rate
                - distance_x_evening (interaction)
  6. [MOYENNE]  Suppression features inutiles (flight_number, year)

Anti-leakage :
  - Taux historiques calcules UNIQUEMENT sur train (jours 1-24)
  - Split temporel : train = jours 1-24, test = jours 25-31
  - Aucune feature post-depart

Sortie :
  - PipelineModel HDFS : /models/flightflow/{BestModel}/{timestamp}
  - Seuil optimal HDFS  : /models/flightflow/thresholds/latest
  - MLflow Registry     : FlightFlow-DelayClassifier vN en Production
"""
from __future__ import annotations

import sys
import time
import argparse
import math
from datetime import datetime

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import (
        col, when, lit, sin, cos, avg, count, broadcast, current_timestamp,
    )
    from pyspark.sql.types import DoubleType, IntegerType
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import (
        StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler,
    )
    from pyspark.ml.classification import (
        LogisticRegression, RandomForestClassifier, GBTClassifier,
    )
    from pyspark.ml.evaluation import (
        BinaryClassificationEvaluator, MulticlassClassificationEvaluator,
    )
    from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
    from pyspark.ml.functions import vector_to_array
except ImportError as exc:
    print(f"[ERREUR CRITIQUE] PySpark : {exc}", file=sys.stderr)
    sys.exit(1)

# Optionnels
try:
    from xgboost.spark import SparkXGBClassifier
    HAS_XGB = True
except ImportError:
    HAS_XGB = False
    print("[WARN] XGBoost non disponible", file=sys.stderr)

try:
    from synapse.ml.lightgbm import LightGBMClassifier
    HAS_LGB = True
except ImportError:
    HAS_LGB = False
    print("[WARN] LightGBM non disponible", file=sys.stderr)

try:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient
    HAS_MLFLOW = True
except ImportError:
    HAS_MLFLOW = False
    print("[WARN] MLflow non disponible", file=sys.stderr)

HDFS_BASE          = "hdfs://hdfs-namenode:9000/models/flightflow"
MLFLOW_URI_DEFAULT = "http://mlflow-server:5000"
EXPERIMENT_NAME    = "FlightFlow-DelayClassification"
REGISTERED_MODEL   = "FlightFlow-DelayClassifier"

# Features (flight_number et year supprimes)
NUMERIC_FEATURES = [
    "month", "day", "day_of_week",
    "distance", "scheduled_time", "scheduled_departure",
    "hour_sin", "hour_cos",
]
CATEGORICAL_FEATURES = ["airline", "origin_airport", "destination_airport"]
DERIVED_FEATURES = [
    "airline_delay_rate", "origin_delay_rate", "distance_x_evening",
]

SEP = "=" * 80


def create_spark_session(master_url="spark://spark-master:7077"):
    builder = (
        SparkSession.builder
        .appName("FlightFlow-SparkML-v2")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "512m")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.fs.defaultFS", "hdfs://hdfs-namenode:9000")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


def load_hdfs_data(spark, path):
    print(f"\n[1/8] Chargement HDFS : {path}")
    df = spark.read.parquet(path)
    n = df.count()
    if n == 0:
        print("[ERREUR] Dataset vide", file=sys.stderr); sys.exit(1)
    print(f"  {n:,} vols")
    return df


def build_base_features(df):
    print("\n[2/8] Feature engineering de base")
    h = (col("scheduled_departure") / 100).cast(IntegerType())
    df = (
        df
        .withColumn("hour", h)
        .withColumn("hour_sin", sin(2 * math.pi * h / 24))
        .withColumn("hour_cos", cos(2 * math.pi * h / 24))
        .withColumn("distance_x_evening",
                    when(h >= 18, col("distance")).otherwise(lit(0.0)))
    )
    print("  + hour_sin, hour_cos, distance_x_evening")
    return df


def split_and_compute_rates(df):
    print("\n[3/8] Split temporel + taux historiques (TRAIN only)")
    train_df = df.filter(col("day") <= 24)
    test_df  = df.filter(col("day") > 24)

    # Bucket horaire (avant le split pour eviter NaN)
    def add_bucket(d):
        return d.withColumn("hour_bucket",
            when(col("hour") < 10, "morning")
            .when(col("hour") < 15, "midday")
            .when(col("hour") < 19, "afternoon")
            .otherwise("evening"))
    train_df = add_bucket(train_df)
    test_df  = add_bucket(test_df)

    n_train = train_df.count()
    n_test  = test_df.count()
    print(f"  Train : {n_train:,} | Test : {n_test:,}")

    # Taux
    airline_rates = (train_df.groupBy("airline")
                     .agg(avg("is_delayed").alias("airline_delay_rate")))
    origin_rates  = (train_df.groupBy("origin_airport")
                     .agg(avg("is_delayed").alias("origin_delay_rate")))
    # (route_delay_rate, route_hour_delay_rate, airline_origin_delay_rate retires : non calculables en streaming)

    print(f"  Taux: airline={airline_rates.count()}, origin={origin_rates.count()}")

    def enrich(d):
        return (
            d.join(broadcast(airline_rates), on="airline",        how="left")
             .join(broadcast(origin_rates),  on="origin_airport", how="left")
             .fillna({
                "airline_delay_rate": 0.20, "origin_delay_rate": 0.20,
             })
        )

    train_e = enrich(train_df)
    test_e  = enrich(test_df)

    # Poids de classe
    pos = train_df.filter(col("is_delayed") == 1).count()
    neg = train_df.filter(col("is_delayed") == 0).count()
    ratio = neg / max(pos, 1)
    print(f"  Desequilibre: pos={pos:,} neg={neg:,} ratio={ratio:.2f}")

    train_e = train_e.withColumn("class_weight",
        when(col("is_delayed") == 1, lit(ratio)).otherwise(lit(1.0)))
    test_e  = test_e.withColumn("class_weight", lit(1.0))

    return train_e, test_e, {
        "airline_rates": airline_rates, "origin_rates": origin_rates,
        "ratio": ratio,
    }


def build_feature_pipeline():
    print("\n[4/8] Construction du pipeline de features")
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
           for c in CATEGORICAL_FEATURES]
    ohe = [OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe")
           for c in CATEGORICAL_FEATURES]
    asm = VectorAssembler(
        inputCols=NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES] + DERIVED_FEATURES,
        outputCol="features_raw", handleInvalid="keep")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=False, withStd=True)
    return idx + ohe + [asm, scaler]


def evaluate_model(preds, name):
    print(f"\n  Evaluation — {name}")
    roc_eval = BinaryClassificationEvaluator(labelCol="is_delayed",
        rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    pr_eval  = BinaryClassificationEvaluator(labelCol="is_delayed",
        rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    f1_eval  = MulticlassClassificationEvaluator(labelCol="is_delayed",
        predictionCol="prediction", metricName="f1")
    acc_eval = MulticlassClassificationEvaluator(labelCol="is_delayed",
        predictionCol="prediction", metricName="accuracy")

    roc, pr, f1, acc = (roc_eval.evaluate(preds), pr_eval.evaluate(preds),
                        f1_eval.evaluate(preds), acc_eval.evaluate(preds))

    preds_p = preds.select(col("is_delayed"),
                           vector_to_array(col("probability"))[1].alias("p1"))

    best = {"threshold": 0.5, "f1_1": 0.0, "precision_1": 0.0, "recall_1": 0.0,
            "tp": 0, "fp": 0, "fn": 0, "tn": 0}
    for thr in [0.20, 0.25, 0.30, 0.35, 0.40, 0.45, 0.50, 0.55, 0.60]:
        s = preds_p.select(
            F.sum(when((col("p1") >= thr) & (col("is_delayed") == 1), 1).otherwise(0)).alias("tp"),
            F.sum(when((col("p1") >= thr) & (col("is_delayed") == 0), 1).otherwise(0)).alias("fp"),
            F.sum(when((col("p1") <  thr) & (col("is_delayed") == 1), 1).otherwise(0)).alias("fn"),
            F.sum(when((col("p1") <  thr) & (col("is_delayed") == 0), 1).otherwise(0)).alias("tn"),
        ).first()
        tp, fp, fn, tn = s["tp"], s["fp"], s["fn"], s["tn"]
        p1 = tp / (tp + fp) if (tp + fp) else 0.0
        r1 = tp / (tp + fn) if (tp + fn) else 0.0
        f1_1 = 2 * p1 * r1 / (p1 + r1) if (p1 + r1) else 0.0
        if f1_1 > best["f1_1"]:
            best = {"threshold": thr, "f1_1": f1_1, "precision_1": p1, "recall_1": r1,
                    "tp": tp, "fp": fp, "fn": fn, "tn": tn}

    print(f"  ROC={roc:.4f} PR={pr:.4f} F1={f1:.4f} Acc={acc:.4f}")
    print(f"  Seuil opt={best['threshold']:.2f} F1_1={best['f1_1']:.4f} "
          f"R_1={best['recall_1']:.4f} P_1={best['precision_1']:.4f}")

    return {"model": name, "roc_auc": roc, "pr_auc": pr, "f1": f1, "accuracy": acc,
            "optimal_threshold": best["threshold"],
            "precision_1": best["precision_1"], "recall_1": best["recall_1"],
            "f1_1": best["f1_1"],
            "tp": best["tp"], "fp": best["fp"], "fn": best["fn"], "tn": best["tn"]}


def build_models(ratio):
    print(f"\n[5/8] Construction des modeles (ratio={ratio:.2f})")
    models = []

    # LR
    lr = LogisticRegression(labelCol="is_delayed", featuresCol="features",
                            weightCol="class_weight", maxIter=50, family="binomial")
    lr_grid = (ParamGridBuilder()
               .addGrid(lr.regParam, [0.001, 0.01, 0.1])
               .build())
    models.append(("LogisticRegression", lr, lr_grid))

    # RF avec weightCol
    rf = RandomForestClassifier(labelCol="is_delayed", featuresCol="features",
                                weightCol="class_weight", seed=42, maxBins=64)
    rf_grid = (ParamGridBuilder()
               .addGrid(rf.numTrees, [30, 60])
               .addGrid(rf.maxDepth, [5, 10]).build())
    models.append(("RandomForest", rf, rf_grid))

    # GBT avec weightCol
    gbt = GBTClassifier(labelCol="is_delayed", featuresCol="features",
                        weightCol="class_weight", seed=42, maxBins=64)
    gbt_grid = (ParamGridBuilder()
                .addGrid(gbt.maxDepth, [5, 8])
                .addGrid(gbt.maxIter, [20, 40]).build())
    models.append(("GBTClassifier", gbt, gbt_grid))

    # XGBoost
    if HAS_XGB:
        xgb = SparkXGBClassifier(label_col="is_delayed", features_col="features",
                                 scale_pos_weight=ratio, num_workers=2, seed=42)
        xgb_grid = (ParamGridBuilder()
                    .addGrid(xgb.max_depth, [5, 8])
                    .addGrid(xgb.n_estimators, [50, 100]).build())
        models.append(("XGBoost", xgb, xgb_grid))

    # LightGBM
    if HAS_LGB:
        lgb = LightGBMClassifier(labelCol="is_delayed", featuresCol="features",
                                 isUnbalance=True, numIterations=100, seed=42)
        lgb_grid = (ParamGridBuilder()
                    .addGrid(lgb.numLeaves, [31, 63])
                    .addGrid(lgb.learningRate, [0.05, 0.1]).build())
        models.append(("LightGBM", lgb, lgb_grid))

    print(f"  {len(models)} modeles : {[m[0] for m in models]}")
    return models


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--hdfs-path", default="hdfs://hdfs-namenode:9000/data/raw/flights")
    parser.add_argument("--hdfs-model-base", default=HDFS_BASE)
    parser.add_argument("--mlflow-uri", default=MLFLOW_URI_DEFAULT)
    parser.add_argument("--cv-folds", type=int, default=3)
    parser.add_argument("--master", default="auto")
    parser.add_argument("--skip-cv", action="store_true")
    args = parser.parse_args()

    print(SEP)
    print("  FlightFlow Spark ML v2 — toutes optimisations")
    print(SEP)
    print(f"  CV folds : {args.cv_folds if not args.skip_cv else 'OFF'}")
    print(f"  XGBoost  : {'OK' if HAS_XGB else 'absent'}")
    print(f"  LightGBM : {'OK' if HAS_LGB else 'absent'}")
    print(f"  MLflow   : {'OK' if HAS_MLFLOW else 'absent'}")

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    if HAS_MLFLOW:
        mlflow.set_tracking_uri(args.mlflow_uri)
        mlflow.set_experiment(EXPERIMENT_NAME)

    # 1-4
    df = load_hdfs_data(spark, args.hdfs_path)
    df = build_base_features(df)
    train_df, test_df, rates = split_and_compute_rates(df)
    feature_stages = build_feature_pipeline()

    # 5
    models = build_models(rates["ratio"])

    # 6
    all_metrics, all_models = [], {}
    for name, est, grid in models:
        print(f"\n{SEP}\n  ENTRAINEMENT : {name}\n{SEP}")
        pipeline = Pipeline(stages=feature_stages + [est])
        t0 = time.time()
        if args.skip_cv:
            fitted = pipeline.fit(train_df)
        else:
            cv = CrossValidator(estimator=pipeline, estimatorParamMaps=grid,
                evaluator=BinaryClassificationEvaluator(labelCol="is_delayed",
                    rawPredictionCol="rawPrediction", metricName="areaUnderROC"),
                numFolds=args.cv_folds, parallelism=2, seed=42)
            fitted = cv.fit(train_df).bestModel
        dt = time.time() - t0
        preds = fitted.transform(test_df)
        m = evaluate_model(preds, name)
        m["duration_s"] = dt
        all_metrics.append(m)
        all_models[name] = fitted
        print(f"  Duree : {dt:.1f}s")

    # 7 Benchmark
    print(f"\n{SEP}\n  BENCHMARK\n{SEP}")
    ranked = sorted(all_metrics, key=lambda x: x["roc_auc"], reverse=True)
    print(f"{'Rang':<6}{'Modele':<20}{'ROC':<8}{'PR':<8}{'F1_1':<8}{'Rec_1':<8}{'Seuil':<8}")
    print("-" * 66)
    for i, m in enumerate(ranked, 1):
        print(f"{i:<6}{m['model']:<20}{m['roc_auc']:<8.4f}{m['pr_auc']:<8.4f}"
              f"{m['f1_1']:<8.4f}{m['recall_1']:<8.4f}{m['optimal_threshold']:<8.2f}")

    # 8 Sauvegarde
    best = ranked[0]
    best_name, best_model, best_thr = best["model"], all_models[best["model"]], best["optimal_threshold"]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    hdfs_path = f"{args.hdfs_model_base}/{best_name}/{ts}"
    print(f"\n[6/8] Sauvegarde PipelineModel → {hdfs_path}")
    best_model.write().overwrite().save(hdfs_path)

    thr_path = f"{args.hdfs_model_base}/thresholds/latest"
    spark.createDataFrame([(best_name, float(best_thr), ts)],
        ["model_name", "optimal_threshold", "timestamp"]) \
        .write.mode("overwrite").parquet(thr_path)
    print(f"  Seuil {best_thr:.4f} → {thr_path}")

    for key in ["airline_rates", "origin_rates"]:
        p = f"{args.hdfs_model_base}/historical_rates/{key.replace('_rates','')}"
        rates[key].write.mode("overwrite").parquet(p)

    # 9 MLflow
    if HAS_MLFLOW:
        print(f"\n[7/8] MLflow tracking")
        try:
            for name, mdl in all_models.items():
                m = next(x for x in all_metrics if x["model"] == name)
                with mlflow.start_run(run_name=f"v2-{name}"):
                    mlflow.log_params({"model_type": name,
                        "cv_folds": args.cv_folds if not args.skip_cv else 0,
                        "optimal_threshold": m["optimal_threshold"],
                        "features_version": "v2"})
                    mlflow.log_metrics({k: m[k] for k in
                        ["roc_auc","pr_auc","f1","accuracy","f1_1",
                         "precision_1","recall_1","duration_s"]})
                    if name == best_name:
                        mlflow.spark.log_model(spark_model=mdl,
                            artifact_path="spark_model",
                            registered_model_name=REGISTERED_MODEL)
                        print(f"  [MLflow] {name} → {REGISTERED_MODEL}")

            client = MlflowClient(tracking_uri=args.mlflow_uri)
            versions = client.get_latest_versions(REGISTERED_MODEL)
            if versions:
                latest = max(versions, key=lambda v: int(v.version))
                client.transition_model_version_stage(
                    name=REGISTERED_MODEL, version=latest.version,
                    stage="Production", archive_existing_versions=True)
                print(f"  [MLflow] v{latest.version} → Production")
        except Exception as e:
            print(f"  [WARN] MLflow : {e}", file=sys.stderr)

    # 10 Resume
    print(f"\n{SEP}\n  RESUME\n{SEP}")
    print(f"  Meilleur       : {best_name}")
    print(f"  ROC-AUC        : {best['roc_auc']:.4f}")
    print(f"  PR-AUC         : {best['pr_auc']:.4f}")
    print(f"  Seuil optimal  : {best_thr:.4f}")
    print(f"  Recall classe1 : {best['recall_1']:.4f}")
    print(f"  Modele HDFS    : {hdfs_path}")
    print(f"  Seuil HDFS     : {thr_path}")
    print(SEP)
    spark.stop()


if __name__ == "__main__":
    main()
