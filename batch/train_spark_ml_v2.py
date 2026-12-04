#!/usr/bin/env python3
"""
FlightFlow Intelligence — Entrainement Spark ML v2 (version finale)
====================================================================
Repond aux exigences ML de la fiche projet :

  * Separation entrainement / validation / test TEMPORELLE (aucun melange) :
        train      = jours  1-20  (ajustement des transformations et des modeles)
        validation = jours 21-24  (choix du seuil de decision et du modele)
        test       = jours 25-31  (evaluation finale, jamais vue avant)
  * Transformations apprises sur l'entrainement UNIQUEMENT (StringIndexer,
    OneHotEncoder, StandardScaler, taux historiques par compagnie / aeroport).
  * Reference simple : « toujours a l'heure » (classe majoritaire).
  * Trois techniques ML comparees (LogisticRegression, RandomForest, GBT),
    avec ponderation de la classe minoritaire (weightCol).
  * Tuning d'UNE technique (la meilleure en validation, ou --tune-model) par
    CrossValidator + ParamGridBuilder sur l'entrainement.
  * Matrice de confusion, precision, rappel, F1 (classe « retard »), ROC-AUC, PR-AUC.
  * Sauvegarde : PipelineModel complet (preparations + classifieur) dans HDFS
    (version datee + alias « latest »), seuils dans HDFS, resultats JSON dans
    docs/ml_results_v2.json, suivi MLflow (runs + registre).

Les variables explicatives sont toutes connues AVANT le depart
(arrival_delay et is_delayed ne servent que de cible).
"""
from __future__ import annotations

import sys
import time
import json
import argparse
import math
from datetime import datetime

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import col, when, lit, sin, cos, avg, broadcast
    from pyspark.sql.types import IntegerType
    from pyspark.ml import Pipeline, PipelineModel
    from pyspark.ml.feature import (
        StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler,
    )
    from pyspark.ml.classification import (
        LogisticRegression, RandomForestClassifier, GBTClassifier,
    )
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
    from pyspark.ml.functions import vector_to_array
except ImportError as exc:  # pragma: no cover
    print(f"[ERREUR CRITIQUE] PySpark : {exc}", file=sys.stderr)
    sys.exit(1)

try:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient
    HAS_MLFLOW = True
except ImportError:  # pragma: no cover
    HAS_MLFLOW = False
    print("[WARN] MLflow non disponible", file=sys.stderr)

HDFS_BASE          = "hdfs://hdfs-namenode:9000/models/flightflow"
MLFLOW_URI_DEFAULT = "http://mlflow-server:5000"
EXPERIMENT_NAME    = "FlightFlow-DelayClassification"
REGISTERED_MODEL   = "FlightFlow-DelayClassifier"
RESULTS_JSON       = "/opt/spark/project/docs/ml_results_v2.json"

TRAIN_LAST_DAY = 20     # jours 1-20  -> entrainement
VALID_LAST_DAY = 24     # jours 21-24 -> validation ; jours 25-31 -> test
DEFAULT_RATE   = 0.20   # taux de repli pour une compagnie / un aeroport inconnu
HIGH_RISK_QUANTILE = 0.90  # niveau HIGH = 10 % des vols les plus risques (validation)

# Variables connues avant le depart.
#  - flight_number et year supprimes (identifiant / constante) ;
#  - « day » (jour du mois) supprime : avec un decoupage temporel, le modele
#    extrapolerait sur des jours jamais vus (21-31) et apprendrait la meteo
#    ponctuelle des jours d'entrainement (tempetes du debut janvier 2022) au lieu
#    d'un effet generalisable. day_of_week et l'heure restent.
NUMERIC_FEATURES = [
    "month", "day_of_week",
    "distance", "scheduled_time", "scheduled_departure",
    "hour_sin", "hour_cos",
]
CATEGORICAL_FEATURES = ["airline", "origin_airport", "destination_airport"]
DERIVED_FEATURES = ["airline_delay_rate", "origin_delay_rate", "distance_x_evening"]
THRESHOLD_GRID = [round(0.05 * i, 2) for i in range(2, 19)]   # 0.10 ... 0.90

SEP = "=" * 80


# ---------------------------------------------------------------------------
# Session et donnees
# ---------------------------------------------------------------------------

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
        # Fiche projet : replication HDFS = 2 (sinon Spark applique le defaut client = 3)
        .config("spark.hadoop.dfs.replication", "2")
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
        print("[ERREUR] Dataset vide", file=sys.stderr)
        sys.exit(1)
    print(f"  {n:,} vols")
    return df, n


def build_base_features(df):
    """Variables derivees de l'horaire. MEME code que l'inference streaming
    (streaming/predict_streaming.py::build_model_features)."""
    h = (col("scheduled_departure") / 100).cast(IntegerType())
    return (
        df
        .withColumn("hour", h)
        .withColumn("hour_sin", sin(2 * math.pi * h / 24))
        .withColumn("hour_cos", cos(2 * math.pi * h / 24))
        .withColumn("distance_x_evening", when(h >= 18, col("distance")).otherwise(lit(0.0)))
    )


def temporal_split(df):
    train = df.filter(col("day") <= TRAIN_LAST_DAY)
    valid = df.filter((col("day") > TRAIN_LAST_DAY) & (col("day") <= VALID_LAST_DAY))
    test = df.filter(col("day") > VALID_LAST_DAY)
    return train, valid, test


def compute_rates(train_df):
    """Taux de retard historiques calcules sur l'ENTRAINEMENT uniquement."""
    airline_rates = train_df.groupBy("airline").agg(avg("is_delayed").alias("airline_delay_rate"))
    origin_rates = train_df.groupBy("origin_airport").agg(avg("is_delayed").alias("origin_delay_rate"))
    return airline_rates, origin_rates


def enrich(d, airline_rates, origin_rates):
    return (
        d.join(broadcast(airline_rates), on="airline", how="left")
         .join(broadcast(origin_rates), on="origin_airport", how="left")
         .fillna({"airline_delay_rate": DEFAULT_RATE, "origin_delay_rate": DEFAULT_RATE})
    )


def build_feature_stages():
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
           for c in CATEGORICAL_FEATURES]
    ohe = [OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe", handleInvalid="keep")
           for c in CATEGORICAL_FEATURES]
    asm = VectorAssembler(
        inputCols=NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES] + DERIVED_FEATURES,
        outputCol="features_raw", handleInvalid="keep")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=False, withStd=True)
    return idx + ohe + [asm, scaler]


# ---------------------------------------------------------------------------
# Metriques
# ---------------------------------------------------------------------------

def _probs(preds):
    return preds.select(col("is_delayed").cast("int").alias("y"),
                        vector_to_array(col("probability"))[1].alias("p1"))


def confusion_at(pdf, thr):
    s = pdf.select(
        F.sum(when((col("p1") >= thr) & (col("y") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(when((col("p1") >= thr) & (col("y") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(when((col("p1") < thr) & (col("y") == 1), 1).otherwise(0)).alias("fn"),
        F.sum(when((col("p1") < thr) & (col("y") == 0), 1).otherwise(0)).alias("tn"),
    ).first()
    tp, fp, fn, tn = int(s["tp"] or 0), int(s["fp"] or 0), int(s["fn"] or 0), int(s["tn"] or 0)
    prec = tp / (tp + fp) if (tp + fp) else 0.0
    rec = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * prec * rec / (prec + rec) if (prec + rec) else 0.0
    n = tp + fp + fn + tn
    return {"threshold": thr, "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision_1": prec, "recall_1": rec, "f1_1": f1,
            "accuracy": (tp + tn) / n if n else 0.0,
            "predicted_positive_rate": (tp + fp) / n if n else 0.0}


def auc_metrics(preds):
    roc = BinaryClassificationEvaluator(labelCol="is_delayed", rawPredictionCol="rawPrediction",
                                        metricName="areaUnderROC").evaluate(preds)
    pr = BinaryClassificationEvaluator(labelCol="is_delayed", rawPredictionCol="rawPrediction",
                                       metricName="areaUnderPR").evaluate(preds)
    return roc, pr


def best_threshold(pdf):
    """Seuil maximisant le F1 de la classe « retard » (sur la VALIDATION)."""
    best = None
    for thr in THRESHOLD_GRID:
        m = confusion_at(pdf, thr)
        if best is None or m["f1_1"] > best["f1_1"]:
            best = m
    return best


def evaluate(model, valid_e, test_e, name):
    """Choisit le seuil sur la validation puis mesure tout sur le test."""
    pv = model.transform(valid_e).cache()
    pt = model.transform(test_e).cache()
    v_roc, v_pr = auc_metrics(pv)
    pv_p = _probs(pv).cache()
    thr_m = best_threshold(pv_p)
    thr = thr_m["threshold"]
    high_thr = float(pv_p.approxQuantile("p1", [HIGH_RISK_QUANTILE], 0.001)[0])
    if high_thr <= thr:
        high_thr = min(0.99, thr + 0.10)
    t_roc, t_pr = auc_metrics(pt)
    pt_p = _probs(pt).cache()
    test_m = confusion_at(pt_p, thr)
    high_m = confusion_at(pt_p, high_thr)
    mean_p = pt_p.agg(F.avg("p1")).first()[0]
    res = {
        "model": name,
        "valid_roc_auc": v_roc, "valid_pr_auc": v_pr, "valid_f1_1": thr_m["f1_1"],
        "threshold": thr, "high_risk_threshold": round(high_thr, 4),
        "test_roc_auc": t_roc, "test_pr_auc": t_pr,
        "test": test_m,
        "test_high_tier": {"share": high_m["predicted_positive_rate"],
                           "precision": high_m["precision_1"]},
        "test_mean_probability": mean_p,
    }
    print(f"  [{name}] VALID  ROC={v_roc:.4f} PR={v_pr:.4f} | seuil F1-optimal={thr:.2f} "
          f"(F1_1={thr_m['f1_1']:.4f}) | seuil HIGH={high_thr:.3f}")
    print(f"  [{name}] TEST   ROC={t_roc:.4f} PR={t_pr:.4f} | P={test_m['precision_1']:.4f} "
          f"R={test_m['recall_1']:.4f} F1={test_m['f1_1']:.4f} Acc={test_m['accuracy']:.4f}")
    print(f"  [{name}] TEST   TN={test_m['tn']} FP={test_m['fp']} FN={test_m['fn']} TP={test_m['tp']}"
          f" | vols signales={test_m['predicted_positive_rate']:.1%}")
    for d in (pv, pt, pv_p, pt_p):
        d.unpersist()
    return res


def baseline_metrics(test_e):
    """Reference « toujours a l'heure » : predit 0 pour tous les vols."""
    s = test_e.agg(F.count("*").alias("n"), F.sum("is_delayed").alias("pos")).first()
    n, pos = int(s["n"]), int(s["pos"])
    return {"model": "Reference (toujours a l'heure)", "tp": 0, "fp": 0, "fn": pos,
            "tn": n - pos, "precision_1": 0.0, "recall_1": 0.0, "f1_1": 0.0,
            "accuracy": (n - pos) / n, "test_roc_auc": 0.5}


# ---------------------------------------------------------------------------
# Modeles et grilles
# ---------------------------------------------------------------------------

def base_models():
    lr = LogisticRegression(labelCol="is_delayed", featuresCol="features",
                            weightCol="class_weight", maxIter=50, regParam=0.01,
                            family="binomial")
    rf = RandomForestClassifier(labelCol="is_delayed", featuresCol="features",
                                weightCol="class_weight", numTrees=50, maxDepth=8,
                                maxBins=64, seed=42)
    gbt = GBTClassifier(labelCol="is_delayed", featuresCol="features",
                        weightCol="class_weight", maxIter=30, maxDepth=5,
                        stepSize=0.1, maxBins=64, seed=42)
    return {"LogisticRegression": lr, "RandomForest": rf, "GBTClassifier": gbt}


def param_grid(name, est):
    if name == "LogisticRegression":
        return (ParamGridBuilder()
                .addGrid(est.regParam, [0.0, 0.001, 0.01, 0.1])
                .addGrid(est.elasticNetParam, [0.0, 0.5]).build())
    if name == "RandomForest":
        return (ParamGridBuilder()
                .addGrid(est.numTrees, [50, 100])
                .addGrid(est.maxDepth, [8, 12]).build())
    return (ParamGridBuilder()
            .addGrid(est.maxDepth, [4, 6])
            .addGrid(est.maxIter, [30, 60]).build())


def describe_params(name, model):
    keys = {"LogisticRegression": ["regParam", "elasticNetParam", "maxIter"],
            "RandomForest": ["numTrees", "maxDepth"],
            "GBTClassifier": ["maxDepth", "maxIter", "stepSize"]}[name]
    out = {}
    for k in keys:
        try:
            out[k] = model.getOrDefault(model.getParam(k))
        except Exception:
            pass
    return out


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--hdfs-path", default="hdfs://hdfs-namenode:9000/data/raw/flights")
    parser.add_argument("--hdfs-model-base", default=HDFS_BASE)
    parser.add_argument("--mlflow-uri", default=MLFLOW_URI_DEFAULT)
    parser.add_argument("--cv-folds", type=int, default=3)
    parser.add_argument("--tune-model", default="auto",
                        choices=["auto", "LogisticRegression", "RandomForest", "GBTClassifier"])
    parser.add_argument("--skip-cv", action="store_true", help="Compare les 3 modeles sans tuning")
    parser.add_argument("--results-json", default=RESULTS_JSON)
    parser.add_argument("--master", default="auto")
    args = parser.parse_args()

    t_start = time.time()
    print(SEP)
    print("  FlightFlow Spark ML v2 — comparaison de 3 techniques + tuning d'une technique")
    print(SEP)

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # 1-2. Donnees + variables derivees
    df, n_total = load_hdfs_data(spark, args.hdfs_path)
    df = build_base_features(df)

    # 3. Decoupage temporel + taux historiques (train uniquement)
    print("\n[2/8] Decoupage temporel et taux historiques (entrainement uniquement)")
    train_df, valid_df, test_df = temporal_split(df)
    airline_rates, origin_rates = compute_rates(train_df)
    train_e = enrich(train_df, airline_rates, origin_rates)
    valid_e = enrich(valid_df, airline_rates, origin_rates)
    test_e = enrich(test_df, airline_rates, origin_rates)

    stats = {}
    for nm, d in (("train", train_df), ("valid", valid_df), ("test", test_df)):
        s = d.agg(F.count("*").alias("n"), F.avg("is_delayed").alias("rate")).first()
        stats[nm] = {"rows": int(s["n"]), "delay_rate": float(s["rate"])}
        print(f"  {nm:<6}: {s['n']:>7,} vols | taux de retard {s['rate']:.2%}")
    pos = train_df.filter(col("is_delayed") == 1).count()
    neg = stats["train"]["rows"] - pos
    ratio = neg / max(pos, 1)
    print(f"  Desequilibre (train) : {pos:,} retards / {neg:,} a l'heure -> poids classe 1 = {ratio:.2f}")
    train_e = train_e.withColumn("class_weight", when(col("is_delayed") == 1, lit(ratio)).otherwise(lit(1.0)))

    # 4. Preparations ajustees sur l'entrainement uniquement, puis appliquees a valid/test
    print("\n[3/8] Ajustement des preparations (StringIndexer, OneHotEncoder, Scaler) sur train")
    feat_model = Pipeline(stages=build_feature_stages()).fit(train_e)
    train_f = feat_model.transform(train_e).select("features", "is_delayed", "class_weight").cache()
    valid_f = feat_model.transform(valid_e).select("features", "is_delayed").cache()
    test_f = feat_model.transform(test_e).select("features", "is_delayed").cache()
    print(f"  Vecteur de variables : {train_f.first()['features'].size} dimensions")

    # 5. Reference simple
    baseline = baseline_metrics(test_e)
    print(f"\n[4/8] Reference « toujours a l'heure » (test) : exactitude={baseline['accuracy']:.4f}, rappel=0")

    # 6. Comparaison des trois techniques
    print(f"\n[5/8] Comparaison de 3 techniques (seuil choisi sur la validation)")
    results, fitted = [], {}
    for name, est in base_models().items():
        t0 = time.time()
        clf = est.fit(train_f)
        dt = time.time() - t0
        r = evaluate(clf, valid_f, test_f, name)
        r["duration_s"] = dt
        r["params"] = describe_params(name, clf)
        r["stage"] = "comparaison"
        print(f"  [{name}] entrainement {dt:.1f}s | params {r['params']}")
        results.append(r)
        fitted[name] = clf

    ranked = sorted(results, key=lambda x: x["valid_pr_auc"], reverse=True)
    print("\n  Classement (PR-AUC validation) : " + " > ".join(r["model"] for r in ranked))

    # 7. Tuning d'une seule technique
    tuned = None
    tune_name = ranked[0]["model"] if args.tune_model == "auto" else args.tune_model
    if not args.skip_cv:
        print(f"\n[6/8] Tuning de {tune_name} : CrossValidator {args.cv_folds} plis (PR-AUC) sur train")
        est = base_models()[tune_name]
        grid = param_grid(tune_name, est)
        cv = CrossValidator(
            estimator=est, estimatorParamMaps=grid,
            evaluator=BinaryClassificationEvaluator(labelCol="is_delayed",
                rawPredictionCol="rawPrediction", metricName="areaUnderPR"),
            numFolds=args.cv_folds, parallelism=2, seed=42)
        t0 = time.time()
        cvm = cv.fit(train_f)
        dt = time.time() - t0
        grid_scores = []
        for pm, score in zip(grid, cvm.avgMetrics):
            grid_scores.append({"params": {p.name: v for p, v in pm.items()}, "cv_pr_auc": score})
            print(f"    {grid_scores[-1]['params']} -> PR-AUC CV = {score:.4f}")
        tuned = evaluate(cvm.bestModel, valid_f, test_f, f"{tune_name} (tuned)")
        tuned.update({"duration_s": dt, "params": describe_params(tune_name, cvm.bestModel),
                      "stage": "tuning", "grid": grid_scores, "base_model": tune_name,
                      "cv_folds": args.cv_folds, "n_fits": len(grid) * args.cv_folds})
        print(f"  Meilleurs parametres : {tuned['params']} ({dt:.0f}s, {tuned['n_fits']} ajustements)")
        fitted[f"{tune_name} (tuned)"] = cvm.bestModel

    # 8. Choix final : modele tune s'il fait mieux en validation, sinon le meilleur de base
    candidates = results + ([tuned] if tuned else [])
    final = max(candidates, key=lambda x: x["valid_pr_auc"])
    final_name = final["model"]
    family = final_name.replace(" (tuned)", "")
    print(f"\n[7/8] Modele retenu : {final_name} (seuil {final['threshold']:.2f}, "
          f"HIGH >= {final['high_risk_threshold']:.3f})")

    # PipelineModel complet = preparations ajustees + classifieur (pret pour l'inference)
    full_model = PipelineModel(stages=feat_model.stages + [fitted[final_name]])
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    hdfs_path = f"{args.hdfs_model_base}/{family}/{ts}"
    latest_path = f"{args.hdfs_model_base}/{family}/latest"
    full_model.write().overwrite().save(hdfs_path)
    full_model.write().overwrite().save(latest_path)
    print(f"  PipelineModel -> {hdfs_path} (+ alias {latest_path})")

    thr_path = f"{args.hdfs_model_base}/thresholds/latest"
    spark.createDataFrame(
        [(family, float(final["threshold"]), float(final["high_risk_threshold"]), ts, hdfs_path)],
        ["model_name", "optimal_threshold", "high_risk_threshold", "timestamp", "model_path"],
    ).coalesce(1).write.mode("overwrite").parquet(thr_path)
    for key, d in (("airline", airline_rates), ("origin", origin_rates)):
        d.coalesce(1).write.mode("overwrite").parquet(f"{args.hdfs_model_base}/historical_rates/{key}")
    print(f"  Seuils -> {thr_path} | taux historiques -> {args.hdfs_model_base}/historical_rates/")

    # MLflow : un run par technique + run de tuning ; seul le modele retenu est enregistre
    mlflow_version = None
    if HAS_MLFLOW:
        print(f"\n[8/8] MLflow tracking ({args.mlflow_uri})")
        try:
            mlflow.set_tracking_uri(args.mlflow_uri)
            mlflow.set_experiment(EXPERIMENT_NAME)
            for r in candidates:
                with mlflow.start_run(run_name=f"v2-{r['model'].replace(' ', '-')}"):
                    mlflow.log_params({**{k: str(v) for k, v in r["params"].items()},
                                       "stage": r["stage"], "threshold": r["threshold"],
                                       "split": "train j1-20 / valid j21-24 / test j25-31",
                                       "features_version": "v2"})
                    mlflow.log_metrics({
                        "valid_pr_auc": r["valid_pr_auc"], "valid_roc_auc": r["valid_roc_auc"],
                        "test_roc_auc": r["test_roc_auc"], "test_pr_auc": r["test_pr_auc"],
                        "test_precision_1": r["test"]["precision_1"],
                        "test_recall_1": r["test"]["recall_1"],
                        "test_f1_1": r["test"]["f1_1"], "test_accuracy": r["test"]["accuracy"],
                        "tp": r["test"]["tp"], "fp": r["test"]["fp"],
                        "fn": r["test"]["fn"], "tn": r["test"]["tn"],
                        "duration_s": r["duration_s"]})
                    if r["model"] == final_name:
                        mlflow.set_tag("hdfs_model_path", hdfs_path)
                        mlflow.spark.log_model(spark_model=full_model, artifact_path="spark_model",
                                               registered_model_name=REGISTERED_MODEL)
            client = MlflowClient(tracking_uri=args.mlflow_uri)
            versions = client.search_model_versions(f"name='{REGISTERED_MODEL}'")
            if versions:
                latest = max(versions, key=lambda v: int(v.version))
                mlflow_version = int(latest.version)
                client.transition_model_version_stage(
                    name=REGISTERED_MODEL, version=latest.version,
                    stage="Production", archive_existing_versions=True)
                print(f"  [MLflow] {REGISTERED_MODEL} v{latest.version} -> Production")
        except Exception as e:  # MLflow ne doit jamais bloquer le pipeline
            print(f"  [WARN] MLflow : {e}", file=sys.stderr)

    summary = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "dataset": {"hdfs_path": args.hdfs_path, "rows": n_total, **stats,
                    "class_weight_ratio": ratio,
                    "feature_dim": int(train_f.first()["features"].size)},
        "baseline": baseline, "comparison": results, "tuning": tuned,
        "final": {"model": final_name, "family": family, "hdfs_path": hdfs_path,
                  "latest_path": latest_path, "threshold": final["threshold"],
                  "high_risk_threshold": final["high_risk_threshold"],
                  "mlflow_version": mlflow_version},
        "total_duration_s": time.time() - t_start,
    }
    try:
        with open(args.results_json, "w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2, ensure_ascii=False, default=float)
        print(f"  Resultats -> {args.results_json}")
    except OSError as e:
        print(f"  [WARN] JSON non ecrit : {e}", file=sys.stderr)

    print(f"\n{SEP}\n  RESUME (jeu de test, jours 25-31)\n{SEP}")
    print(f"  {'Modele':<28}{'ROC':>7}{'PR':>7}{'Prec':>7}{'Rapp':>7}{'F1':>7}{'Seuil':>7}")
    print(f"  {baseline['model']:<28}{0.5:>7.3f}{'-':>7}{0.0:>7.3f}{0.0:>7.3f}{0.0:>7.3f}{'-':>7}")
    for r in candidates:
        t = r["test"]
        print(f"  {r['model']:<28}{r['test_roc_auc']:>7.3f}{r['test_pr_auc']:>7.3f}"
              f"{t['precision_1']:>7.3f}{t['recall_1']:>7.3f}{t['f1_1']:>7.3f}{r['threshold']:>7.2f}")
    print(f"  Retenu : {final_name} -> {hdfs_path}")
    print(f"  Duree totale : {summary['total_duration_s']:.0f}s")
    print(SEP)
    spark.stop()


if __name__ == "__main__":
    main()
