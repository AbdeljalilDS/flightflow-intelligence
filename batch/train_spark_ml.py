#!/usr/bin/env python3
"""
FlightFlow Intelligence — Entraînement Spark ML, Benchmark & MLflow Registry (Semaine 3)
==========================================================================================

Conformité fiche projet (Sections 2, 3, 4, 8) :
  ✅ Exécution sur cluster distribué Spark (--master spark://spark-master:7077)
  ✅ Lecture depuis HDFS voie froide (hdfs://hdfs-namenode:9000/flightflow/parquet)
  ✅ Zéro Data Leakage (uniquement features pré-départ)
  ✅ Split temporel (jours 1-24 → train | jours 25-31 → test)
  ✅ Fit des transformations sur le train uniquement
  ✅ 5 algorithmes : LogisticRegression, RandomForest, GBT, XGBoost*, LightGBM*
     (* nécessite les packages Spark optionnels — dégradation gracieuse si absents)
  ✅ Compensation déséquilibre : weightCol (LR), scale_pos_weight (XGB), isUnbalance (LGB)
  ✅ Tuning obligatoire via CrossValidator + ParamGridBuilder (meilleur modèle)
  ✅ Matrice de confusion complète + interprétation FP/FN métier (Section 8)
  ✅ Sauvegarde PipelineModel dans HDFS (prêt pour inférence streaming Semaine 4)
  ✅ Versionnage dans MLflow (tracking + Registry + promotion Production)

Packages spark-submit requis pour les 5 modèles :
    --packages ml.dmlc:xgboost4j-spark_2.12:2.0.3,\\
               com.microsoft.azure:synapseml_2.12:0.11.4
    --repositories https://mmlspark.azureedge.net/maven

Lancement rapide (3 modèles MLlib sans packages optionnels) :
    docker exec spark-master spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/spark/project/batch/train_spark_ml.py --skip-cv

Lancement complet (5 modèles + CrossValidator) :
    docker exec spark-master spark-submit \\
        --master spark://spark-master:7077 \\
        --packages ml.dmlc:xgboost4j-spark_2.12:2.0.3,com.microsoft.azure:synapseml_2.12:0.11.4 \\
        --repositories https://mmlspark.azureedge.net/maven \\
        /opt/spark/project/batch/train_spark_ml.py --cv-folds 3
"""

import sys
import argparse
import math
from datetime import datetime

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import col, when, lit, sin, cos, avg
    from pyspark.sql.types import DoubleType, IntegerType
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import (
        StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler,
    )
    from pyspark.ml.classification import (
        LogisticRegression,
        RandomForestClassifier,
        GBTClassifier,
    )
    from pyspark.ml.evaluation import (
        BinaryClassificationEvaluator,
        MulticlassClassificationEvaluator,
    )
    from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
except ImportError as exc:
    print(f"[ERREUR CRITIQUE] PySpark non disponible : {exc}", file=sys.stderr)
    sys.exit(1)

# ── XGBoost pour Spark (package optionnel : ml.dmlc:xgboost4j-spark_2.12:2.0.3) ─────────
try:
    from xgboost.spark import SparkXGBClassifier
    HAS_XGB_SPARK = True
    print("[INFO] XGBoost Spark binding disponible.")
except ImportError:
    HAS_XGB_SPARK = False
    print("[WARN] xgboost.spark non disponible — XGBoost sera ignoré.", file=sys.stderr)
    print("       Ajoutez --packages ml.dmlc:xgboost4j-spark_2.12:2.0.3", file=sys.stderr)

# ── LightGBM via SynapseML (package optionnel : com.microsoft.azure:synapseml_2.12:0.11.4) ─
try:
    from synapse.ml.lightgbm import LightGBMClassifier
    HAS_LGB_SPARK = True
    print("[INFO] SynapseML LightGBM Spark binding disponible.")
except ImportError:
    HAS_LGB_SPARK = False
    print("[WARN] synapse.ml.lightgbm non disponible — LightGBM sera ignoré.", file=sys.stderr)
    print("       Ajoutez --packages com.microsoft.azure:synapseml_2.12:0.11.4", file=sys.stderr)

# ── MLflow ────────────────────────────────────────────────────────────────────────────────
try:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient
    MLFLOW_AVAILABLE = True
except ImportError:
    print("[WARN] MLflow non disponible — tracking désactivé.", file=sys.stderr)
    MLFLOW_AVAILABLE = False


# ---------------------------------------------------------------------------
# Constantes du projet
# ---------------------------------------------------------------------------
MLFLOW_TRACKING_URI = "http://mlflow-server:5000"
EXPERIMENT_NAME     = "FlightFlow-DelayClassification"
REGISTERED_MODEL    = "FlightFlow-DelayClassifier"

HDFS_PARQUET_PATH   = "hdfs://hdfs-namenode:9000/flightflow/parquet"
HDFS_MODEL_BASE     = "hdfs://hdfs-namenode:9000/models/flightflow"

TARGET_COL          = "is_delayed"
RANDOM_SEED         = 42
TWO_PI              = 2.0 * math.pi

# Features numériques — ZÉRO leakage (disponibles AVANT le départ)
NUMERIC_FEATURES = [
    "distance",
    "scheduled_time",
    "hour_sin", "hour_cos",
    "month_sin", "month_cos",
    "dow_sin", "dow_cos",
    "is_peak_hour",
    "is_weekend",
    "estimated_speed_mph",
    "hist_airline_delay_rate",
    "hist_origin_delay_rate",
]

CATEGORICAL_FEATURES = [
    "airline",
    "origin_airport",
    "destination_airport",
]

SEPARATOR = "=" * 75


# ---------------------------------------------------------------------------
# Session Spark
# ---------------------------------------------------------------------------

def create_spark_session(master_url: str = "spark://spark-master:7077") -> SparkSession:
    """Initialise la session Spark optimisée pour le ML sur cluster + HDFS."""
    builder = (
        SparkSession.builder
        .appName("FlightFlow-SparkML-5Models-Semaine3")
        .config("spark.driver.memory",                 "1g")
        .config("spark.executor.memory",               "1g")
        .config("spark.executor.cores",                "2")
        .config("spark.sql.shuffle.partitions",        "8")
        .config("spark.hadoop.fs.defaultFS",           "hdfs://hdfs-namenode:9000")
        .config("spark.hadoop.dfs.replication",        "2")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.inMemoryColumnarStorage.compressed", "true")
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Feature Engineering (ZÉRO Data Leakage)
# ---------------------------------------------------------------------------

def build_features(df):
    """
    Construit toutes les features à partir des colonnes brutes.

    RÈGLE D'OR : uniquement des informations disponibles AVANT le départ.
    Interdit (post-départ) : actual_elapsed_time, air_time, wheels_on,
                             arr_delay, dep_delay, carrier_delay, weather_delay.
    Autorisé  (pré-départ) : heure prévue, distance, compagnie, aéroport, jour/mois.
    """
    dep_hour = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min  = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    df = (
        df
        .withColumn("continuous_hour", continuous_hour)
        .withColumn("hour_sin", sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos", cos(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("month_sin", sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos", cos((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("dow_sin",   sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos",   cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("is_peak_hour",
            when(
                ((dep_hour >= 7) & (dep_hour <= 9)) |
                ((dep_hour >= 16) & (dep_hour <= 19)),
                1.0
            ).otherwise(0.0)
        )
        .withColumn("is_weekend",
            when(col("day_of_week").isin(6, 7), 1.0).otherwise(0.0)
        )
        .withColumn("estimated_speed_mph",
            col("distance") / (col("scheduled_time") / 60.0)
        )
    )
    return df


def compute_historical_rates(train_df):
    """
    Taux de retard historiques par compagnie et par aéroport.
    Calculés sur le TRAIN UNIQUEMENT pour éviter le data leakage sur le test.
    """
    airline_rates = (
        train_df
        .groupBy("airline")
        .agg(avg(col(TARGET_COL).cast(DoubleType())).alias("hist_airline_delay_rate"))
    )
    origin_rates = (
        train_df
        .groupBy("origin_airport")
        .agg(avg(col(TARGET_COL).cast(DoubleType())).alias("hist_origin_delay_rate"))
    )
    return airline_rates, origin_rates


def save_historical_rates_to_hdfs(
    airline_rates, origin_rates, hdfs_base: str
) -> str:
    """
    Sauvegarde les taux historiques dans HDFS en Parquet.

    Ces taux sont lus au démarrage par predict_streaming.py pour éliminer
    le training-serving skew : le streaming utilise les mêmes valeurs
    que celles calculées lors de l'entraînement (pas une constante nationale).

    Chemin : {hdfs_base}/historical_rates/airline/   (airline → hist_airline_delay_rate)
              {hdfs_base}/historical_rates/origin/    (origin_airport → hist_origin_delay_rate)
    """
    airline_path = f"{hdfs_base}/historical_rates/airline"
    origin_path  = f"{hdfs_base}/historical_rates/origin"

    try:
        airline_rates.write.mode("overwrite").parquet(airline_path)
        origin_rates.write.mode("overwrite").parquet(origin_path)
        print(f"  [HDFS] ✅ Taux historiques compagnies  → {airline_path}")
        print(f"  [HDFS] ✅ Taux historiques aéroports   → {origin_path}")
    except Exception as exc:
        print(f"  [WARN] Sauvegarde taux historiques HDFS échouée : {exc}", file=sys.stderr)

    return hdfs_base


def join_historical_rates(df, airline_rates, origin_rates):
    """Joint les taux historiques sur un DataFrame (train ou test)."""
    global_rate = airline_rates.agg(avg("hist_airline_delay_rate")).collect()[0][0] or 0.0
    return (
        df
        .join(airline_rates, on="airline", how="left")
        .join(origin_rates,  on="origin_airport", how="left")
        .fillna({
            "hist_airline_delay_rate": global_rate,
            "hist_origin_delay_rate":  global_rate,
        })
    )


# ---------------------------------------------------------------------------
# Split temporel (jamais randomSplit sur données temporelles)
# ---------------------------------------------------------------------------

def temporal_split(df):
    """
    Split temporel strict : jours 1-24 → entraînement, jours 25-31 → test.
    Préserve la causalité temporelle et évite la fuite de +5 à +15 pts ROC-AUC.
    """
    train_df = df.filter(col("day") <= 24)
    test_df  = df.filter(col("day") > 24)

    n_train = train_df.count()
    n_test  = test_df.count()

    if n_train == 0 or n_test == 0:
        print("[WARN] Split déséquilibré — relaxation à day<=20", file=sys.stderr)
        train_df = df.filter(col("day") <= 20)
        test_df  = df.filter(col("day") > 20)
        n_train  = train_df.count()
        n_test   = test_df.count()

    r_train = train_df.filter(col(TARGET_COL) == 1).count() / max(n_train, 1) * 100
    r_test  = test_df.filter(col(TARGET_COL) == 1).count() / max(n_test, 1) * 100

    print(f"\n[SPLIT] Train : {n_train:,} vols (jours 1-24)  — taux retard : {r_train:.1f}%")
    print(f"[SPLIT] Test  : {n_test:,} vols (jours 25-31) — taux retard : {r_test:.1f}%")
    print(f"[SPLIT] Ratio train/total : {n_train/(n_train+n_test)*100:.1f}%")

    return train_df, test_df


def add_class_weight(train_df):
    """
    Colonne class_weight pour compenser le déséquilibre des classes (Logistic Regression).
    Retourne aussi le ratio pour scale_pos_weight (XGBoost) et isUnbalance (LightGBM).
    """
    n_total = train_df.count()
    n_pos   = train_df.filter(col(TARGET_COL) == 1).count()
    n_neg   = n_total - n_pos
    ratio   = n_neg / max(n_pos, 1)

    print(f"\n[IMBALANCE] Vols à l'heure : {n_neg:,} ({n_neg/n_total*100:.1f}%)")
    print(f"[IMBALANCE] Vols retardés  : {n_pos:,} ({n_pos/n_total*100:.1f}%)")
    print(f"[IMBALANCE] scale_pos_weight (XGBoost)       : {ratio:.2f}")
    print(f"[IMBALANCE] weightCol → class_weight (LR)    : ratio × 1.0 par défaut")
    print(f"[IMBALANCE] isUnbalance=True (LightGBM)      : activé automatiquement")

    df = train_df.withColumn(
        "class_weight",
        when(col(TARGET_COL) == 1, ratio).otherwise(1.0),
    )
    return df, ratio


# ---------------------------------------------------------------------------
# Pipeline ML (préparation commune pour tous les modèles)
# ---------------------------------------------------------------------------

def build_pipeline(classifier):
    """
    Pipeline Spark ML complet :
      StringIndexer × 3 → OneHotEncoder → VectorAssembler → StandardScaler → Classifier

    Le Pipeline est ENTIER et sauvegardé tel quel dans HDFS.
    En Semaine 4 : model.transform(kafka_df) sans prétraitement manuel.
    """
    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        for c in CATEGORICAL_FEATURES
    ]
    encoder = OneHotEncoder(
        inputCols     = [f"{c}_idx" for c in CATEGORICAL_FEATURES],
        outputCols    = [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        handleInvalid = "keep",
    )
    all_feature_cols = NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES]
    assembler = VectorAssembler(
        inputCols     = all_feature_cols,
        outputCol     = "raw_features",
        handleInvalid = "skip",
    )
    scaler = StandardScaler(
        inputCol = "raw_features",
        outputCol = "features",
        withMean  = False,   # False car vecteurs sparse (après OHE)
        withStd   = True,
    )
    return Pipeline(stages=[*indexers, encoder, assembler, scaler, classifier])


# ---------------------------------------------------------------------------
# Évaluation complète du modèle (Section 4 & 8 fiche)
# ---------------------------------------------------------------------------

def evaluate_model(model, test_df, model_name: str, prob_col: str = "probability") -> dict:
    """
    Calcule toutes les métriques de classification et affiche la matrice de confusion.

    FP (Faux Positif) : vol prédit retardé → départ à l'heure → fausse alerte opérationnelle.
    FN (Faux Négatif) : vol prédit à l'heure → retard réel → coût financier critique.
    """
    predictions = model.transform(test_df)
    predictions.cache()

    # Certains modèles (SynapseML LightGBM) utilisent un nom de colonne différent
    raw_pred_col = "rawPrediction" if "rawPrediction" in [f.name for f in predictions.schema.fields] else prob_col

    roc_evaluator = BinaryClassificationEvaluator(
        labelCol=TARGET_COL, rawPredictionCol=raw_pred_col, metricName="areaUnderROC",
    )
    pr_evaluator = BinaryClassificationEvaluator(
        labelCol=TARGET_COL, rawPredictionCol=raw_pred_col, metricName="areaUnderPR",
    )
    acc_evaluator = MulticlassClassificationEvaluator(
        labelCol=TARGET_COL, predictionCol="prediction", metricName="accuracy",
    )
    f1_evaluator = MulticlassClassificationEvaluator(
        labelCol=TARGET_COL, predictionCol="prediction", metricName="f1",
    )

    roc_auc  = roc_evaluator.evaluate(predictions)
    pr_auc   = pr_evaluator.evaluate(predictions)
    accuracy = acc_evaluator.evaluate(predictions)
    f1       = f1_evaluator.evaluate(predictions)

    # Matrice de confusion manuelle
    tp = predictions.filter((col("prediction") == 1) & (col(TARGET_COL) == 1)).count()
    fp = predictions.filter((col("prediction") == 1) & (col(TARGET_COL) == 0)).count()
    fn = predictions.filter((col("prediction") == 0) & (col(TARGET_COL) == 1)).count()
    tn = predictions.filter((col("prediction") == 0) & (col(TARGET_COL) == 0)).count()

    precision_1 = tp / max(tp + fp, 1)
    recall_1    = tp / max(tp + fn, 1)
    f1_1        = 2 * precision_1 * recall_1 / max(precision_1 + recall_1, 1e-9)
    fpr         = fp / max(fp + tn, 1) * 100
    fnr         = fn / max(fn + tp, 1) * 100

    sep = "—" * 62
    print(f"\n{sep}")
    print(f"  RÉSULTATS — {model_name}")
    print(sep)
    print(f"  ROC-AUC       : {roc_auc:.4f}   (objectif ≥ 0.70)")
    print(f"  PR-AUC        : {pr_auc:.4f}   (robuste aux déséquilibres)")
    print(f"  Accuracy      : {accuracy:.4f}")
    print(f"  F1-Score      : {f1:.4f}   (pondéré toutes classes)")
    print(f"  Precision [1] : {precision_1:.4f}   (vols retardés bien identifiés)")
    print(f"  Recall    [1] : {recall_1:.4f}   (couverture des vrais retards)")
    print(f"  F1        [1] : {f1_1:.4f}")
    print(f"\n  MATRICE DE CONFUSION")
    print(f"  {'':>22} Prédit:À l'heure  Prédit:Retardé")
    print(f"  {'Réel:À l heure':>22}   TN={tn:>8,}      FP={fp:>8,}")
    print(f"  {'Réel:Retardé':>22}   FN={fn:>8,}      TP={tp:>8,}")
    print(f"\n  INTERPRÉTATION MÉTIER (Section 8 fiche)")
    print(f"  FP={fp:,} → Fausse alerte : vol prédit retardé, part à l'heure.")
    print(f"    Impact : notification inutile, mobilisation personnel, perte confiance.")
    print(f"  FN={fn:,} → Retard manqué (coût critique) : vol prédit à l'heure, retard réel.")
    print(f"    Impact : correspondances ratées, indemnisations, cascade de retards.")
    print(f"  Taux fausse alerte (FPR) : {fpr:.1f}% | Taux retard manqué (FNR) : {fnr:.1f}%")
    print(sep)

    predictions.unpersist()

    return {
        "model":       model_name,
        "roc_auc":     round(roc_auc,     4),
        "pr_auc":      round(pr_auc,      4),
        "accuracy":    round(accuracy,    4),
        "f1_score":    round(f1,          4),
        "precision_1": round(precision_1, 4),
        "recall_1":    round(recall_1,    4),
        "f1_1":        round(f1_1,        4),
        "tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn),
    }


# ---------------------------------------------------------------------------
# Entraînement + MLflow Tracking
# ---------------------------------------------------------------------------

def train_and_track(
    train_df, test_df,
    model_name: str,
    classifier,
    param_grid=None,
    n_folds: int = 3,
) -> tuple:
    """
    Entraîne le pipeline ML + track dans MLflow.
    Si param_grid fourni → CrossValidator (Exigence 6).
    Retourne (best_model, metrics).
    """
    print(f"\n{SEPARATOR}")
    print(f"  ENTRAÎNEMENT : {model_name}")
    print(SEPARATOR)

    pipeline = build_pipeline(classifier)
    t0       = datetime.now()

    run_ctx = (
        mlflow.start_run(run_name=f"FlightFlow-{model_name}")
        if MLFLOW_AVAILABLE else _NullContext()
    )

    with run_ctx:
        if MLFLOW_AVAILABLE:
            mlflow.log_params({
                "model_type":           model_name,
                "num_numeric_features": len(NUMERIC_FEATURES),
                "num_cat_features":     len(CATEGORICAL_FEATURES),
                "train_size":           train_df.count(),
                "test_size":            test_df.count(),
                "split_method":         "temporal_day_1_to_24",
                "cv_folds":             n_folds if param_grid is not None else 0,
                "cv_combinations":      len(param_grid) if param_grid is not None else 0,
                "random_seed":          RANDOM_SEED,
            })

        if param_grid is not None:
            evaluator = BinaryClassificationEvaluator(
                labelCol=TARGET_COL, rawPredictionCol="rawPrediction",
                metricName="areaUnderROC",
            )
            cv = CrossValidator(
                estimator          = pipeline,
                estimatorParamMaps = param_grid,
                evaluator          = evaluator,
                numFolds           = n_folds,
                seed               = RANDOM_SEED,
                parallelism        = 2,
            )
            n_combos = len(param_grid)
            print(f"  CrossValidator : {n_combos} combinaisons × {n_folds} folds = {n_combos * n_folds} fits")
            model      = cv.fit(train_df)
            best_model = model.bestModel
            print(f"  → Meilleure combinaison sélectionnée automatiquement.")
        else:
            print(f"  Fit direct (mode rapide)")
            model      = pipeline.fit(train_df)
            best_model = model

        duration = (datetime.now() - t0).total_seconds()
        print(f"  Durée : {duration:.1f}s")

        metrics = evaluate_model(best_model, test_df, model_name)

        if MLFLOW_AVAILABLE:
            mlflow.log_metrics({
                "roc_auc":          metrics["roc_auc"],
                "pr_auc":           metrics["pr_auc"],
                "accuracy":         metrics["accuracy"],
                "f1_score":         metrics["f1_score"],
                "precision_1":      metrics["precision_1"],
                "recall_1":         metrics["recall_1"],
                "f1_class_1":       metrics["f1_1"],
                "tp":               float(metrics["tp"]),
                "fp":               float(metrics["fp"]),
                "fn":               float(metrics["fn"]),
                "tn":               float(metrics["tn"]),
                "train_duration_s": round(duration, 1),
            })
            mlflow.spark.log_model(
                spark_model           = best_model,
                artifact_path         = "spark_model",
                registered_model_name = REGISTERED_MODEL,
            )
            print(f"  [MLflow] PipelineModel enregistré dans '{REGISTERED_MODEL}'.")

    return best_model, metrics


class _NullContext:
    def __enter__(self): return self
    def __exit__(self, *a): pass


# ---------------------------------------------------------------------------
# Sauvegarde du meilleur PipelineModel dans HDFS
# ---------------------------------------------------------------------------

def save_best_model_to_hdfs(best_model, model_name: str, hdfs_base: str) -> str:
    """
    Sauvegarde le PipelineModel complet dans HDFS (Section 3 fiche).
    En Semaine 4 : PipelineModel.load(hdfs_path) → model.transform(kafka_df)
    """
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    hdfs_path = f"{hdfs_base}/{model_name}/{timestamp}"

    print(f"\n  Sauvegarde PipelineModel → {hdfs_path}")
    try:
        best_model.write().overwrite().save(hdfs_path)
        print(f"  [HDFS] ✅ PipelineModel sauvegardé.")
        latest = f"{hdfs_base}/{model_name}/latest"
        try:
            best_model.write().overwrite().save(latest)
            print(f"  [HDFS] ✅ Alias latest → {latest}")
        except Exception:
            pass
    except Exception as exc:
        print(f"  [WARN] Sauvegarde HDFS échouée : {exc}", file=sys.stderr)
        local_path = f"/tmp/flightflow_{model_name}_{timestamp}"
        try:
            best_model.write().overwrite().save(local_path)
            print(f"  [FALLBACK] PipelineModel sauvegardé localement : {local_path}")
            hdfs_path = local_path
        except Exception as exc2:
            print(f"  [ERROR] Sauvegarde locale échouée : {exc2}", file=sys.stderr)

    return hdfs_path


# ---------------------------------------------------------------------------
# Promotion MLflow Registry
# ---------------------------------------------------------------------------

def promote_best_model(all_metrics: list, all_models: dict, hdfs_base: str) -> None:
    """Promeut le meilleur modèle (ROC-AUC) en Production dans MLflow."""
    best      = max(all_metrics, key=lambda m: m["roc_auc"])
    best_name = best["model"]

    print(f"\n{SEPARATOR}")
    print(f"  🏆 MEILLEUR MODÈLE : {best_name}")
    print(f"     ROC-AUC   = {best['roc_auc']:.4f}")
    print(f"     PR-AUC    = {best['pr_auc']:.4f}")
    print(f"     F1 [ret.] = {best['f1_1']:.4f}")
    print(f"     Precision = {best['precision_1']:.4f} | Recall = {best['recall_1']:.4f}")
    print(SEPARATOR)

    if best_name in all_models:
        save_best_model_to_hdfs(all_models[best_name], best_name, hdfs_base)

    if not MLFLOW_AVAILABLE:
        return

    try:
        client   = MlflowClient()
        versions = client.get_latest_versions(REGISTERED_MODEL)
        for v in versions:
            run = client.get_run(v.run_id)
            if run.data.params.get("model_type") == best_name:
                client.transition_model_version_stage(
                    name    = REGISTERED_MODEL,
                    version = v.version,
                    stage   = "Production",
                    archive_existing_versions = True,
                )
                print(f"  [MLflow] Version {v.version} ({best_name}) → Production.")
                return
        if versions:
            latest = max(versions, key=lambda v: int(v.version))
            client.transition_model_version_stage(
                name=REGISTERED_MODEL, version=latest.version,
                stage="Production", archive_existing_versions=True,
            )
            print(f"  [MLflow] Version {latest.version} → Production (fallback).")
    except Exception as exc:
        print(f"  [WARN] Promotion MLflow : {exc}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Tableau benchmark
# ---------------------------------------------------------------------------

def print_benchmark_table(all_metrics: list) -> None:
    """Affiche le tableau comparatif de tous les modèles."""
    print(f"\n{SEPARATOR}")
    print("  TABLEAU BENCHMARK — 5 MODÈLES SPARK ML")
    print(SEPARATOR)
    hdr = (
        f"{'Rang':<5} {'Modèle':<22} {'ROC-AUC':>8} {'PR-AUC':>8} "
        f"{'F1[1]':>7} {'Prec[1]':>8} {'Rec[1]':>7} {'Accuracy':>9} {'FP':>8} {'FN':>8}"
    )
    print(hdr)
    print("—" * len(hdr))

    for i, m in enumerate(sorted(all_metrics, key=lambda x: x["roc_auc"], reverse=True)):
        flag = "🏆" if i == 0 else f"  {i+1}."
        print(
            f"{flag:<5} {m['model']:<22} "
            f"{m['roc_auc']:>8.4f} {m['pr_auc']:>8.4f} "
            f"{m['f1_1']:>7.4f} {m['precision_1']:>8.4f} {m['recall_1']:>7.4f} "
            f"{m['accuracy']:>9.4f} {m['fp']:>8,} {m['fn']:>8,}"
        )
    print(SEPARATOR)
    print("  FP = Fausse alerte | FN = Retard manqué (coût critique)")
    print("  Critère de sélection : ROC-AUC (robuste aux déséquilibres de classes)")
    print(SEPARATOR)


# ---------------------------------------------------------------------------
# Définition des 5 modèles
# ---------------------------------------------------------------------------

def build_models_config(class_ratio: float, skip_cv: bool, cv_folds: int) -> list:
    """
    Construit la liste des 5 modèles avec leur grille de tuning.

    Stratégie de compensation du déséquilibre de classes :
      - LogisticRegression : weightCol='class_weight' (Spark MLlib natif)
      - RandomForest       : pas de weightCol natif → mitigé par bootstrap + OOB
      - GBTClassifier      : pas de weightCol natif → subsamplingRate compensatoire
      - XGBoost (Spark)    : scale_pos_weight=ratio (natif XGBoost)
      - LightGBM (Synapse) : isUnbalance=True (natif LightGBM)
    """
    # ── 1. Logistic Regression — Baseline Linéaire ───────────────────────────
    lr = LogisticRegression(
        featuresCol     = "features",
        labelCol        = TARGET_COL,
        weightCol       = "class_weight",   # class_weight='balanced' équivalent
        maxIter         = 100,
        regParam        = 0.01,
        elasticNetParam = 0.0,
        standardization = False,
    )
    lr_grid = None  # Baseline — pas de tuning

    # ── 2. Random Forest — Ensemble Bagging ─────────────────────────────────
    rf = RandomForestClassifier(
        featuresCol           = "features",
        labelCol              = TARGET_COL,
        # Pas de weightCol dans Spark MLlib RF — l'imbalance est atténué par
        # le bootstrap interne et featureSubsetStrategy="sqrt"
        numTrees              = 100,
        maxDepth              = 10,
        minInstancesPerNode   = 20,
        featureSubsetStrategy = "sqrt",
        seed                  = RANDOM_SEED,
    )
    rf_grid = (
        None if skip_cv else
        ParamGridBuilder()
        .addGrid(rf.numTrees, [50, 100])
        .addGrid(rf.maxDepth, [8, 12])
        .build()
    )

    # ── 3. GBT Classifier — Gradient Boosting ───────────────────────────────
    gbt = GBTClassifier(
        featuresCol     = "features",
        labelCol        = TARGET_COL,
        # subsamplingRate < 1.0 atténue l'effet de l'imbalance sur chaque arbre
        maxIter         = 50,
        maxDepth        = 6,
        stepSize        = 0.1,
        subsamplingRate = 0.8,
        seed            = RANDOM_SEED,
    )
    gbt_grid = (
        None if skip_cv else
        ParamGridBuilder()
        .addGrid(gbt.maxDepth, [4, 6, 8])
        .addGrid(gbt.stepSize, [0.05, 0.1])
        .build()
    )

    models_config = [
        ("LogisticRegression", lr,  lr_grid),
        ("RandomForest",       rf,  rf_grid),
        ("GBTClassifier",      gbt, gbt_grid),
    ]

    # ── 4. XGBoost Spark — scale_pos_weight (class_weight='balanced' équivalent) ─
    if HAS_XGB_SPARK:
        xgb = SparkXGBClassifier(
            features_col      = "features",
            label_col         = TARGET_COL,
            scale_pos_weight  = class_ratio,  # négatifs/positifs → équivalent balanced
            num_round         = 100,
            max_depth         = 6,
            learning_rate     = 0.1,
            subsample         = 0.8,
            colsample_bytree  = 0.8,
            eval_metric       = "aucpr",
            seed              = RANDOM_SEED,
        )
        xgb_grid = (
            None if skip_cv else
            ParamGridBuilder()
            .addGrid(xgb.max_depth, [4, 6])
            .addGrid(xgb.learning_rate, [0.05, 0.1])
            .build()
        )
        models_config.append(("XGBoost", xgb, xgb_grid))
    else:
        print("[SKIP] XGBoost Spark non disponible (package manquant).")

    # ── 5. LightGBM Spark via SynapseML — isUnbalance=True ──────────────────
    if HAS_LGB_SPARK:
        lgb = LightGBMClassifier(
            featuresCol  = "features",
            labelCol     = TARGET_COL,
            isUnbalance  = True,            # équivalent class_weight='balanced'
            numLeaves    = 63,
            numIterations = 200,
            learningRate = 0.05,
            baggingFraction = 0.8,
            featureFraction = 0.8,
            seed         = RANDOM_SEED,
        )
        lgb_grid = (
            None if skip_cv else
            ParamGridBuilder()
            .addGrid(lgb.numLeaves, [31, 63])
            .addGrid(lgb.learningRate, [0.05, 0.1])
            .build()
        )
        models_config.append(("LightGBM", lgb, lgb_grid))
    else:
        print("[SKIP] LightGBM Spark (SynapseML) non disponible (package manquant).")

    return models_config


# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow — 5 modèles Spark ML + CrossValidator + MLflow (Semaine 3)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--hdfs-path", default=HDFS_PARQUET_PATH,
        help=f"Chemin HDFS Parquet (défaut: {HDFS_PARQUET_PATH})",
    )
    parser.add_argument(
        "--hdfs-model-base", default=HDFS_MODEL_BASE,
        help=f"Dossier HDFS de sauvegarde des modèles (défaut: {HDFS_MODEL_BASE})",
    )
    parser.add_argument(
        "--mlflow-uri", default=MLFLOW_TRACKING_URI,
        help=f"URI serveur MLflow (défaut: {MLFLOW_TRACKING_URI})",
    )
    parser.add_argument(
        "--master", default="auto",
        help="URL Master Spark (défaut: auto)",
    )
    parser.add_argument(
        "--skip-cv", action="store_true",
        help="Désactiver CrossValidator (démo rapide) — NE PAS utiliser pour la notation",
    )
    parser.add_argument(
        "--cv-folds", type=int, default=3,
        help="Nombre de folds CrossValidator (défaut: 3)",
    )
    args = parser.parse_args()

    print(SEPARATOR)
    print("  FlightFlow Intelligence — Spark ML 5 Modèles (Semaine 3)")
    print(f"  HDFS data  : {args.hdfs_path}")
    print(f"  HDFS model : {args.hdfs_model_base}")
    print(f"  MLflow     : {args.mlflow_uri}")
    print(f"  CrossValid : {'DÉSACTIVÉ (--skip-cv)' if args.skip_cv else f'ACTIVÉ ({args.cv_folds} folds)'}")
    print(f"  XGBoost    : {'✅ disponible' if HAS_XGB_SPARK else '❌ package manquant'}")
    print(f"  LightGBM   : {'✅ disponible' if HAS_LGB_SPARK else '❌ package manquant'}")
    print(SEPARATOR)

    if args.skip_cv:
        print(f"\n  ⚠️  --skip-cv : Exigence 6 (tuning) désactivée — démo uniquement.")

    if MLFLOW_AVAILABLE:
        mlflow.set_tracking_uri(args.mlflow_uri)
        mlflow.set_experiment(EXPERIMENT_NAME)

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # =================================================================
    # ÉTAPE 1 : Chargement HDFS voie froide (Exigence 2)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print(f"  ÉTAPE 1/6 — Chargement HDFS voie froide")
    print(SEPARATOR)

    try:
        df = spark.read.parquet(args.hdfs_path)
    except Exception as exc:
        print(f"[ERREUR] Lecture HDFS impossible : {exc}", file=sys.stderr)
        print("[INFO] Vérifiez que `make week2-ingest` a été exécuté.", file=sys.stderr)
        spark.stop()
        sys.exit(1)

    total = df.count()
    if total == 0:
        print("[ERREUR] Dataset HDFS vide. Lancez d'abord : make week2-ingest", file=sys.stderr)
        spark.stop()
        sys.exit(1)

    print(f"  {total:,} vols chargés depuis HDFS.")
    df.printSchema()

    # =================================================================
    # ÉTAPE 2 : Feature Engineering — ZÉRO data leakage (Exigence 3)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 2/6 — Feature Engineering (zéro data leakage)")
    print(SEPARATOR)

    df = build_features(df)
    df.cache()

    # =================================================================
    # ÉTAPE 3 : Split temporel + taux historiques (Exigence 4)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 3/6 — Split Temporel + Taux Historiques (train only)")
    print(SEPARATOR)

    train_df, test_df = temporal_split(df)
    airline_rates, origin_rates = compute_historical_rates(train_df)
    train_df = join_historical_rates(train_df, airline_rates, origin_rates)
    test_df  = join_historical_rates(test_df,  airline_rates, origin_rates)
    train_df, class_ratio = add_class_weight(train_df)
    train_df.cache()
    test_df.cache()

    # Sauvegarde des taux historiques dans HDFS → utilisés par predict_streaming.py
    # Élimine le training-serving skew : le streaming charge ces valeurs réelles
    # au lieu d'utiliser une constante nationale (~0.195)
    print(f"\n  Sauvegarde des taux historiques dans HDFS...")
    save_historical_rates_to_hdfs(airline_rates, origin_rates, args.hdfs_model_base)

    # =================================================================
    # ÉTAPE 4 : Définition des 5 modèles (Exigences 5 & 6)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 4/6 — Définition des 5 algorithmes")
    print(SEPARATOR)

    models_config = build_models_config(class_ratio, args.skip_cv, args.cv_folds)

    print(f"\n  Modèles configurés ({len(models_config)}/5) :")
    for name, _, grid in models_config:
        cv_info = f"{len(grid)} combos × {args.cv_folds} folds" if grid else "fit direct"
        print(f"    • {name:<22} → {cv_info}")

    # =================================================================
    # ÉTAPE 5 : Entraînement & Benchmark (Exigences 5, 6, 7)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print(f"  ÉTAPE 5/6 — Entraînement & Benchmark ({len(models_config)} modèles)")
    print(SEPARATOR)

    all_metrics = []
    all_models  = {}

    for model_name, classifier, param_grid in models_config:
        try:
            trained_model, metrics = train_and_track(
                train_df   = train_df,
                test_df    = test_df,
                model_name = model_name,
                classifier = classifier,
                param_grid = param_grid,
                n_folds    = args.cv_folds,
            )
            all_metrics.append(metrics)
            all_models[model_name] = trained_model
        except Exception as exc:
            print(f"\n  [WARN] {model_name} échoué : {exc}", file=sys.stderr)
            import traceback; traceback.print_exc()
            continue

    # =================================================================
    # ÉTAPE 6 : Comparaison, Sauvegarde HDFS & Promotion MLflow
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 6/6 — Comparaison, Sauvegarde HDFS & Promotion MLflow")
    print(SEPARATOR)

    if not all_metrics:
        print("[ERREUR] Aucun modèle n'a réussi.", file=sys.stderr)
        spark.stop()
        sys.exit(1)

    print_benchmark_table(all_metrics)
    promote_best_model(all_metrics, all_models, args.hdfs_model_base)

    df.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    spark.stop()

    print(f"\n{SEPARATOR}")
    n_ok = len(all_metrics)
    print(f"  ✅ Semaine 3 terminée — {n_ok}/{len(models_config)} modèles entraînés.")
    print(f"     Modèles sauvegardés : HDFS ({args.hdfs_model_base}) + MLflow Registry")
    print(f"     Prêt Semaine 4 : Structured Streaming + inférence temps réel")
    print(SEPARATOR)


if __name__ == "__main__":
    main()
