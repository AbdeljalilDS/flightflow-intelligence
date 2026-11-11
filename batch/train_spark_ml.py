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
  ✅ 3 algorithmes : LogisticRegression, RandomForest, GBTClassifier
  ✅ Tuning obligatoire via CrossValidator + ParamGridBuilder (meilleur modèle)
  ✅ Matrice de confusion complète + interprétation FP/FN métier
  ✅ Sauvegarde PipelineModel dans HDFS (prêt pour inférence streaming Semaine 4)
  ✅ Versionnage dans MLflow (tracking + Registry + promotion Production)

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        --driver-memory 1g --executor-memory 1g \\
        --conf spark.sql.shuffle.partitions=8 \\
        --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \\
        /opt/spark/project/batch/train_spark_ml.py

Avec CrossValidator (note maximale — peut prendre 20-40 min) :
    python batch/train_spark_ml.py

Sans CrossValidator (démo rapide) :
    python batch/train_spark_ml.py --skip-cv
"""

import sys
import argparse
import math
from datetime import datetime

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import (
        col, when, lit, sin, cos,
        avg, count,
    )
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

# Chemin HDFS : voie froide (ingestée en Semaine 2 par ingest_to_hdfs.py)
HDFS_PARQUET_PATH   = "hdfs://hdfs-namenode:9000/flightflow/parquet"

# Chemin HDFS de sauvegarde du meilleur PipelineModel complet
# → sera chargé directement en Semaine 4 par predict_streaming.py
HDFS_MODEL_BASE     = "hdfs://hdfs-namenode:9000/models/flightflow"

TARGET_COL          = "is_delayed"
RANDOM_SEED         = 42
TWO_PI              = 2.0 * math.pi

# Features numériques — ZÉRO leakage (toutes disponibles AVANT le départ du vol)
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

# Features catégorielles (encodées StringIndexer → OHE dans le Pipeline)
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
        .appName("FlightFlow-SparkML-Training-Semaine3")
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
    Interdit : actual_elapsed_time, air_time, wheels_on, taxi_out (post-départ).
    Autorisé  : heure prévue, distance, compagnie, aéroport, jour/mois.
    """
    dep_hour = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min  = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    df = (
        df
        # Encodage cyclique heure (préserve la continuité 23h↔00h)
        .withColumn("continuous_hour", continuous_hour)
        .withColumn("hour_sin", sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos", cos(continuous_hour * lit(TWO_PI / 24.0)))

        # Encodage cyclique mois
        .withColumn("month_sin", sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos", cos((col("month") - 1) * lit(TWO_PI / 12.0)))

        # Encodage cyclique jour de la semaine
        .withColumn("dow_sin", sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos", cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))

        # Heure de pointe aéroportuaire (matin 07h-09h et soir 16h-19h)
        .withColumn("is_peak_hour",
            when(
                ((dep_hour >= 7) & (dep_hour <= 9)) |
                ((dep_hour >= 16) & (dep_hour <= 19)),
                1.0
            ).otherwise(0.0)
        )

        # Week-end (samedi=6, dimanche=7 dans BTS)
        .withColumn("is_weekend",
            when(col("day_of_week").isin(6, 7), 1.0).otherwise(0.0)
        )

        # Vitesse théorique programmée (proxy qualité du planning)
        .withColumn("estimated_speed_mph",
            col("distance") / (col("scheduled_time") / 60.0)
        )
    )
    return df


def compute_historical_rates(train_df):
    """
    Calcule les taux de retard historiques par compagnie et par aéroport
    UNIQUEMENT sur le jeu d'entraînement → anti data leakage.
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


def join_historical_rates(df, airline_rates, origin_rates):
    """Joint les taux historiques sur un DataFrame (train ou test)."""
    global_rate = airline_rates.agg(avg("hist_airline_delay_rate")).collect()[0][0] or 0.0

    df = (
        df
        .join(airline_rates, on="airline", how="left")
        .join(origin_rates,  on="origin_airport", how="left")
        .fillna({
            "hist_airline_delay_rate": global_rate,
            "hist_origin_delay_rate":  global_rate,
        })
    )
    return df


# ---------------------------------------------------------------------------
# Split temporel (JAMAIS randomSplit sur des données temporelles)
# ---------------------------------------------------------------------------

def temporal_split(df):
    """
    Split temporel strict : jours 1-24 → entraînement, jours 25-31 → test.

    Pourquoi pas randomSplit() ?
    → Un modèle entraîné sur des vols du 25 janvier ne devrait JAMAIS être évalué
      sur des vols du 3 janvier. Le split aléatoire crée une fuite temporelle
      qui gonfle artificiellement le ROC-AUC de +5 à +15 points.
    → Cette approche respecte la causalité temporelle réelle du déploiement.
    """
    train_df = df.filter(col("day") <= 24)
    test_df  = df.filter(col("day") > 24)

    n_train  = train_df.count()
    n_test   = test_df.count()

    if n_train == 0 or n_test == 0:
        print("[WARN] Split temporel déséquilibré — relaxation à day<=20", file=sys.stderr)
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
    Ajoute une colonne class_weight pour compenser le déséquilibre des classes.
    Les vols retardés (minoritaires) reçoivent un poids proportionnel à l'imbalance.
    """
    n_total = train_df.count()
    n_pos   = train_df.filter(col(TARGET_COL) == 1).count()
    n_neg   = n_total - n_pos
    ratio   = n_neg / max(n_pos, 1)

    print(f"\n[IMBALANCE] Vols à l'heure : {n_neg:,} ({n_neg/n_total*100:.1f}%)")
    print(f"[IMBALANCE] Vols retardés  : {n_pos:,} ({n_pos/n_total*100:.1f}%)")
    print(f"[IMBALANCE] Poids appliqué aux retards : {ratio:.2f}× (class_weight)")

    return (
        train_df.withColumn(
            "class_weight",
            when(col(TARGET_COL) == 1, ratio).otherwise(1.0)
        ),
        ratio,
    )


# ---------------------------------------------------------------------------
# Construction du Pipeline ML complet
# ---------------------------------------------------------------------------

def build_pipeline(classifier):
    """
    Construit un Pipeline Spark ML complet (Section 4 fiche) :
      StringIndexer × 3 → OneHotEncoder × 3 → VectorAssembler → StandardScaler → Classifier

    Le Pipeline est ENTIER : il contient les encodeurs + assembleur + scaler + classifieur.
    → En Semaine 4, il suffit de faire model.transform(kafka_df) sans prétraitement manuel.
    """
    # Indexation des features catégorielles (tolérant aux nouvelles valeurs)
    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        for c in CATEGORICAL_FEATURES
    ]

    # Encodage One-Hot
    encoder = OneHotEncoder(
        inputCols  = [f"{c}_idx" for c in CATEGORICAL_FEATURES],
        outputCols = [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        handleInvalid = "keep",
    )

    # Assemblage de toutes les features (numériques + OHE)
    all_feature_cols = NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES]
    assembler = VectorAssembler(
        inputCols  = all_feature_cols,
        outputCol  = "raw_features",
        handleInvalid = "skip",
    )

    # Standardisation (essentiel pour LogisticRegression, neutre pour les arbres)
    # withMean=False car vecteurs sparse (après OHE)
    scaler = StandardScaler(
        inputCol  = "raw_features",
        outputCol = "features",
        withMean  = False,
        withStd   = True,
    )

    return Pipeline(stages=[*indexers, encoder, assembler, scaler, classifier])


# ---------------------------------------------------------------------------
# Évaluation complète du modèle (Section 4 & 8 fiche)
# ---------------------------------------------------------------------------

def evaluate_model(model, test_df, model_name: str) -> dict:
    """
    Calcule toutes les métriques de classification et affiche la matrice de confusion.

    Métriques (Section 8 fiche) :
      - ROC-AUC, PR-AUC (robustes aux déséquilibres de classes)
      - Accuracy, F1-Score pondéré
      - Precision et Recall pour la CLASSE RETARD (classe 1)
      - Matrice de confusion : TP, FP, TN, FN

    Interprétation métier imposée par la fiche :
      - Faux Positif (FP) : vol prédit retardé → repart à l'heure → fausse alerte opérationnelle
        (coût : mobilisation inutile du personnel, insatisfaction des passagers notifiés)
      - Faux Négatif (FN) : vol prédit à l'heure → retard réel → coût financier et désorganisation
        maximale pour l'aéroport et les passagers (atterrissages manqués, correspondances ratées)
    """
    predictions = model.transform(test_df)
    predictions.cache()

    # --- Évaluateurs Spark ML ---
    roc_evaluator = BinaryClassificationEvaluator(
        labelCol="is_delayed", rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    )
    pr_evaluator = BinaryClassificationEvaluator(
        labelCol="is_delayed", rawPredictionCol="rawPrediction",
        metricName="areaUnderPR",
    )
    acc_evaluator = MulticlassClassificationEvaluator(
        labelCol="is_delayed", predictionCol="prediction",
        metricName="accuracy",
    )
    f1_evaluator = MulticlassClassificationEvaluator(
        labelCol="is_delayed", predictionCol="prediction",
        metricName="f1",
    )

    roc_auc  = roc_evaluator.evaluate(predictions)
    pr_auc   = pr_evaluator.evaluate(predictions)
    accuracy = acc_evaluator.evaluate(predictions)
    f1       = f1_evaluator.evaluate(predictions)

    # --- Matrice de confusion manuelle (TP, FP, TN, FN) ---
    tp = predictions.filter((col("prediction") == 1) & (col(TARGET_COL) == 1)).count()
    fp = predictions.filter((col("prediction") == 1) & (col(TARGET_COL) == 0)).count()
    fn = predictions.filter((col("prediction") == 0) & (col(TARGET_COL) == 1)).count()
    tn = predictions.filter((col("prediction") == 0) & (col(TARGET_COL) == 0)).count()

    precision_1 = tp / max(tp + fp, 1)
    recall_1    = tp / max(tp + fn, 1)
    f1_1        = 2 * precision_1 * recall_1 / max(precision_1 + recall_1, 1e-9)

    # --- Affichage formaté ---
    sep = "—" * 60
    print(f"\n{sep}")
    print(f"  RÉSULTATS — {model_name}")
    print(sep)
    print(f"  ROC-AUC       : {roc_auc:.4f}   (objectif ≥ 0.70)")
    print(f"  PR-AUC        : {pr_auc:.4f}   (robuste aux déséquilibres)")
    print(f"  Accuracy      : {accuracy:.4f}")
    print(f"  F1-Score      : {f1:.4f}   (pondéré toutes classes)")
    print(f"  Precision [1] : {precision_1:.4f}   (vols retardés bien détectés)")
    print(f"  Recall    [1] : {recall_1:.4f}   (couverture des vrais retards)")
    print(f"  F1        [1] : {f1_1:.4f}")

    print(f"\n  MATRICE DE CONFUSION")
    print(f"  {'':>20} Prédit:À l'heure  Prédit:Retardé")
    print(f"  {'Réel:À l heure':>20}   TN={tn:>8,}      FP={fp:>8,}")
    print(f"  {'Réel:Retardé':>20}   FN={fn:>8,}      TP={tp:>8,}")

    print(f"\n  INTERPRÉTATION MÉTIER (Section 8 fiche projet)")
    print(f"  FP={fp:,} — Fausse alerte opérationnelle :")
    print(f"    Vol prédit retardé → départ à l'heure.")
    print(f"    Impact : notification client inutile, mobilisation personnel, perte de confiance.")
    print(f"  FN={fn:,} — Retard non détecté (coût critique) :")
    print(f"    Vol prédit à l'heure → retard réel subi.")
    print(f"    Impact : désorganisation maximale (correspondances ratées, indemnisations,")
    print(f"    atterrissages manqués, cascade de retards sur vols suivants).")

    taux_fp = fp / max(fp + tn, 1) * 100
    taux_fn = fn / max(fn + tp, 1) * 100
    print(f"\n  Taux fausse alerte (FPR) : {taux_fp:.1f}%")
    print(f"  Taux retard manqué (FNR) : {taux_fn:.1f}%")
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
        "tp": int(tp), "fp": int(fp),
        "fn": int(fn), "tn": int(tn),
    }


# ---------------------------------------------------------------------------
# Entraînement + MLflow Tracking
# ---------------------------------------------------------------------------

def train_and_track(
    spark,
    train_df,
    test_df,
    model_name: str,
    classifier,
    param_grid=None,
    n_folds: int = 3,
) -> tuple:
    """
    Entraîne le pipeline ML + track dans MLflow.
    Si param_grid fourni → CrossValidator (Exigence 6 fiche).
    Retourne (best_model, metrics).
    """
    print(f"\n{SEPARATOR}")
    print(f"  ENTRAÎNEMENT : {model_name}")
    print(SEPARATOR)

    pipeline = build_pipeline(classifier)
    t0       = datetime.now()

    run_ctx = mlflow.start_run(run_name=f"FlightFlow-{model_name}") if MLFLOW_AVAILABLE else _NullContext()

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

        # --- Entraînement avec ou sans CrossValidator ---
        if param_grid is not None:
            evaluator = BinaryClassificationEvaluator(
                labelCol       = TARGET_COL,
                rawPredictionCol = "rawPrediction",
                metricName     = "areaUnderROC",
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
            model = cv.fit(train_df)
            best_model = model.bestModel
            print(f"  → Meilleure combinaison sélectionnée automatiquement.")
        else:
            print(f"  Fit direct (sans CrossValidator)")
            model      = pipeline.fit(train_df)
            best_model = model

        duration = (datetime.now() - t0).total_seconds()
        print(f"  Durée entraînement : {duration:.1f}s")

        # --- Évaluation ---
        metrics = evaluate_model(best_model, test_df, model_name)

        # --- Log métriques MLflow ---
        if MLFLOW_AVAILABLE:
            mlflow.log_metrics({
                "roc_auc":          metrics["roc_auc"],
                "pr_auc":           metrics["pr_auc"],
                "accuracy":         metrics["accuracy"],
                "f1_score":         metrics["f1_score"],
                "precision_1":      metrics["precision_1"],
                "recall_1":         metrics["recall_1"],
                "f1_class_1":       metrics["f1_1"],
                "tp":               metrics["tp"],
                "fp":               metrics["fp"],
                "fn":               metrics["fn"],
                "tn":               metrics["tn"],
                "train_duration_s": round(duration, 1),
            })

            # Enregistrement dans MLflow Registry
            mlflow.spark.log_model(
                spark_model           = best_model,
                artifact_path         = "spark_model",
                registered_model_name = REGISTERED_MODEL,
            )
            print(f"  [MLflow] PipelineModel enregistré dans '{REGISTERED_MODEL}'.")

    return best_model, metrics


class _NullContext:
    """Context manager vide si MLflow non disponible."""
    def __enter__(self): return self
    def __exit__(self, *a): pass


# ---------------------------------------------------------------------------
# Sauvegarde du PipelineModel dans HDFS (Exigence Section 3 fiche)
# ---------------------------------------------------------------------------

def save_best_model_to_hdfs(best_model, model_name: str, hdfs_base: str, spark) -> str:
    """
    Sauvegarde le PipelineModel complet dans HDFS.

    Pourquoi cette sauvegarde est CRITIQUE (Section 3 fiche) :
    → En Semaine 4, le job Spark Structured Streaming chargera ce modèle au démarrage
      via PipelineModel.load(hdfs_path) et fera directement model.transform(kafka_df).
    → Le Pipeline COMPLET est sauvegardé : encodeurs + assembleur + scaler + classifieur.
      Aucun prétraitement manuel requis en inférence.

    Format : Parquet distribué HDFS (format Spark ML natif).
    """
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    hdfs_path = f"{hdfs_base}/{model_name}/{timestamp}"

    print(f"\n  Sauvegarde PipelineModel → HDFS : {hdfs_path}")
    try:
        best_model.write().overwrite().save(hdfs_path)
        print(f"  [HDFS] ✅ PipelineModel sauvegardé : {hdfs_path}")

        # Lien symbolique "latest" pour faciliter le chargement en Semaine 4
        latest_path = f"{hdfs_base}/{model_name}/latest"
        try:
            best_model.write().overwrite().save(latest_path)
            print(f"  [HDFS] ✅ Alias 'latest' écrit   : {latest_path}")
        except Exception:
            pass  # Non bloquant

    except Exception as exc:
        print(f"  [WARN] Sauvegarde HDFS échouée : {exc}", file=sys.stderr)
        # Fallback : sauvegarde locale
        local_path = f"/tmp/flightflow_model_{model_name}_{timestamp}"
        try:
            best_model.write().overwrite().save(local_path)
            print(f"  [FALLBACK] PipelineModel sauvegardé localement : {local_path}")
            hdfs_path = local_path
        except Exception as exc2:
            print(f"  [ERROR] Sauvegarde locale aussi échouée : {exc2}", file=sys.stderr)

    return hdfs_path


# ---------------------------------------------------------------------------
# Promotion du meilleur modèle dans MLflow Registry
# ---------------------------------------------------------------------------

def promote_best_model(all_metrics: list, all_models: dict, hdfs_base: str, spark) -> None:
    """
    Compare tous les modèles sur ROC-AUC, promeut le meilleur en 'Production'
    dans le MLflow Model Registry et le sauvegarde dans HDFS.
    """
    best = max(all_metrics, key=lambda m: m["roc_auc"])
    best_name = best["model"]

    print(f"\n{SEPARATOR}")
    print(f"  🏆 MEILLEUR MODÈLE : {best_name}")
    print(f"     ROC-AUC   = {best['roc_auc']:.4f}")
    print(f"     PR-AUC    = {best['pr_auc']:.4f}")
    print(f"     F1 [ret.] = {best['f1_1']:.4f}")
    print(f"     Precision = {best['precision_1']:.4f} | Recall = {best['recall_1']:.4f}")
    print(SEPARATOR)

    # Sauvegarde HDFS du meilleur PipelineModel complet
    if best_name in all_models:
        save_best_model_to_hdfs(all_models[best_name], best_name, hdfs_base, spark)

    # Promotion MLflow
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
                print(f"  [MLflow] Version {v.version} promue en 'Production'.")
                return

        # Fallback : promouvoir la dernière version
        if versions:
            latest = max(versions, key=lambda v: int(v.version))
            client.transition_model_version_stage(
                name    = REGISTERED_MODEL,
                version = latest.version,
                stage   = "Production",
                archive_existing_versions = True,
            )
            print(f"  [MLflow] Version {latest.version} promue en 'Production' (fallback).")
    except Exception as exc:
        print(f"  [WARN] Promotion MLflow échouée : {exc}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Tableau comparatif
# ---------------------------------------------------------------------------

def print_benchmark_table(all_metrics: list) -> None:
    """Affiche le tableau comparatif complet de tous les modèles."""
    print(f"\n{SEPARATOR}")
    print("  TABLEAU COMPARATIF — BENCHMARK DES 3 MODÈLES (Exigence 5 fiche)")
    print(SEPARATOR)
    hdr = (
        f"{'Rang':<5} {'Modèle':<22} {'ROC-AUC':>8} {'PR-AUC':>8} "
        f"{'F1[1]':>7} {'Prec[1]':>8} {'Rec[1]':>7} {'Accuracy':>9} {'FP':>8} {'FN':>8}"
    )
    print(hdr)
    print("—" * len(hdr))

    sorted_metrics = sorted(all_metrics, key=lambda m: m["roc_auc"], reverse=True)
    for i, m in enumerate(sorted_metrics):
        flag = "🏆" if i == 0 else f"  {i+1}."
        print(
            f"{flag:<5} {m['model']:<22} "
            f"{m['roc_auc']:>8.4f} {m['pr_auc']:>8.4f} "
            f"{m['f1_1']:>7.4f} {m['precision_1']:>8.4f} {m['recall_1']:>7.4f} "
            f"{m['accuracy']:>9.4f} {m['fp']:>8,} {m['fn']:>8,}"
        )
    print(SEPARATOR)
    print(f"\n  NOTE : FP = fausse alerte | FN = retard non détecté (coût critique)")
    print(f"  Critère de sélection principal : ROC-AUC (robuste aux déséquilibres de classes)")
    print(SEPARATOR)


# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow — Entraînement Spark ML + Benchmark + MLflow (Semaine 3)",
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
        help="Désactiver CrossValidator (démo rapide) — NE PAS utiliser pour la notation finale",
    )
    parser.add_argument(
        "--cv-folds", type=int, default=3,
        help="Nombre de folds pour CrossValidator (défaut: 3)",
    )
    args = parser.parse_args()

    print(SEPARATOR)
    print("  FlightFlow Intelligence — Spark ML Training & Benchmark (Semaine 3)")
    print(f"  HDFS path   : {args.hdfs_path}")
    print(f"  MLflow URI  : {args.mlflow_uri}")
    print(f"  CrossValidator : {'DÉSACTIVÉ (--skip-cv)' if args.skip_cv else f'ACTIVÉ ({args.cv_folds} folds)'}")
    print(SEPARATOR)

    if args.skip_cv:
        print("\n  ⚠️  ATTENTION : --skip-cv désactive le tuning obligatoire (Exigence 6).")
        print("     Pour la notation finale, entraînez SANS --skip-cv.")

    # Configuration MLflow
    if MLFLOW_AVAILABLE:
        mlflow.set_tracking_uri(args.mlflow_uri)
        mlflow.set_experiment(EXPERIMENT_NAME)
        print(f"\n  [MLflow] Tracking URI : {args.mlflow_uri}")
        print(f"  [MLflow] Expérience   : {EXPERIMENT_NAME}")

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # =================================================================
    # ÉTAPE 1 : Chargement des données depuis HDFS (Exigence 2)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print(f"  ÉTAPE 1/6 — Chargement HDFS voie froide : {args.hdfs_path}")
    print(SEPARATOR)

    try:
        df = spark.read.parquet(args.hdfs_path)
    except Exception as exc:
        print(f"[ERREUR] Impossible de lire HDFS : {exc}", file=sys.stderr)
        print("[INFO] Vérifiez que make week2-ingest a bien été exécuté.", file=sys.stderr)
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
    print("  Features interdites (post-départ) : actual_elapsed_time, air_time,")
    print("    wheels_on, taxi_out, arr_delay, dep_delay, carrier_delay")
    print("  Features autorisées (pré-départ)  : heure prévue, distance, compagnie,")
    print("    aéroport, jour/mois, vitesse théorique, historiques")

    df = build_features(df)
    df.cache()

    # =================================================================
    # ÉTAPE 3 : Split temporel + taux historiques (Exigence 4)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 3/6 — Split Temporel (day ≤ 24 → train | day > 24 → test)")
    print(SEPARATOR)

    train_df, test_df = temporal_split(df)

    # Taux historiques calculés sur le TRAIN SEULEMENT (anti-leakage)
    airline_rates, origin_rates = compute_historical_rates(train_df)
    train_df = join_historical_rates(train_df, airline_rates, origin_rates)
    test_df  = join_historical_rates(test_df,  airline_rates, origin_rates)

    # Compensation déséquilibre classes
    train_df, class_ratio = add_class_weight(train_df)
    train_df.cache()
    test_df.cache()

    # =================================================================
    # ÉTAPE 4 : Définition des 3 modèles + grilles de tuning (Exigences 5 & 6)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 4/6 — Définition des 3 algorithmes (Exigence 5 fiche)")
    print(SEPARATOR)

    # Modèle 1 : Logistic Regression — Baseline Linéaire
    lr = LogisticRegression(
        featuresCol     = "features",
        labelCol        = TARGET_COL,
        weightCol       = "class_weight",
        maxIter         = 100,
        regParam        = 0.01,
        elasticNetParam = 0.0,
        standardization = False,  # déjà fait par StandardScaler dans le Pipeline
    )
    # Pas de CV pour le baseline (sert de référence, pas de tuning attendu)
    lr_grid = None

    # Modèle 2 : Random Forest — Ensemble Bagging
    rf = RandomForestClassifier(
        featuresCol           = "features",
        labelCol              = TARGET_COL,
        numTrees              = 100,
        maxDepth              = 10,
        minInstancesPerNode   = 20,
        featureSubsetStrategy = "sqrt",
        seed                  = RANDOM_SEED,
    )
    rf_grid = (
        None if args.skip_cv else
        ParamGridBuilder()
        .addGrid(rf.numTrees, [50, 100])
        .addGrid(rf.maxDepth, [8, 12])
        .build()
    )

    # Modèle 3 : GBT Classifier — Ensemble Boosting (meilleur attendu → tuning prioritaire)
    gbt = GBTClassifier(
        featuresCol     = "features",
        labelCol        = TARGET_COL,
        maxIter         = 50,
        maxDepth        = 6,
        stepSize        = 0.1,
        subsamplingRate = 0.8,
        seed            = RANDOM_SEED,
    )
    gbt_grid = (
        None if args.skip_cv else
        ParamGridBuilder()
        .addGrid(gbt.maxDepth, [4, 6, 8])
        .addGrid(gbt.stepSize, [0.05, 0.1])
        .build()
    )

    print("  Algorithme 1 : LogisticRegression (baseline linéaire, régularisation ElasticNet)")
    print("  Algorithme 2 : RandomForestClassifier (ensemble bagging, 50-100 arbres)")
    print("  Algorithme 3 : GBTClassifier (ensemble boosting, tuning prioritaire)")
    if not args.skip_cv:
        rf_n  = len(rf_grid)  if rf_grid  else 0
        gbt_n = len(gbt_grid) if gbt_grid else 0
        print(f"  → RF grid  : {rf_n} combinaisons × {args.cv_folds} folds")
        print(f"  → GBT grid : {gbt_n} combinaisons × {args.cv_folds} folds")

    models_config = [
        ("LogisticRegression", lr,  lr_grid),
        ("RandomForest",       rf,  rf_grid),
        ("GBTClassifier",      gbt, gbt_grid),
    ]

    # =================================================================
    # ÉTAPE 5 : Entraînement & Benchmark (Exigences 5, 6, 7)
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 5/6 — Entraînement & Benchmark des 3 modèles")
    print(SEPARATOR)

    all_metrics = []
    all_models  = {}

    for model_name, classifier, param_grid in models_config:
        try:
            trained_model, metrics = train_and_track(
                spark      = spark,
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
            print(f"  [WARN] Modèle {model_name} échoué : {exc}", file=sys.stderr)
            continue

    # =================================================================
    # ÉTAPE 6 : Comparaison, sauvegarde HDFS & promotion MLflow
    # =================================================================
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 6/6 — Comparaison, Sauvegarde HDFS & Promotion MLflow")
    print(SEPARATOR)

    if not all_metrics:
        print("[ERREUR] Aucun modèle n'a réussi.", file=sys.stderr)
        spark.stop()
        sys.exit(1)

    print_benchmark_table(all_metrics)
    promote_best_model(all_metrics, all_models, args.hdfs_model_base, spark)

    df.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    spark.stop()

    print(f"\n{SEPARATOR}")
    print("  ✅ SEMAINE 3 — Entraînement Spark ML terminé avec succès !")
    print(f"     Modèles sauvegardés : HDFS ({args.hdfs_model_base}) + MLflow Registry")
    print(f"     Prêt pour Semaine 4 : Structured Streaming + inférence temps réel")
    print(SEPARATOR)


if __name__ == "__main__":
    main()
