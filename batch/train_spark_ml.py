#!/usr/bin/env python3
"""
FlightFlow Intelligence — Entraînement Spark ML, Benchmark & MLflow Registry (Semaine 3)

Pipeline complet :
  HDFS Parquet → Feature Engineering Spark → Split Temporel → 3 Modèles + CrossValidator
  → Métriques complètes → MLflow Tracking → Promotion du meilleur modèle en Production

Lancement :
  docker exec spark-master /opt/spark/bin/spark-submit \\
    --master spark://spark-master:7077 \\
    --driver-memory 1g --executor-memory 1g \\
    --conf spark.sql.shuffle.partitions=8 \\
    --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \\
    /opt/spark/project/batch/train_spark_ml.py
"""

import sys
import argparse
import math
from datetime import datetime

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import (
        col, when, lit, sin, cos, sqrt, pow as spark_pow,
        avg, count, udf,
    )
    from pyspark.sql.types import DoubleType, IntegerType, StringType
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
    from pyspark.mllib.evaluation import BinaryClassificationMetrics
except ImportError as exc:
    print(f"[ERREUR CRITIQUE] PySpark non disponible : {exc}", file=sys.stderr)
    sys.exit(1)

try:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient
    MLFLOW_AVAILABLE = True
except ImportError:
    print("[WARN] MLflow non disponible — tracking desactive.", file=sys.stderr)
    MLFLOW_AVAILABLE = False

# ---------------------------------------------------------------------------
# Constantes du projet
# ---------------------------------------------------------------------------
MLFLOW_TRACKING_URI = "http://mlflow-server:5000"
EXPERIMENT_NAME     = "FlightFlow-DelayClassification"
REGISTERED_MODEL    = "FlightFlow-DelayClassifier"
HDFS_PARQUET_PATH   = "hdfs://hdfs-namenode:9000/data/raw/flights"
TARGET_COL          = "is_delayed"
RANDOM_SEED         = 42
TWO_PI              = 2.0 * math.pi

# Features numériques (ZERO leakage — toutes connues avant le départ du vol)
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
    """Initialise la session Spark optimisée pour le ML sur HDFS."""
    builder = (
        SparkSession.builder
        .appName("FlightFlow-SparkML-Training")
        .config("spark.driver.memory",                 "1g")
        .config("spark.executor.memory",               "1g")
        .config("spark.executor.cores",                "2")
        .config("spark.sql.shuffle.partitions",        "8")
        .config("spark.ml.param.maxIter",              "200")
        .config("spark.hadoop.fs.defaultFS",           "hdfs://hdfs-namenode:9000")
        .config("spark.hadoop.dfs.replication",        "2")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Cache intermédiaire activé pour accélérer les itérations ML
        .config("spark.sql.inMemoryColumnarStorage.compressed", "true")
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Feature Engineering (ZERO Data Leakage)
# ---------------------------------------------------------------------------

def build_features(df):
    """
    Construit toutes les features à partir des colonnes brutes.
    RÈGLE D'OR : uniquement des informations disponibles AVANT le départ.

    Features créées :
      - Temporelles cycliques : hour_sin/cos, month_sin/cos, dow_sin/cos
      - Métier : is_peak_hour, is_weekend, estimated_speed_mph
    """
    # Heure continue (HHMM → heure décimale : 1430 → 14.5)
    dep_hour = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min  = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    df = (
        df
        # --- Encodage cyclique sur l'heure (préserve la continuité 23h↔00h) ---
        .withColumn("continuous_hour", continuous_hour)
        .withColumn("hour_sin", sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos", cos(continuous_hour * lit(TWO_PI / 24.0)))

        # --- Encodage cyclique sur le mois ---
        .withColumn("month_sin", sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos", cos((col("month") - 1) * lit(TWO_PI / 12.0)))

        # --- Encodage cyclique sur le jour de la semaine ---
        .withColumn("dow_sin", sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos", cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))

        # --- Heure de pointe aéroportuaire (07h-09h et 16h-19h) ---
        .withColumn("is_peak_hour",
            when(
                ((dep_hour >= 7) & (dep_hour <= 9)) |
                ((dep_hour >= 16) & (dep_hour <= 19)),
                1.0
            ).otherwise(0.0)
        )

        # --- Week-end (samedi=6, dimanche=7) ---
        .withColumn("is_weekend",
            when(col("day_of_week").isin(6, 7), 1.0).otherwise(0.0)
        )

        # --- Vitesse théorique programmée (proxy de la marge opérationnelle) ---
        .withColumn("estimated_speed_mph",
            col("distance") / (col("scheduled_time") / 60.0)
        )
    )
    return df


def compute_historical_rates(train_df):
    """
    Calcule les taux de retard historiques par compagnie et par aéroport
    UNIQUEMENT sur le jeu d'entraînement.

    Ces features sont très prédictives mais DOIVENT être calculées sur le train
    seulement pour éviter le data leakage lors du join sur le test set.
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
    global_rate = airline_rates.agg(avg("hist_airline_delay_rate")).collect()[0][0]

    df = (
        df
        .join(airline_rates, on="airline", how="left")
        .join(origin_rates,  on="origin_airport", how="left")
        # Remplacer les nulls (nouvelles compagnies/aéroports) par la moyenne globale
        .fillna({"hist_airline_delay_rate": global_rate,
                 "hist_origin_delay_rate":  global_rate})
    )
    return df


# ---------------------------------------------------------------------------
# Split temporel (JAMAIS randomSplit sur des données temporelles)
# ---------------------------------------------------------------------------

def temporal_split(df):
    """
    Split temporel : jours 1-24 → entraînement, jours 25-31 → test.

    Pourquoi pas randomSplit() ?
    → Un modèle entraîné sur des vols du 25 janvier ne devrait JAMAIS être évalué
      sur des vols du 3 janvier. Le split aléatoire crée une fuite temporelle
      qui gonfle artificiellement le ROC-AUC de +5 à +15 points.
    """
    train_df = df.filter(col("day") <= 24)
    test_df  = df.filter(col("day") > 24)

    n_train  = train_df.count()
    n_test   = test_df.count()
    r_train  = train_df.filter(col(TARGET_COL) == 1).count() / n_train * 100
    r_test   = test_df.filter(col(TARGET_COL) == 1).count() / n_test * 100

    print(f"\n[SPLIT] Train : {n_train:,} vols (jours 1-24) — taux retard : {r_train:.1f}%")
    print(f"[SPLIT] Test  : {n_test:,} vols (jours 25-31) — taux retard : {r_test:.1f}%")

    return train_df, test_df


def add_class_weight(train_df):
    """
    Ajoute une colonne class_weight pour compenser le déséquilibre des classes.
    Les vols retardés (minoritaires) reçoivent un poids plus élevé.
    """
    n_total = train_df.count()
    n_pos   = train_df.filter(col(TARGET_COL) == 1).count()
    n_neg   = n_total - n_pos
    ratio   = n_neg / max(n_pos, 1)

    print(f"\n[CLASS BALANCE] Vols à l'heure : {n_neg:,} ({n_neg/n_total*100:.1f}%)")
    print(f"[CLASS BALANCE] Vols retardés  : {n_pos:,} ({n_pos/n_total*100:.1f}%)")
    print(f"[CLASS BALANCE] Poids appliqué aux retards : {ratio:.2f}x")

    return (
        train_df.withColumn(
            "class_weight",
            when(col(TARGET_COL) == 1, ratio).otherwise(1.0)
        ),
        ratio
    )


# ---------------------------------------------------------------------------
# Construction du Pipeline ML
# ---------------------------------------------------------------------------

def build_pipeline(classifier):
    """
    Construit un Pipeline Spark ML complet :
      StringIndexer × 3 → OneHotEncoder × 3 → VectorAssembler → StandardScaler → Classifier
    """
    # Indexation des features catégorielles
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

    # Assemblage de toutes les features
    all_feature_cols = NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES]
    assembler = VectorAssembler(
        inputCols  = all_feature_cols,
        outputCol  = "raw_features",
        handleInvalid = "skip",
    )

    # Standardisation (essentiel pour LogisticRegression, neutre pour les arbres)
    scaler = StandardScaler(
        inputCol  = "raw_features",
        outputCol = "features",
        withMean  = False,   # False car vecteurs sparse (OHE)
        withStd   = True,
    )

    return Pipeline(stages=[*indexers, encoder, assembler, scaler, classifier])


# ---------------------------------------------------------------------------
# Évaluation complète du modèle
# ---------------------------------------------------------------------------

def evaluate_model(model, test_df, model_name: str) -> dict:
    """
    Calcule toutes les métriques de classification :
      ROC-AUC, PR-AUC, Accuracy, F1, Precision (classe 1), Recall (classe 1)
    """
    predictions = model.transform(test_df)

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

    # Calcul précision/rappel de la classe 1 (retards) depuis la matrice de confusion
    tp = predictions.filter((col("prediction") == 1) & (col(TARGET_COL) == 1)).count()
    fp = predictions.filter((col("prediction") == 1) & (col(TARGET_COL) == 0)).count()
    fn = predictions.filter((col("prediction") == 0) & (col(TARGET_COL) == 1)).count()

    precision_1 = tp / max(tp + fp, 1)
    recall_1    = tp / max(tp + fn, 1)

    metrics = {
        "model":       model_name,
        "roc_auc":     round(roc_auc,     4),
        "pr_auc":      round(pr_auc,      4),
        "accuracy":    round(accuracy,    4),
        "f1_score":    round(f1,          4),
        "precision_1": round(precision_1, 4),
        "recall_1":    round(recall_1,    4),
    }

    print(f"\n{'—'*55}")
    print(f"  Résultats — {model_name}")
    print(f"{'—'*55}")
    for k, v in metrics.items():
        if k != "model":
            print(f"  {k:<15s} : {v:.4f}")

    return metrics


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
    Entraîne le pipeline, track dans MLflow, retourne (model, metrics).
    Si param_grid fourni → CrossValidator, sinon → fit direct.
    """
    print(f"\n{SEPARATOR}")
    print(f"  Entraînement : {model_name}")
    print(SEPARATOR)

    pipeline = build_pipeline(classifier)
    t0       = datetime.now()

    run_ctx = mlflow.start_run(run_name=f"FlightFlow-{model_name}") if MLFLOW_AVAILABLE else _NullContext()

    with run_ctx:
        # --- Log des paramètres ---
        if MLFLOW_AVAILABLE:
            mlflow.log_params({
                "model_type":    model_name,
                "num_numeric_features": len(NUMERIC_FEATURES),
                "num_cat_features":     len(CATEGORICAL_FEATURES),
                "train_size":    train_df.count(),
                "test_size":     test_df.count(),
                "split_method":  "temporal_day_24",
                "cv_folds":      n_folds if param_grid else 0,
                "random_seed":   RANDOM_SEED,
            })

        # --- Entraînement ---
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
            print(f"  CrossValidator : {len(param_grid)} combinaisons × {n_folds} folds")
            model = cv.fit(train_df)
            best_model = model.bestModel
            print(f"  Meilleure combinaison sélectionnée automatiquement.")
        else:
            model      = pipeline.fit(train_df)
            best_model = model

        duration = (datetime.now() - t0).total_seconds()
        print(f"  Durée d'entraînement : {duration:.1f}s")

        # --- Évaluation ---
        metrics = evaluate_model(best_model, test_df, model_name)

        # --- Log des métriques dans MLflow ---
        if MLFLOW_AVAILABLE:
            mlflow.log_metrics({
                "roc_auc":     metrics["roc_auc"],
                "pr_auc":      metrics["pr_auc"],
                "accuracy":    metrics["accuracy"],
                "f1_score":    metrics["f1_score"],
                "precision_1": metrics["precision_1"],
                "recall_1":    metrics["recall_1"],
                "train_duration_s": round(duration, 1),
            })

            # --- Enregistrement du modèle dans le Registry MLflow ---
            mlflow.spark.log_model(
                spark_model           = best_model,
                artifact_path         = "spark_model",
                registered_model_name = REGISTERED_MODEL,
            )
            print(f"  [MLflow] Modèle enregistré dans '{REGISTERED_MODEL}'.")

    return best_model, metrics


class _NullContext:
    """Context manager vide si MLflow non disponible."""
    def __enter__(self): return self
    def __exit__(self, *a): pass


# ---------------------------------------------------------------------------
# Promotion du meilleur modèle en Production
# ---------------------------------------------------------------------------

def promote_best_model(all_metrics: list[dict]) -> None:
    """
    Compare tous les modèles sur le ROC-AUC et promeut le meilleur en 'Production'
    dans le MLflow Model Registry.
    """
    if not MLFLOW_AVAILABLE:
        return

    best = max(all_metrics, key=lambda m: m["roc_auc"])
    print(f"\n{SEPARATOR}")
    print(f"  🏆 Meilleur modèle : {best['model']} (ROC-AUC = {best['roc_auc']:.4f})")
    print(SEPARATOR)

    try:
        client   = MlflowClient()
        versions = client.get_latest_versions(REGISTERED_MODEL)

        # Chercher la version correspondant au meilleur modèle
        for v in versions:
            run = client.get_run(v.run_id)
            if run.data.params.get("model_type") == best["model"]:
                client.transition_model_version_stage(
                    name    = REGISTERED_MODEL,
                    version = v.version,
                    stage   = "Production",
                    archive_existing_versions = True,
                )
                print(f"  [MLflow] Version {v.version} promue en 'Production'.")
                return

        # Fallback : promouvoir la dernière version enregistrée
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
        print(f"  [WARN] Promotion MLflow échouée : {exc}")


# ---------------------------------------------------------------------------
# Affichage du tableau comparatif
# ---------------------------------------------------------------------------

def print_benchmark_table(all_metrics: list[dict]) -> None:
    """Affiche un tableau comparatif de tous les modèles."""
    print(f"\n{SEPARATOR}")
    print("  TABLEAU COMPARATIF — BENCHMARK DES MODÈLES")
    print(SEPARATOR)
    header = f"{'Modèle':<22} {'ROC-AUC':>8} {'PR-AUC':>8} {'F1':>8} {'Precision1':>11} {'Recall1':>8} {'Accuracy':>9}"
    print(header)
    print("—" * len(header))

    sorted_metrics = sorted(all_metrics, key=lambda m: m["roc_auc"], reverse=True)
    for i, m in enumerate(sorted_metrics):
        flag = "🏆" if i == 0 else "  "
        print(
            f"{flag} {m['model']:<20} "
            f"{m['roc_auc']:>8.4f} "
            f"{m['pr_auc']:>8.4f} "
            f"{m['f1_score']:>8.4f} "
            f"{m['precision_1']:>11.4f} "
            f"{m['recall_1']:>8.4f} "
            f"{m['accuracy']:>9.4f}"
        )
    print(SEPARATOR)


# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow — Entraînement Spark ML + Benchmark + MLflow (Semaine 3)"
    )
    parser.add_argument("--hdfs-path",   default=HDFS_PARQUET_PATH, help="Chemin HDFS Parquet")
    parser.add_argument("--mlflow-uri",  default=MLFLOW_TRACKING_URI, help="URI serveur MLflow")
    parser.add_argument("--master",      default="auto", help="URL Master Spark")
    parser.add_argument("--skip-cv",     action="store_true",
                        help="Désactiver CrossValidator (plus rapide, pour démo)")
    args = parser.parse_args()

    print(SEPARATOR)
    print("  FlightFlow Intelligence — Spark ML Training & Benchmark (Semaine 3)")
    print(SEPARATOR)

    # Configuration MLflow
    if MLFLOW_AVAILABLE:
        mlflow.set_tracking_uri(args.mlflow_uri)
        mlflow.set_experiment(EXPERIMENT_NAME)
        print(f"  [MLflow] Tracking URI : {args.mlflow_uri}")
        print(f"  [MLflow] Expérience   : {EXPERIMENT_NAME}")

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # -----------------------------------------------------------------
    # 1. Chargement des données depuis HDFS
    # -----------------------------------------------------------------
    print(f"\n{SEPARATOR}")
    print(f"  ÉTAPE 1/6 — Chargement HDFS : {args.hdfs_path}")
    print(SEPARATOR)
    df = spark.read.parquet(args.hdfs_path)
    total = df.count()
    if total == 0:
        print("[ERREUR] Dataset HDFS vide. Lancez d'abord make week2-ingest.", file=sys.stderr)
        sys.exit(1)
    print(f"  {total:,} vols chargés depuis HDFS.")
    df.printSchema()

    # -----------------------------------------------------------------
    # 2. Feature Engineering
    # -----------------------------------------------------------------
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 2/6 — Feature Engineering (zéro data leakage)")
    print(SEPARATOR)
    df = build_features(df)
    df.cache()

    # -----------------------------------------------------------------
    # 3. Split temporel + taux historiques
    # -----------------------------------------------------------------
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 3/6 — Split Temporel (day ≤ 24 → train | day > 24 → test)")
    print(SEPARATOR)
    train_df, test_df = temporal_split(df)

    # Calcul des taux historiques sur le train UNIQUEMENT
    airline_rates, origin_rates = compute_historical_rates(train_df)
    train_df = join_historical_rates(train_df, airline_rates, origin_rates)
    test_df  = join_historical_rates(test_df,  airline_rates, origin_rates)

    # Compensation du déséquilibre de classes
    train_df, class_ratio = add_class_weight(train_df)
    train_df.cache()
    test_df.cache()

    # -----------------------------------------------------------------
    # 4. Définition des 3 modèles
    # -----------------------------------------------------------------
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 4/6 — Définition des modèles")
    print(SEPARATOR)

    # Modèle 1 : Logistic Regression (baseline linéaire)
    lr = LogisticRegression(
        featuresCol     = "features",
        labelCol        = TARGET_COL,
        weightCol       = "class_weight",
        maxIter         = 100,
        regParam        = 0.01,
        elasticNetParam = 0.0,
        standardization = False,  # déjà standardisé par StandardScaler dans le Pipeline
    )
    lr_grid = None  # pas de CV pour le baseline — trop long et peu utile

    # Modèle 2 : Random Forest
    rf = RandomForestClassifier(
        featuresCol             = "features",
        labelCol                = TARGET_COL,
        numTrees                = 100,
        maxDepth                = 10,
        minInstancesPerNode     = 20,
        featureSubsetStrategy   = "sqrt",
        seed                    = RANDOM_SEED,
    )
    rf_grid = (None if args.skip_cv else
        ParamGridBuilder()
        .addGrid(rf.numTrees, [50, 100])
        .addGrid(rf.maxDepth, [8, 12])
        .build()
    )

    # Modèle 3 : Gradient Boosted Trees (meilleur attendu)
    gbt = GBTClassifier(
        featuresCol     = "features",
        labelCol        = TARGET_COL,
        maxIter         = 50,
        maxDepth        = 6,
        stepSize        = 0.1,
        subsamplingRate = 0.8,
        seed            = RANDOM_SEED,
    )
    gbt_grid = (None if args.skip_cv else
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

    # -----------------------------------------------------------------
    # 5. Entraînement & benchmark
    # -----------------------------------------------------------------
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 5/6 — Entraînement & Benchmark")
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
            )
            all_metrics.append(metrics)
            all_models[model_name] = trained_model
        except Exception as exc:
            print(f"  [WARN] Modèle {model_name} échoué : {exc}")
            continue

    # -----------------------------------------------------------------
    # 6. Comparaison & promotion du meilleur modèle
    # -----------------------------------------------------------------
    print(f"\n{SEPARATOR}")
    print("  ÉTAPE 6/6 — Comparaison & Promotion MLflow")
    print(SEPARATOR)

    if all_metrics:
        print_benchmark_table(all_metrics)
        promote_best_model(all_metrics)
    else:
        print("[ERREUR] Aucun modèle n'a réussi à s'entraîner.", file=sys.stderr)
        sys.exit(1)

    spark.stop()
    print(f"\n{SEPARATOR}")
    print("  [FIN] Entraînement Spark ML Semaine 3 terminé avec succès !")
    print(SEPARATOR)


if __name__ == "__main__":
    main()
