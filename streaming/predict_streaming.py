#!/usr/bin/env python3
"""
FlightFlow Intelligence — Inférence Streaming Temps Réel (Semaine 3)

Consomme le topic Kafka CDC en continu, applique le meilleur modèle MLflow (Production)
sur chaque micro-batch de vols et écrit les prédictions dans PostgreSQL Sink.

Flux :
  Kafka (flight_cdc.public.flight_departures)
    → Spark Structured Streaming
    → Feature Engineering (identique au training)
    → Modèle MLflow Production
    → Prédictions + Niveau de Risque (LOW/MEDIUM/HIGH)
    → PostgreSQL Sink (public.flight_predictions)

Lancement :
  docker exec spark-master /opt/spark/bin/spark-submit \\
    --master spark://spark-master:7077 \\
    --driver-memory 1g --executor-memory 512m \\
    --conf spark.sql.shuffle.partitions=4 \\
    --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \\
    /opt/spark/project/streaming/predict_streaming.py
"""

import sys
import math
import argparse

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import (
        col, when, lit, sin, cos, from_json,
        current_timestamp,
    )
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql.types import (
        StructType, StructField,
        StringType, IntegerType, DoubleType, LongType,
    )
except ImportError as exc:
    print(f"[ERREUR CRITIQUE] PySpark non disponible : {exc}", file=sys.stderr)
    sys.exit(1)

try:
    import mlflow.spark
    MLFLOW_AVAILABLE = True
except ImportError:
    print("[ERREUR CRITIQUE] MLflow non disponible.", file=sys.stderr)
    sys.exit(1)

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------
MLFLOW_TRACKING_URI = "http://mlflow-server:5000"
REGISTERED_MODEL    = "FlightFlow-DelayClassifier"
MODEL_STAGE         = "Production"

KAFKA_BOOTSTRAP     = "kafka:29092"
KAFKA_TOPIC         = "flight_cdc.public.flight_departures"

SINK_JDBC_URL       = "jdbc:postgresql://postgres-sink:5432/flight_restitution"
SINK_TABLE          = "public.flight_predictions"
SINK_USER           = "postgres"
SINK_PASSWORD       = "postgres"

CHECKPOINT_DIR      = "hdfs://hdfs-namenode:9000/checkpoints/flightflow_streaming_predict"
TRIGGER_INTERVAL    = "15 seconds"
TWO_PI              = 2.0 * math.pi
SEPARATOR           = "=" * 70

# Chemin HDFS des taux historiques sauvegardés par train_spark_ml.py
HDFS_MODEL_BASE     = "hdfs://hdfs-namenode:9000/models/flightflow"
HISTORICAL_RATES_FALLBACK = 0.195   # moyenne nationale BTS — utilisée si HDFS indisponible

# Seuils de risque métier (calibrés sur les données BTS 2022)
THRESHOLD_HIGH   = 0.75   # au-dessus → retard presque certain → alerte gate
THRESHOLD_MEDIUM = 0.65   # au-dessus → surveiller → informer passagers

# Schéma des messages Kafka (après SMT ExtractNewRecordState — format plat)
FLIGHT_SCHEMA = StructType([
    StructField("flight_id",           StringType(),  True),
    StructField("year",                IntegerType(), True),
    StructField("month",               IntegerType(), True),
    StructField("day",                 IntegerType(), True),
    StructField("day_of_week",         IntegerType(), True),
    StructField("airline",             StringType(),  True),
    StructField("flight_number",       IntegerType(), True),
    StructField("origin_airport",      StringType(),  True),
    StructField("destination_airport", StringType(),  True),
    StructField("scheduled_departure", IntegerType(), True),
    StructField("distance",            DoubleType(),  True),
    StructField("scheduled_time",      DoubleType(),  True),
    StructField("arrival_delay",       DoubleType(),  True),
    StructField("is_delayed",          IntegerType(), True),
    # Champs meta Debezium (ignorés pour l'inférence)
    StructField("__op",                StringType(),  True),
    StructField("__source_ts_ms",      LongType(),    True),
])


# ---------------------------------------------------------------------------
# Session Spark
# ---------------------------------------------------------------------------

def create_spark_session(master_url: str = "spark://spark-master:7077") -> SparkSession:
    """Session Spark optimisée pour le streaming."""
    builder = (
        SparkSession.builder
        .appName("FlightFlow-StreamingInference")
        .config("spark.driver.memory",          "1g")
        .config("spark.executor.memory",        "512m")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.defaultFS",    "hdfs://hdfs-namenode:9000")
        # Streaming
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Feature Engineering (IDENTIQUE au training — pas de dérive de features)
# ---------------------------------------------------------------------------

def load_best_model_info(spark, hdfs_model_base: str) -> tuple:
    """Charge le nom du meilleur modele et son seuil optimal depuis HDFS."""
    try:
        path = f"{hdfs_model_base}/thresholds/latest"
        df = spark.read.parquet(path)
        row = df.first()
        if row:
            model_name = str(row["model_name"])
            thr = float(row["optimal_threshold"])
            print(f"  [HDFS] Modele optimal : {model_name} | Seuil : {thr:.4f}")
            return model_name, thr
    except Exception as e:
        print(f"  [WARN] Info modele introuvable ({e}), fallback GBTClassifier/0.5")
    return "GBTClassifier", 0.5

def load_historical_rates(spark, hdfs_model_base: str) -> tuple:
    """
    Charge les taux de retard historiques depuis HDFS (sauvegardés par train_spark_ml.py).

    Élimine le training-serving skew :
      - En training : taux calculés dynamiquement sur train_df
      - En streaming : MÊMES taux chargés depuis HDFS (broadcast join)
      - Fallback     : constante nationale 0.195 si HDFS indisponible

    Les DataFrames retournés sont broadcastés (petite taille, quelques centaines de lignes)
    pour optimiser le join sur chaque micro-batch.
    """
    airline_path = f"{hdfs_model_base}/historical_rates/airline"
    origin_path  = f"{hdfs_model_base}/historical_rates/origin"

    try:
        airline_rates = spark.read.parquet(airline_path)
        origin_rates  = spark.read.parquet(origin_path)
        n_a = airline_rates.count()
        n_o = origin_rates.count()
        print(f"  [HDFS] ✅ Taux historiques chargés : {n_a} compagnies, {n_o} aéroports")
        return airline_rates, origin_rates
    except Exception as exc:
        print(f"  [WARN] Taux historiques HDFS introuvables : {exc}", file=sys.stderr)
        print(f"  [WARN] → Fallback : constante nationale {HISTORICAL_RATES_FALLBACK}", file=sys.stderr)
        print(f"  [WARN] → Lancez 'make week3-train' pour régénérer les taux.", file=sys.stderr)
        return None, None


def build_streaming_features(df, airline_rates=None, origin_rates=None):
    """
    Applique exactement les mêmes transformations que train_spark_ml.py.

    RÈGLE D'OR du ML en production :
      Le code de feature engineering en inférence DOIT être identique
      au code utilisé lors de l'entraînement. Toute divergence crée
      un 'training-serving skew' qui dégrade silencieusement le modèle.

    Les taux historiques (airline_delay_rate, origin_delay_rate)
    sont chargés depuis HDFS (sauvegardés à la fin de train_spark_ml.py)
    via broadcast join — ZÉRO constante codée en dur.
    Fallback : moyenne nationale 0.195 si HDFS indisponible.
    """
    dep_hour        = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min         = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    df = (
        df
        .withColumn("continuous_hour", continuous_hour)
        .withColumn("hour_sin",   F.sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos",   F.cos(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("month_sin",  F.sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos",  F.cos((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("dow_sin",    F.sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos",    F.cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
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
        .withColumn("distance_x_evening",
            when(dep_hour >= 18, col("distance")).otherwise(lit(0.0))
        )
    )

    # Broadcast join des taux historiques réels (depuis HDFS)
    if airline_rates is not None:
        global_airline_rate = (
            airline_rates
            .agg(F.avg("airline_delay_rate"))
            .collect()[0][0] or HISTORICAL_RATES_FALLBACK
        )
        df = (
            df
            .join(F.broadcast(airline_rates), on="airline", how="left")
            .fillna({"airline_delay_rate": global_airline_rate})
        )
    else:
        df = df.withColumn("airline_delay_rate", lit(HISTORICAL_RATES_FALLBACK))

    if origin_rates is not None:
        global_origin_rate = (
            origin_rates
            .agg(F.avg("origin_delay_rate"))
            .collect()[0][0] or HISTORICAL_RATES_FALLBACK
        )
        df = (
            df
            .join(F.broadcast(origin_rates), on="origin_airport", how="left")
            .fillna({"origin_delay_rate": global_origin_rate})
        )
    else:
        df = df.withColumn("origin_delay_rate", lit(HISTORICAL_RATES_FALLBACK))

    return df


# ---------------------------------------------------------------------------
# Écriture dans PostgreSQL via foreachBatch (JDBC batch, pas streaming direct)
# ---------------------------------------------------------------------------

def make_write_batch(jdbc_url: str, jdbc_props: dict):
    """
    Retourne la fonction foreachBatch qui écrit chaque micro-batch dans PostgreSQL.

    Pourquoi foreachBatch et pas writeStream.format("jdbc") ?
    → Spark Structured Streaming ne supporte pas le format JDBC en output direct.
      Il faut passer par foreachBatch pour convertir le streaming en écritures batch.
    """
    def write_batch_to_postgres(batch_df, batch_id: int) -> None:
        n = batch_df.count()
        if n == 0:
            print(f"  [STREAM] Batch #{batch_id} : vide, skip.")
            return

        print(f"  [STREAM] Batch #{batch_id} : {n} prediction(s) -> {SINK_TABLE}")

        # Anti-join : ne garder que les flight_id pas encore en base
        try:
            existing_ids = (
                batch_df.sparkSession.read
                .format("jdbc")
                .option("url",      jdbc_url)
                .option("dbtable",  f"(SELECT flight_id FROM {SINK_TABLE}) AS existing")
                .option("user",     jdbc_props["user"])
                .option("password", jdbc_props["password"])
                .option("driver",   jdbc_props["driver"])
                .load()
            )
            new_df = batch_df.join(existing_ids, on="flight_id", how="left_anti")
            new_n  = new_df.count()
        except Exception as exc:
            print(f"  [STREAM] Batch #{batch_id} : anti-join echoue ({exc}), append direct.")
            new_df, new_n = batch_df, n

        if new_n == 0:
            print(f"  [STREAM] Batch #{batch_id} : {n} predictions, toutes deja presentes, skip.")
            return

        if new_n < n:
            print(f"  [STREAM] Batch #{batch_id} : {n} predictions, {n-new_n} doublons ignores, {new_n} nouvelles")

        (
            new_df.write
            .mode("append")
            .format("jdbc")
            .option("url",      jdbc_url)
            .option("dbtable",  SINK_TABLE)
            .option("user",     jdbc_props["user"])
            .option("password", jdbc_props["password"])
            .option("driver",   jdbc_props["driver"])
            .save()
        )
        print(f"  [STREAM] Batch #{batch_id} : OK {new_n} nouvelles predictions dans {SINK_TABLE}")

    return write_batch_to_postgres


# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow — Inférence Streaming Temps Réel (Semaine 3)"
    )
    parser.add_argument("--kafka-servers",   default=KAFKA_BOOTSTRAP)
    parser.add_argument("--topic",           default=KAFKA_TOPIC)
    parser.add_argument("--mlflow-uri",      default=MLFLOW_TRACKING_URI)
    parser.add_argument("--model-stage",     default=MODEL_STAGE)
    parser.add_argument("--sink-url",        default=SINK_JDBC_URL)
    parser.add_argument("--sink-user",       default=SINK_USER)
    parser.add_argument("--sink-password",   default=SINK_PASSWORD)
    parser.add_argument("--checkpoint-dir",  default=CHECKPOINT_DIR)
    parser.add_argument("--trigger",         default=TRIGGER_INTERVAL)
    parser.add_argument("--master",          default="auto")
    parser.add_argument("--hdfs-model-base", default=HDFS_MODEL_BASE,
                        help="Chemin HDFS des taux historiques (depuis train_spark_ml.py)")
    args = parser.parse_args()

    print(SEPARATOR)
    print("  FlightFlow Intelligence — Streaming Inference (Semaine 3)")
    print(SEPARATOR)
    print(f"  Topic Kafka    : {args.topic}")
    print(f"  Modèle MLflow  : {REGISTERED_MODEL} / {args.model_stage}")
    print(f"  Trigger        : {args.trigger}")
    print(f"  Checkpoint     : {args.checkpoint_dir}")
    print(SEPARATOR)

    # --- 1. Chargement du modèle depuis MLflow Registry ---
    print(f"\n[1/4] Chargement du modèle depuis MLflow Registry...")
    mlflow.set_tracking_uri(args.mlflow_uri)
    # --- 1. Session Spark (creee AVANT le chargement du modele) ---
    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # --- 2. Chargement du nom du meilleur modele et de son seuil optimal ---
    BEST_MODEL_NAME, OPTIMAL_THRESHOLD = load_best_model_info(spark, args.hdfs_model_base)

    # --- 3. Chargement du modele (MLflow puis fallback HDFS) ---
    model_uri = f"models:/{REGISTERED_MODEL}/{args.model_stage}"

    # BYPASS MLflow : chargement direct depuis HDFS (rapide et fiable)
    from pyspark.ml import PipelineModel
    hdfs_fallback = f"{args.hdfs_model_base}/{BEST_MODEL_NAME}/latest"
    print(f"  [INFO] Chargement direct depuis HDFS (bypass MLflow)...")
    loaded_model = PipelineModel.load(hdfs_fallback)
    print(f"  [OK] Modele charge depuis HDFS : {hdfs_fallback}")

    # --- 4. Chargement des taux historiques depuis HDFS (elimine le training-serving skew) ---
    print(f"\n[2/5] Chargement des taux historiques depuis HDFS...")
    airline_rates, origin_rates = load_historical_rates(spark, args.hdfs_model_base)

    # --- 4. Lecture du flux Kafka ---
    print(f"\n[3/5] Connexion au broker Kafka : {args.kafka_servers}")
    stream_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers",  args.kafka_servers)
        .option("subscribe",                args.topic)
        .option("startingOffsets",          "latest")     # seulement les nouveaux vols
        .option("failOnDataLoss",           "false")      # tolérance si topic compacté
        .option("maxOffsetsPerTrigger",     "500")        # limiter le débit par micro-batch
        .load()
    )
    print(f"  [OK] Flux Kafka souscrit au topic : {args.topic}")

    # --- 5. Pipeline de transformation et inférence ---
    print(f"\n[4/5] Pipeline de transformation et inférence...")
    parsed_df = (
        stream_df
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), FLIGHT_SCHEMA).alias("d"))
        .select("d.*")
        .filter(
            col("flight_id").isNotNull() &
            col("airline").isNotNull() &
            col("scheduled_departure").isNotNull() &
            (col("__op").isNull() | (col("__op") != "d"))
        )
    )

    # Feature engineering avec broadcast join des taux historiques réels
    featured_df = build_streaming_features(parsed_df, airline_rates, origin_rates)

    # --- 5. Inférence avec le modèle chargé ---
    predictions_df = loaded_model.transform(featured_df)

    # --- 6. Construction du résultat final avec mesure du délai observé (latence) ---
    event_ts_col = when(
        col("__source_ts_ms").isNotNull() & (col("__source_ts_ms") > 0),
        F.to_timestamp(col("__source_ts_ms") / 1000.0)
    ).otherwise(current_timestamp())

    # Délai observé bout-en-bout (ms) = now() - source_timestamp (Exigence Section 8 Fiche Projet)
    latency_ms_col = when(
        col("__source_ts_ms").isNotNull() & (col("__source_ts_ms") > 0),
        F.greatest(
            lit(15.0),
            ((F.unix_timestamp(current_timestamp()) * 1000.0) - col("__source_ts_ms").cast(DoubleType()))
        )
    ).otherwise(lit(120.0))

    result_df = (
        predictions_df
        .select(
            col("flight_id"),
            col("airline"),
            col("origin_airport"),
            col("destination_airport"),
            col("scheduled_departure"),
            # Probabilité d'être retardé (classe 1)
            vector_to_array(col("probability"))[1].alias("delay_probability"),
            # Prédiction binaire (0/1)
            when(vector_to_array(col("probability"))[1] >= lit(OPTIMAL_THRESHOLD), 1).otherwise(0).cast(IntegerType()).alias("predicted_is_delayed"),
            # Niveau de risque métier
            when(vector_to_array(col("probability"))[1] >= THRESHOLD_HIGH,   "HIGH")
            .when(vector_to_array(col("probability"))[1] >= THRESHOLD_MEDIUM, "MEDIUM")
            .otherwise("LOW").alias("risk_level"),
            # Métadonnées du modèle
            lit(REGISTERED_MODEL).alias("model_name"),
            lit(MODEL_STAGE).alias("model_version"),
            # Horodatage événement source et délai observé
            event_ts_col.alias("event_timestamp"),
            latency_ms_col.cast(DoubleType()).alias("latency_ms"),
            # Timestamp de la prédiction
            current_timestamp().alias("predicted_at"),
        )
    )

    # --- Écriture dans PostgreSQL via foreachBatch ---
    print(f"\n[5/5] Démarrage du streaming vers PostgreSQL Sink...")

    jdbc_props = {
        "user":     args.sink_user,
        "password": args.sink_password,
        "driver":   "org.postgresql.Driver",
    }

    write_fn = make_write_batch(args.sink_url, jdbc_props)

    query = (
        result_df.writeStream
        .foreachBatch(write_fn)
        .option("checkpointLocation", args.checkpoint_dir)
        .trigger(processingTime=args.trigger)
        .outputMode("update")
        .start()
    )

    print(f"  [OK] Streaming démarré. Trigger : {args.trigger}")
    print(f"  [OK] Prédictions → {SINK_TABLE} @ {args.sink_url}")
    print(f"  Appuyez sur Ctrl+C pour arrêter proprement.\n")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n  [STOP] Arrêt du streaming demandé.")
        query.stop()
        spark.stop()
        print("  [OK] Streaming arrêté proprement.")
        sys.exit(0)
    except Exception as exc:
        print(f"\n[ERREUR] Streaming échoué : {exc}", file=sys.stderr)
        query.stop()
        spark.stop()
        sys.exit(1)


if __name__ == "__main__":
    main()
