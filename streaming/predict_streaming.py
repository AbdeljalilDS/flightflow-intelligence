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

CHECKPOINT_DIR      = "/tmp/checkpoints/flightflow_streaming_predict"
TRIGGER_INTERVAL    = "15 seconds"
TWO_PI              = 2.0 * math.pi
SEPARATOR           = "=" * 70

# Seuils de risque métier (calibrés sur les données BTS 2022)
THRESHOLD_HIGH   = 0.65   # au-dessus → retard presque certain → alerte gate
THRESHOLD_MEDIUM = 0.40   # au-dessus → surveiller → informer passagers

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
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Feature Engineering (IDENTIQUE au training — pas de dérive de features)
# ---------------------------------------------------------------------------

def build_streaming_features(df):
    """
    Applique exactement les mêmes transformations que train_spark_ml.py.

    RÈGLE D'OR du ML en production :
      Le code de feature engineering en inférence DOIT être identique
      au code utilisé lors de l'entraînement. Toute divergence crée
      un "training-serving skew" qui dégrade silencieusement le modèle.

    Note : les historical_delay_rate ne sont PAS recalculés ici en streaming
    car ils nécessitent l'historique complet. On utilise des valeurs par défaut
    (taux national moyen ~0.20). Pour la production, ces taux seraient pré-calculés
    quotidiennement et chargés en broadcast join depuis une table de référence.
    """
    # Heure décimale (ex: HHMM 1430 → 14.5)
    dep_hour       = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min        = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    df = (
        df
        .withColumn("continuous_hour", continuous_hour)

        # --- Encodage cyclique ---
        .withColumn("hour_sin",   sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos",   cos(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("month_sin",  sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos",  cos((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("dow_sin",    sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos",    cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))

        # --- Features métier ---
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

        # --- Taux historiques (valeurs nationales moyennes comme fallback) ---
        # En production réelle : broadcast join sur une table pré-calculée quotidiennement
        .withColumn("hist_airline_delay_rate", lit(0.195))
        .withColumn("hist_origin_delay_rate",  lit(0.195))
    )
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

        print(f"  [STREAM] Batch #{batch_id} : {n} prédiction(s) → {SINK_TABLE}")

        (
            batch_df.write
            .mode("append")
            .format("jdbc")
            .option("url",      jdbc_url)
            .option("dbtable",  SINK_TABLE)
            .option("user",     jdbc_props["user"])
            .option("password", jdbc_props["password"])
            .option("driver",   jdbc_props["driver"])
            .save()
        )
        print(f"  [STREAM] Batch #{batch_id} : ✅ persisté dans {SINK_TABLE}")

    return write_batch_to_postgres


# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow — Inférence Streaming Temps Réel (Semaine 3)"
    )
    parser.add_argument("--kafka-servers",  default=KAFKA_BOOTSTRAP)
    parser.add_argument("--topic",          default=KAFKA_TOPIC)
    parser.add_argument("--mlflow-uri",     default=MLFLOW_TRACKING_URI)
    parser.add_argument("--model-stage",    default=MODEL_STAGE)
    parser.add_argument("--sink-url",       default=SINK_JDBC_URL)
    parser.add_argument("--sink-user",      default=SINK_USER)
    parser.add_argument("--sink-password",  default=SINK_PASSWORD)
    parser.add_argument("--checkpoint-dir", default=CHECKPOINT_DIR)
    parser.add_argument("--trigger",        default=TRIGGER_INTERVAL)
    parser.add_argument("--master",         default="auto")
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
    model_uri = f"models:/{REGISTERED_MODEL}/{args.model_stage}"

    try:
        loaded_model = mlflow.spark.load_model(model_uri)
        print(f"  [OK] Modèle chargé : {model_uri}")
    except Exception as exc:
        print(
            f"\n[ERREUR CRITIQUE] Modèle introuvable dans MLflow Registry : {exc}\n"
            f"  URI tentée : {model_uri}\n"
            f"  => Lancez d'abord 'make week3-train' pour entraîner et enregistrer le modèle.",
            file=sys.stderr,
        )
        sys.exit(1)

    # --- 2. Session Spark ---
    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # --- 3. Lecture du flux Kafka ---
    print(f"\n[2/4] Connexion au broker Kafka : {args.kafka_servers}")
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

    # --- 4. Parsing des messages JSON plats (format SMT ExtractNewRecordState) ---
    print(f"\n[3/4] Pipeline de transformation et inférence...")
    parsed_df = (
        stream_df
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), FLIGHT_SCHEMA).alias("d"))
        .select("d.*")
        # Filtrer les messages tombstone et les vols sans données essentielles
        .filter(
            col("flight_id").isNotNull() &
            col("airline").isNotNull() &
            col("scheduled_departure").isNotNull() &
            (col("__op") != "d")     # ignorer les suppressions CDC
        )
    )

    # Feature engineering (identique au training)
    featured_df = build_streaming_features(parsed_df)

    # --- 5. Inférence avec le modèle chargé ---
    predictions_df = loaded_model.transform(featured_df)

    # --- 6. Construction du résultat final ---
    result_df = (
        predictions_df
        .select(
            col("flight_id"),
            col("airline"),
            col("origin_airport"),
            col("destination_airport"),
            col("scheduled_departure"),
            # Probabilité d'être retardé (classe 1)
            col("probability").getItem(1).alias("delay_probability"),
            # Prédiction binaire (0/1)
            col("prediction").cast(IntegerType()).alias("predicted_is_delayed"),
            # Niveau de risque métier
            when(col("probability").getItem(1) >= THRESHOLD_HIGH,   "HIGH")
            .when(col("probability").getItem(1) >= THRESHOLD_MEDIUM, "MEDIUM")
            .otherwise("LOW").alias("risk_level"),
            # Métadonnées du modèle
            lit(REGISTERED_MODEL).alias("model_name"),
            lit(MODEL_STAGE).alias("model_version"),
            # Timestamp de la prédiction
            current_timestamp().alias("predicted_at"),
        )
    )

    # --- 7. Écriture dans PostgreSQL via foreachBatch ---
    print(f"\n[4/4] Démarrage du streaming vers PostgreSQL Sink...")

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
