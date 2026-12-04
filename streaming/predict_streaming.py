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
import time

# Journal lisible en direct meme quand la sortie est redirigee vers un fichier
try:
    sys.stdout.reconfigure(line_buffering=True)
except AttributeError:  # pragma: no cover
    pass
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

# MLflow n'est plus requis a l'inference : le PipelineModel est lu dans HDFS
# (meme modele que la version « Production » du registre MLflow).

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

CHECKPOINT_DIR      = "hdfs://hdfs-namenode:9000/checkpoints/flightflow_streaming_v2"
TRIGGER_INTERVAL    = "15 seconds"
TWO_PI              = 2.0 * math.pi
SEPARATOR           = "=" * 70

# Chemin HDFS des taux historiques sauvegardés par train_spark_ml.py
HDFS_MODEL_BASE     = "hdfs://hdfs-namenode:9000/models/flightflow"
HISTORICAL_RATES_FALLBACK = 0.195   # moyenne nationale BTS — utilisée si HDFS indisponible

# Seuils de repli (utilises seulement si HDFS ne fournit pas les seuils appris).
# En fonctionnement normal, les seuils sont lus dans <hdfs-model-base>/thresholds/latest :
#   - MEDIUM = seuil de decision (maximise le F1 « retard » sur la validation)
#   - HIGH   = 90e centile des probabilites de validation (10 % des vols les plus risques)
# Ainsi predicted_is_delayed = 1  <=>  risk_level in (MEDIUM, HIGH) : aucune incoherence.
THRESHOLD_HIGH   = 0.65
THRESHOLD_MEDIUM = 0.40
DEFAULT_RATE     = 0.20   # identique a train_spark_ml_v2.DEFAULT_RATE (compagnie/aeroport inconnu)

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
        .config("spark.hadoop.dfs.replication", "2")   # checkpoints HDFS en replication 2
        # Streaming
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Feature Engineering (IDENTIQUE au training — pas de dérive de features)
# ---------------------------------------------------------------------------

def load_best_model_info(spark, hdfs_model_base: str) -> dict:
    """Lit le modele retenu et ses seuils (ecrits par batch/train_spark_ml_v2.py)."""
    info = {"model_name": "LogisticRegression", "threshold": THRESHOLD_MEDIUM,
            "high_threshold": THRESHOLD_HIGH, "model_path": None, "timestamp": "unknown"}
    try:
        row = spark.read.parquet(f"{hdfs_model_base}/thresholds/latest").first()
        if row:
            d = row.asDict()
            info["model_name"] = str(d["model_name"])
            info["threshold"] = float(d["optimal_threshold"])
            if d.get("high_risk_threshold") is not None:
                info["high_threshold"] = float(d["high_risk_threshold"])
            info["model_path"] = d.get("model_path")
            info["timestamp"] = str(d.get("timestamp", "unknown"))
            print(f"  [HDFS] Modele : {info['model_name']} ({info['timestamp']}) | "
                  f"seuil decision = {info['threshold']:.3f} | seuil HIGH = {info['high_threshold']:.3f}")
    except Exception as e:
        print(f"  [WARN] Seuils introuvables dans HDFS ({e}) : seuils de repli utilises")
    if info["high_threshold"] <= info["threshold"]:
        info["high_threshold"] = min(0.99, info["threshold"] + 0.10)
    return info


def risk_level_col(p, threshold: float, high_threshold: float):
    """LOW < seuil de decision <= MEDIUM < seuil HIGH <= HIGH."""
    return (when(p >= lit(high_threshold), "HIGH")
            .when(p >= lit(threshold), "MEDIUM")
            .otherwise("LOW"))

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


def build_model_features(df):
    """Variables derivees de l'horaire : MEME code que
    batch/train_spark_ml_v2.py::build_base_features (heure entiere, sans les minutes).
    Toute divergence creerait un training-serving skew (verifie par
    tests/test_train_serving_parity.py)."""
    h = (col("scheduled_departure") / 100).cast(IntegerType())
    return (
        df
        .withColumn("hour", h)
        .withColumn("hour_sin", sin(2 * math.pi * h / 24))
        .withColumn("hour_cos", cos(2 * math.pi * h / 24))
        .withColumn("distance_x_evening", when(h >= 18, col("distance")).otherwise(lit(0.0)))
    )


def build_streaming_features(df, airline_rates=None, origin_rates=None):
    """
    Prepare un micro-batch exactement comme le jeu d'entrainement :
      1. variables horaires (build_model_features) ;
      2. taux historiques par compagnie / aeroport d'origine, CALCULES SUR LE TRAIN
         puis relus depuis HDFS (broadcast join) ;
      3. valeur de repli DEFAULT_RATE (0,20) pour une compagnie / un aeroport inconnu,
         identique au fillna de l'entrainement.
    Les autres preparations (StringIndexer, OneHotEncoder, VectorAssembler,
    StandardScaler) font partie du PipelineModel charge.
    """
    df = build_model_features(df)
    if airline_rates is not None:
        df = df.join(F.broadcast(airline_rates), on="airline", how="left")
    else:
        df = df.withColumn("airline_delay_rate", lit(None).cast(DoubleType()))
    if origin_rates is not None:
        df = df.join(F.broadcast(origin_rates), on="origin_airport", how="left")
    else:
        df = df.withColumn("origin_delay_rate", lit(None).cast(DoubleType()))
    return df.fillna({"airline_delay_rate": DEFAULT_RATE, "origin_delay_rate": DEFAULT_RATE})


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
        # Le micro-lot est mis en cache : sans cela, chaque action (count, anti-join,
        # ecriture) recalculerait toute la chaine Kafka -> features -> modele.
        batch_df = batch_df.persist()
        try:
            _write(batch_df, batch_id)
        finally:
            batch_df.unpersist()

    def _write(batch_df, batch_id: int) -> None:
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

        # Delai observe = instant d'ecriture - commit source (ms)
        write_ms = time.time() * 1000.0
        new_df = (new_df
                  .withColumn("latency_ms", when(col("source_ts_ms") > 0,
                              lit(write_ms) - col("source_ts_ms").cast(DoubleType())))
                  .drop("source_ts_ms"))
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
    print("  FlightFlow Intelligence — Streaming Inference (Semaines 3-4)")
    print(SEPARATOR)
    print(f"  Topic Kafka    : {args.topic}")
    print(f"  Modele         : meilleur modele designe par {args.hdfs_model_base}/thresholds/latest")
    print(f"  Trigger        : {args.trigger}")
    print(f"  Checkpoint     : {args.checkpoint_dir}")
    print(SEPARATOR)

    print(f"\n[1/5] Session Spark, modele et seuils (HDFS)...")
    # --- 1. Session Spark (creee AVANT le chargement du modele) ---
    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    # --- 2. Chargement du nom du meilleur modele et de son seuil optimal ---
    info = load_best_model_info(spark, args.hdfs_model_base)
    threshold, high_threshold = info["threshold"], info["high_threshold"]

    # --- 3. Chargement du PipelineModel (preparations + classifieur) depuis HDFS ---
    # Le registre MLflow versionne le meme modele ; le job lit la copie HDFS
    # (chemin ecrit par l'entrainement) pour ne pas dependre du serveur MLflow.
    from pyspark.ml import PipelineModel
    model_path = info["model_path"] or f"{args.hdfs_model_base}/{info['model_name']}/latest"
    print(f"  [INFO] Chargement du PipelineModel : {model_path}")
    loaded_model = PipelineModel.load(model_path)
    model_version = f"{info['model_name']}@{info['timestamp']}"
    print(f"  [OK] Modele charge ({len(loaded_model.stages)} etapes) : {model_version}")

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
    # Le delai observe bout-en-bout (fiche, section 8) est calcule dans foreachBatch,
    # juste avant l'ecriture JDBC : instant d'ecriture - commit PostgreSQL source
    # (horodatage Debezium). Il inclut CDC + Kafka + attente du trigger + inference.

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
            when(vector_to_array(col("probability"))[1] >= lit(threshold), 1).otherwise(0).cast(IntegerType()).alias("predicted_is_delayed"),
            # Niveau de risque métier
            risk_level_col(vector_to_array(col("probability"))[1], threshold, high_threshold).alias("risk_level"),
            # Métadonnées du modèle
            lit(REGISTERED_MODEL).alias("model_name"),
            lit(model_version).alias("model_version"),
            # Verite terrain (connue apres l'atterrissage) : suivi de qualite, jamais une entree
            col("is_delayed").cast(IntegerType()).alias("actual_is_delayed"),
            # Horodatage événement source et délai observé
            event_ts_col.alias("event_timestamp"),
            col("__source_ts_ms").alias("source_ts_ms"),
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
