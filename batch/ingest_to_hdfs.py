#!/usr/bin/env python3
"""
FlightFlow Intelligence — Ingestion & Archivage Voie Froide dans HDFS (Format Parquet)
Consomme les donnees depuis Kafka (CDC Debezium) ou le corpus historique CSV,
les nettoie et les archive dans HDFS sous format Apache Parquet partitionne (snappy).

Emplacement HDFS cible : hdfs://hdfs-namenode:9000/data/raw/flights/
Facteur de replication HDFS : 2 (sur hdfs-datanode-1 et hdfs-datanode-2)

FIX : ingest_from_kafka adapte au format aplati produit par la SMT ExtractNewRecordState
      de Debezium (les messages n'ont plus de champ "after" enveloppe — ils sont deja plats).
      L'exception PySpark est desormais fatale et remonte correctement.
"""

import os
import sys
import argparse

# Import critique — echec explicite, jamais silencieux
try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, from_json, get_json_object
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, DoubleType,
    )
except ImportError as exc:
    print(
        f"[ERREUR CRITIQUE] PySpark non disponible : {exc}\n"
        "Ce script doit etre execute via spark-submit depuis le conteneur spark-master :\n"
        "  docker exec spark-master /opt/spark/bin/spark-submit "
        "/opt/spark/project/batch/ingest_to_hdfs.py",
        file=sys.stderr,
    )
    sys.exit(1)


# ---------------------------------------------------------------------------
# Schema Spark — correspond aux colonnes de public.flight_departures
# ---------------------------------------------------------------------------
FLIGHT_SCHEMA = StructType([
    StructField("flight_id",           StringType(),  False),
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
])

# Champs injectes par la SMT ExtractNewRecordState (Debezium) — a exclure du schema metier
DEBEZIUM_META_FIELDS = {"__op", "__source_ts_ms", "__deleted", "__table"}


# ---------------------------------------------------------------------------
# Session Spark
# ---------------------------------------------------------------------------

def create_spark_session(
    master_url: str = "spark://spark-master:7077",
    app_name:   str = "FlightFlow-HDFS-Ingestion",
) -> SparkSession:
    """Cree ou recupere la session Spark avec support HDFS."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.driver.memory",                 "512m")
        .config("spark.executor.memory",               "512m")
        .config("spark.sql.shuffle.partitions",        "4")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone",          "UTC")
        .config("spark.hadoop.fs.defaultFS",           "hdfs://hdfs-namenode:9000")
        .config("spark.hadoop.dfs.replication",        "2")
    )
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Ingestion CSV historique
# ---------------------------------------------------------------------------

def ingest_from_csv(spark: SparkSession, csv_path: str, hdfs_target_path: str) -> int:
    """Lit le CSV historique brut et l'ecrit dans HDFS au format Parquet partitionne."""
    # Normalisation du chemin pour Spark
    if not csv_path.startswith(("file://", "hdfs://")):
        csv_path = "file://" + os.path.abspath(csv_path).replace("\\", "/")

    print(f"\n[INFO] Lecture du fichier source : {csv_path}")

    df = (
        spark.read
        .option("header", "true")
        .schema(FLIGHT_SCHEMA)
        .csv(csv_path)
    )

    # Nettoyage & typage strict
    df_clean = df.filter(col("flight_id").isNotNull() & col("airline").isNotNull())
    total_rows = df_clean.count()

    if total_rows == 0:
        print("[ERREUR] CSV vide ou aucune ligne valide apres filtrage.", file=sys.stderr)
        sys.exit(1)

    print(f"[INFO] {total_rows:,} lignes valides apres filtrage.")
    print(f"[INFO] Archivage vers HDFS : {hdfs_target_path}")
    print("[INFO] Format : Apache Parquet (Snappy), partitionne par 'airline'")

    df_clean.write \
        .mode("overwrite") \
        .format("parquet") \
        .option("compression", "snappy") \
        .partitionBy("airline") \
        .save(hdfs_target_path)

    print(f"[SUCCES] {total_rows:,} enregistrements archives dans {hdfs_target_path}")
    return total_rows


# ---------------------------------------------------------------------------
# Ingestion Kafka (format aplati par SMT ExtractNewRecordState)
# ---------------------------------------------------------------------------

def ingest_from_kafka(
    spark: SparkSession,
    kafka_bootstrap: str,
    topic: str,
    hdfs_target_path: str,
) -> int:
    """
    Consomme les evenements CDC Debezium depuis Kafka et les archive en Parquet.

    IMPORTANT — format des messages :
    Le connecteur Debezium est configure avec la SMT 'ExtractNewRecordState' (unwrap).
    Les messages Kafka sont donc DEJA APLATIS : chaque message est un JSON plat
    contenant directement les colonnes metier + des champs meta prefixes par '__'.
    Il N'Y A PAS de champ 'after' enveloppant les donnees.

    Exemple de message apres unwrap :
      {
        "flight_id":   "FL_20220101_AA1234_ATL_ORD",
        "airline":     "AA",
        "year":        2022,
        ...
        "__op":        "c",
        "__source_ts_ms": 1641024000000
      }
    """
    print(f"\n[INFO] Connexion au broker Kafka : {kafka_bootstrap}")
    print(f"[INFO] Topic souscrit : {topic}")
    print("[INFO] Format attendu : JSON plat (apres SMT ExtractNewRecordState / unwrap)")

    # Lecture batch depuis Kafka (tous les messages depuis le debut)
    kafka_df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe",               topic)
        .option("startingOffsets",         "earliest")
        .load()
    )

    total_kafka = kafka_df.count()
    print(f"[INFO] Messages Kafka bruts disponibles dans le topic : {total_kafka}")

    if total_kafka == 0:
        print("[WARN] Aucun message dans le topic. Verifiez que le simulateur a tourne.")
        return 0

    # --- Deserialization du JSON aplat (format SMT unwrap) ---
    # Les messages sont deja plats : on parse directement le JSON contre FLIGHT_SCHEMA
    # en ignorant les champs meta Debezium (__op, __source_ts_ms, etc.)
    raw_str_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_str")

    parsed_df = (
        raw_str_df
        .select(from_json(col("json_str"), FLIGHT_SCHEMA).alias("data"))
        .select("data.*")
        # Supprimer les lignes ou flight_id est null (messages tombstones ou malformes)
        .filter(col("flight_id").isNotNull() & col("airline").isNotNull())
    )

    count = parsed_df.count()
    print(f"[OK] Evenements deserialises et valides : {count} / {total_kafka}")

    if count == 0:
        print(
            "[WARN] Aucun evenement valide apres parsing. "
            "Verifiez que le connecteur Debezium utilise bien ExtractNewRecordState.",
            file=sys.stderr,
        )
        return 0

    print(f"[INFO] Ecriture dans HDFS Parquet : {hdfs_target_path}")
    parsed_df.write \
        .mode("append") \
        .format("parquet") \
        .option("compression", "snappy") \
        .partitionBy("airline") \
        .save(hdfs_target_path)

    print(f"[SUCCES] {count} evenements Kafka archives dans HDFS.")
    return count


# ---------------------------------------------------------------------------
# Point d'entree principal
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow Intelligence — Ingestion vers HDFS Parquet (Semaine 2)"
    )
    parser.add_argument(
        "--source", choices=["csv", "kafka"], default="csv",
        help="Source d'ingestion : 'csv' (historique) ou 'kafka' (CDC Debezium). Defaut: csv"
    )
    parser.add_argument(
        "--csv-path",
        default="/opt/spark/project/data/raw/flights_historical.csv",
        help="Chemin absolu du CSV historique (dans le conteneur spark-master)"
    )
    parser.add_argument(
        "--local-fallback-csv",
        default="data/raw/flights_historical.csv",
        help="Chemin local si execute hors Docker"
    )
    parser.add_argument(
        "--hdfs-path",
        default="hdfs://hdfs-namenode:9000/data/raw/flights",
        help="Chemin HDFS cible (defaut: hdfs://hdfs-namenode:9000/data/raw/flights)"
    )
    parser.add_argument(
        "--kafka-servers",
        default="kafka:29092",
        help="Adresse broker Kafka interne (defaut: kafka:29092)"
    )
    parser.add_argument(
        "--topic",
        default="flight_cdc.public.flight_departures",
        help="Nom du topic Kafka CDC"
    )
    parser.add_argument(
        "--master",
        default="auto",
        help="URL du Master Spark (ex: spark://spark-master:7077). 'auto' = pas de .master()"
    )
    args = parser.parse_args()

    print("=" * 75)
    print("FlightFlow Intelligence — Ingestion & Archivage HDFS (Semaine 2)")
    print("=" * 75)

    # Resolution du chemin CSV (avec fallback local)
    csv_file = args.csv_path
    if args.source == "csv" and not os.path.exists(csv_file):
        if os.path.exists(args.local_fallback_csv):
            csv_file = args.local_fallback_csv
            print(f"[INFO] Fallback CSV local utilise : {csv_file}")
        else:
            print(
                f"[ERREUR] Fichier CSV introuvable : {csv_file}\n"
                f"         Fallback egalement absent : {args.local_fallback_csv}\n"
                f"         Lancez d'abord : python ingestion/download_flights_data.py",
                file=sys.stderr,
            )
            sys.exit(1)

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    success = False
    try:
        if args.source == "csv":
            count = ingest_from_csv(spark, csv_file, args.hdfs_path)
        else:
            count = ingest_from_kafka(spark, args.kafka_servers, args.topic, args.hdfs_path)
        success = count > 0
    except SystemExit:
        raise
    except Exception as exc:
        print(f"\n[ERREUR CRITIQUE] Job d'ingestion echoue : {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()
        print("=" * 75)
        status = "SUCCES" if success else "ECHEC"
        print(f"[FIN — {status}] Job d'ingestion HDFS termine.")
        print("=" * 75)

    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
