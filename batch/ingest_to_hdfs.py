#!/usr/bin/env python3
"""
FlightFlow Intelligence â€” Ingestion & Archivage Voie Froide dans HDFS (Format Parquet)
Consomme les donnees depuis Kafka (CDC Debezium) ou le corpus historique CSV,
les nettoie et les archive dans HDFS sous format Apache Parquet partitionne (snappy).

Emplacement HDFS cible : hdfs://hdfs-namenode:9000/data/raw/flights/
Facteur de replication HDFS : 2 (sur hdfs-datanode-1 et hdfs-datanode-2)
"""

import os
import sys
import argparse
from datetime import datetime

# Verifier si PySpark est disponible
try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, from_json, when, to_date, concat_ws, lpad
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, DoubleType, LongType, BooleanType
    )
except ImportError:
    print("[WARN] PySpark n'est pas installe localement.")
    print("Ce script doit etre execute via Spark Submit dans le cluster ou sur une machine avec PySpark.")
    print("Exemple : docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark/project/batch/ingest_to_hdfs.py")

# Schema officiel pour deserialiser le payload Debezium ou le CSV
FLIGHT_SCHEMA = StructType([
    StructField("flight_id", StringType(), False),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("day", IntegerType(), True),
    StructField("day_of_week", IntegerType(), True),
    StructField("airline", StringType(), True),
    StructField("flight_number", IntegerType(), True),
    StructField("origin_airport", StringType(), True),
    StructField("destination_airport", StringType(), True),
    StructField("scheduled_departure", IntegerType(), True),
    StructField("distance", DoubleType(), True),
    StructField("scheduled_time", DoubleType(), True),
    StructField("arrival_delay", DoubleType(), True),
    StructField("is_delayed", IntegerType(), True)
])

def create_spark_session(master_url="spark://spark-master:7077", app_name="FlightFlow-HDFS-Ingestion"):
    """Cree ou recupere la session Spark avec support HDFS et Kafka."""
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.driver.memory", "512m") \
        .config("spark.executor.memory", "512m") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.sql.session.timeZone", "UTC")
    
    # Si master_url specifie et non local
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
    
    # Configuration Hadoop fs.defaultFS si disponible
    builder = builder.config("spark.hadoop.fs.defaultFS", "hdfs://hdfs-namenode:9000")
    builder = builder.config("spark.hadoop.dfs.replication", "2")
    
    return builder.getOrCreate()

def ingest_from_csv(spark, csv_path, hdfs_target_path):
    """Lit le CSV historique brut et l'ecrit dans HDFS au format Parquet partitionne."""
    if not csv_path.startswith("file://") and not csv_path.startswith("hdfs://"):
        csv_path = "file://" + os.path.abspath(csv_path).replace("\\", "/")
    print(f"\n[INFO] Lecture du fichier source : {csv_path}")
    
    df = spark.read \
        .option("header", "true") \
        .schema(FLIGHT_SCHEMA) \
        .csv(csv_path)
    
    # Nettoyage & typage
    df_clean = df.filter(col("flight_id").isNotNull() & col("airline").isNotNull())
    
    print(f"\n[INFO] Archivage vers HDFS : {hdfs_target_path}")
    print("[INFO] Format : Apache Parquet (Snappy), partitionne par 'airline'")
    
    # Ecriture distribuee dans HDFS
    df_clean.write \
        .mode("overwrite") \
        .format("parquet") \
        .option("compression", "snappy") \
        .partitionBy("airline") \
        .save(hdfs_target_path)
    
    total_rows = df_clean.count()
    print(f"[SUCCES] Archivage HDFS termine avec succes : {total_rows} enregistrements dans {hdfs_target_path}")
    return total_rows

def ingest_from_kafka(spark, kafka_bootstrap, topic, hdfs_target_path):
    """Consomme les evenements CDC Debezium depuis Kafka et les archive en Parquet."""
    print(f"\n[INFO] Connexion au broker Kafka : {kafka_bootstrap}")
    print(f"[INFO] Topic souscrit : {topic}")
    
    # Lecture batch depuis Kafka (des offsets les plus anciens aux plus recents)
    kafka_df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .load()
    
    from pyspark.sql.functions import get_json_object
    
    raw_json = kafka_df.selectExpr("CAST(value AS STRING) as json_str")
    after_json = raw_json.select(
        get_json_object(col("json_str"), "$").alias("after_str")
    ).filter(col("after_str").isNotNull())
    
    parsed_df = after_json.select(
        from_json(col("after_str"), FLIGHT_SCHEMA).alias("data")
    ).select("data.*")
    
    count = parsed_df.count()
    print(f"[OK] Evenements Kafka recuperes et deserialises : {count}")
    
    if count > 0:
        print(f"[INFO] Ecriture dans HDFS Parquet : {hdfs_target_path}")
        parsed_df.write \
            .mode("append") \
            .format("parquet") \
            .option("compression", "snappy") \
            .partitionBy("airline") \
            .save(hdfs_target_path)
        print(f"[SUCCES] {count} evenements Kafka archives dans HDFS.")
    else:
        print("[WARN] Aucun evenement CDC Debezium trouve dans le topic Kafka.")
        
    return count

def main():
    parser = argparse.ArgumentParser(description="FlightFlow Intelligence â€” Ingestion vers HDFS Parquet")
    parser.add_argument("--source", choices=["csv", "kafka"], default="csv", help="Source d'ingestion (csv historique ou stream kafka)")
    parser.add_argument("--csv-path", default="/opt/spark/project/data/raw/flights_historical.csv", help="Chemin du CSV historique")
    parser.add_argument("--local-fallback-csv", default="data/raw/flights_historical.csv", help="Chemin local si hors docker")
    parser.add_argument("--hdfs-path", default="hdfs://hdfs-namenode:9000/data/raw/flights", help="Chemin HDFS cible")
    parser.add_argument("--kafka-servers", default="kafka:29092", help="Adresse broker Kafka")
    parser.add_argument("--topic", default="flight_cdc.public.flight_departures", help="Nom du topic Kafka")
    parser.add_argument("--master", default="auto", help="URL du Master Spark")
    args = parser.parse_args()

    print("=" * 75)
    print("FlightFlow Intelligence â€” Ingestion & Archivage HDFS (Semaine 2)")
    print("=" * 75)
    
    # Verification chemin CSV
    csv_file = args.csv_path
    if not os.path.exists(csv_file):
        if os.path.exists(args.local_fallback_csv):
            csv_file = args.local_fallback_csv
        else:
            print(f"[ERREUR] Fichier introuvable : {csv_file}")
            sys.exit(1)

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.source == "csv":
            ingest_from_csv(spark, csv_file if csv_file.startswith("file://") else "file://" + csv_file, args.hdfs_path)
        else:
            ingest_from_kafka(spark, args.kafka_servers, args.topic, args.hdfs_path)
    finally:
        spark.stop()
        print("=" * 75)
        print("[FIN] Job d'ingestion HDFS termine avec succes.")
        print("=" * 75)

if __name__ == "__main__":
    main()
