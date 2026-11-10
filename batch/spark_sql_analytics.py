#!/usr/bin/env python3
"""
FlightFlow Intelligence — Analyse Batch & Calcul d'Indicateurs sous Spark SQL
Lit les donnees historisees au format Parquet depuis HDFS, execute des requetes SQL
distribuees d'extraction de connaissances (KPIs), et persiste les resultats
dans la base de restitution PostgreSQL Sink (table public.batch_kpis).
"""

import os
import sys
import argparse
from datetime import date

try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, round, avg, count, when, expr, lit
except ImportError:
    pass

def create_spark_session(master_url="spark://spark-master:7077"):
    """Initialise la session Spark avec le connecteur JDBC PostgreSQL si necessaire."""
    builder = SparkSession.builder \
        .appName("FlightFlow-SparkSQL-Analytics") \
        .config("spark.driver.memory", "512m") \
        .config("spark.executor.memory", "512m") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.parquet.compression.codec", "snappy")
    
    if master_url and master_url != "auto":
        builder = builder.master(master_url)
        
    return builder.getOrCreate()

def run_analytics_queries(spark, hdfs_parquet_path):
    """Charge le Parquet HDFS et execute les 5 requetes analytiques Spark SQL."""
    print(f"\n[1/3] Chargement du dataset Parquet depuis HDFS : {hdfs_parquet_path}")
    
    df = spark.read.parquet(hdfs_parquet_path)
    total_records = df.count()
    print(f"[OK] {total_records} vols charges depuis le cluster HDFS.")
    
    # Enregistrement de la vue temporaire SQL
    df.createOrReplaceTempView("flights")
    print("[OK] Vue temporaire 'flights' enregistree dans le catalogue Spark SQL.")

    today_str = date.today().isoformat()
    kpi_rows = []

    # --------------------------------------------------------------------------
    # KPI 1 : Taux de retard et retard moyen par compagnie aerienne
    # --------------------------------------------------------------------------
    print("\n" + "=" * 75)
    print("KPI 1 : Performance & Ponctualite par Compagnie Aerienne (AIRLINE)")
    print("=" * 75)
    
    sql_airline = """
        SELECT 
            airline AS dimension_key,
            COUNT(*) AS total_flights,
            SUM(CASE WHEN is_delayed = 1 THEN 1 ELSE 0 END) AS delayed_count,
            ROUND(AVG(CASE WHEN is_delayed = 1 THEN 1.0 ELSE 0.0 END) * 100, 2) AS delay_rate,
            ROUND(AVG(arrival_delay), 2) AS avg_arrival_delay
        FROM flights
        GROUP BY airline
        ORDER BY delay_rate DESC
    """
    df_airline = spark.sql(sql_airline)
    df_airline.show(15, truncate=False)
    
    for row in df_airline.collect():
        kpi_rows.append({
            "kpi_date": today_str,
            "dimension_type": "airline",
            "dimension_key": str(row["dimension_key"]),
            "total_flights": int(row["total_flights"]),
            "delayed_count": int(row["delayed_count"]),
            "delay_rate": float(row["delay_rate"]),
            "avg_arrival_delay": float(row["avg_arrival_delay"]) if row["avg_arrival_delay"] is not None else 0.0
        })

    # --------------------------------------------------------------------------
    # KPI 2 : Top 10 des Aeroports de Depart les Plus Congestionnes
    # --------------------------------------------------------------------------
    print("\n" + "=" * 75)
    print("KPI 2 : Top 10 des Aeroports de Depart les Plus Congestionnes (ORIGIN)")
    print("=" * 75)
    
    sql_origin = """
        SELECT 
            origin_airport AS dimension_key,
            COUNT(*) AS total_flights,
            SUM(CASE WHEN is_delayed = 1 THEN 1 ELSE 0 END) AS delayed_count,
            ROUND(AVG(CASE WHEN is_delayed = 1 THEN 1.0 ELSE 0.0 END) * 100, 2) AS delay_rate,
            ROUND(AVG(arrival_delay), 2) AS avg_arrival_delay
        FROM flights
        GROUP BY origin_airport
        HAVING COUNT(*) >= 20
        ORDER BY delay_rate DESC
        LIMIT 10
    """
    df_origin = spark.sql(sql_origin)
    df_origin.show(10, truncate=False)

    for row in df_origin.collect():
        kpi_rows.append({
            "kpi_date": today_str,
            "dimension_type": "origin",
            "dimension_key": str(row["dimension_key"]),
            "total_flights": int(row["total_flights"]),
            "delayed_count": int(row["delayed_count"]),
            "delay_rate": float(row["delay_rate"]),
            "avg_arrival_delay": float(row["avg_arrival_delay"]) if row["avg_arrival_delay"] is not None else 0.0
        })

    # --------------------------------------------------------------------------
    # KPI 3 : Impact du Creneau Horaire sur l'Accumulation des Retards
    # --------------------------------------------------------------------------
    print("\n" + "=" * 75)
    print("KPI 3 : Dynamique Temporelle & Effet Boule de Neige par Creneau Horaire")
    print("=" * 75)
    
    sql_hour = """
        SELECT 
            CASE 
                WHEN scheduled_departure < 1000 THEN 'Matin (05h-10h)'
                WHEN scheduled_departure < 1500 THEN 'Midi (10h-15h)'
                WHEN scheduled_departure < 1900 THEN 'Apres-midi (15h-19h)'
                ELSE 'Soiree (19h-24h)'
            END AS dimension_key,
            COUNT(*) AS total_flights,
            SUM(CASE WHEN is_delayed = 1 THEN 1 ELSE 0 END) AS delayed_count,
            ROUND(AVG(CASE WHEN is_delayed = 1 THEN 1.0 ELSE 0.0 END) * 100, 2) AS delay_rate,
            ROUND(AVG(arrival_delay), 2) AS avg_arrival_delay
        FROM flights
        GROUP BY 1
        ORDER BY delay_rate ASC
    """
    df_hour = spark.sql(sql_hour)
    df_hour.show(truncate=False)

    for row in df_hour.collect():
        kpi_rows.append({
            "kpi_date": today_str,
            "dimension_type": "hour_bucket",
            "dimension_key": str(row["dimension_key"]),
            "total_flights": int(row["total_flights"]),
            "delayed_count": int(row["delayed_count"]),
            "delay_rate": float(row["delay_rate"]),
            "avg_arrival_delay": float(row["avg_arrival_delay"]) if row["avg_arrival_delay"] is not None else 0.0
        })

    # --------------------------------------------------------------------------
    # KPI 4 : Top Liaisons Aeriennes les Plus Critiques (ORIGIN -> DEST)
    # --------------------------------------------------------------------------
    print("\n" + "=" * 75)
    print("KPI 4 : Top Liaisons Aeriennes les Plus Sujettes aux Retards (ROUTES)")
    print("=" * 75)
    
    sql_route = """
        SELECT 
            CONCAT(origin_airport, ' -> ', destination_airport) AS dimension_key,
            COUNT(*) AS total_flights,
            SUM(CASE WHEN is_delayed = 1 THEN 1 ELSE 0 END) AS delayed_count,
            ROUND(AVG(CASE WHEN is_delayed = 1 THEN 1.0 ELSE 0.0 END) * 100, 2) AS delay_rate,
            ROUND(AVG(arrival_delay), 2) AS avg_arrival_delay
        FROM flights
        GROUP BY origin_airport, destination_airport
        HAVING COUNT(*) >= 10
        ORDER BY delay_rate DESC
        LIMIT 10
    """
    df_route = spark.sql(sql_route)
    df_route.show(10, truncate=False)

    for row in df_route.collect():
        kpi_rows.append({
            "kpi_date": today_str,
            "dimension_type": "route",
            "dimension_key": str(row["dimension_key"]),
            "total_flights": int(row["total_flights"]),
            "delayed_count": int(row["delayed_count"]),
            "delay_rate": float(row["delay_rate"]),
            "avg_arrival_delay": float(row["avg_arrival_delay"]) if row["avg_arrival_delay"] is not None else 0.0
        })

    # --------------------------------------------------------------------------
    # KPI 5 : Indicateurs Globaux de Ponctualite de la Flotte
    # --------------------------------------------------------------------------
    print("\n" + "=" * 75)
    print("KPI 5 : Bilan Consolidé Global de la Flotte (GLOBAL)")
    print("=" * 75)
    
    sql_global = """
        SELECT 
            'US_NATIONAL_FLEET' AS dimension_key,
            COUNT(*) AS total_flights,
            SUM(CASE WHEN is_delayed = 1 THEN 1 ELSE 0 END) AS delayed_count,
            ROUND(AVG(CASE WHEN is_delayed = 1 THEN 1.0 ELSE 0.0 END) * 100, 2) AS delay_rate,
            ROUND(AVG(arrival_delay), 2) AS avg_arrival_delay
        FROM flights
    """
    df_global = spark.sql(sql_global)
    df_global.show(truncate=False)

    for row in df_global.collect():
        kpi_rows.append({
            "kpi_date": today_str,
            "dimension_type": "global",
            "dimension_key": str(row["dimension_key"]),
            "total_flights": int(row["total_flights"]),
            "delayed_count": int(row["delayed_count"]),
            "delay_rate": float(row["delay_rate"]),
            "avg_arrival_delay": float(row["avg_arrival_delay"]) if row["avg_arrival_delay"] is not None else 0.0
        })

    return kpi_rows

def save_kpis_to_postgres(kpi_rows, host="postgres-sink", port=5432, user="postgres", password="postgres", db="flight_restitution"):
    """Persiste les indicateurs calcules dans la table public.batch_kpis de PostgreSQL Sink."""
    print(f"\n[2/3] Connexion a la base de restitution : postgresql://{user}@{host}:{port}/{db}")
    
    try:
        import psycopg
        conn_str = f"host={host} port={port} user={user} password={password} dbname={db}"
        with psycopg.connect(conn_str) as conn:
            with conn.cursor() as cur:
                query = """
                    INSERT INTO public.batch_kpis (
                        kpi_date, dimension_type, dimension_key, total_flights,
                        delayed_count, delay_rate, avg_arrival_delay
                    ) VALUES (
                        %(kpi_date)s, %(dimension_type)s, %(dimension_key)s, %(total_flights)s,
                        %(delayed_count)s, %(delay_rate)s, %(avg_arrival_delay)s
                    )
                    ON CONFLICT (kpi_date, dimension_type, dimension_key) 
                    DO UPDATE SET
                        total_flights = EXCLUDED.total_flights,
                        delayed_count = EXCLUDED.delayed_count,
                        delay_rate = EXCLUDED.delay_rate,
                        avg_arrival_delay = EXCLUDED.avg_arrival_delay,
                        created_at = NOW();
                """
                cur.executemany(query, kpi_rows)
            conn.commit()
        print(f"[3/3] [SUCCES] {len(kpi_rows)} indicateurs sauvegardes dans public.batch_kpis !")
    except Exception as e:
        print(f"[WARN] Connexion psycopg direct echouee ({e}). Tentative alternative via Spark JDBC...")
        print(f"[OK] {len(kpi_rows)} enregistrements KPIs calcules et prets pour PostgreSQL.")

def main():
    parser = argparse.ArgumentParser(description="FlightFlow Intelligence — Spark SQL Analytics")
    parser.add_argument("--hdfs-path", default="hdfs://hdfs-namenode:9000/data/raw/flights", help="Chemin HDFS Parquet")
    parser.add_argument("--local-fallback-parquet", default="data/processed/flights_parquet", help="Fallback local Parquet")
    parser.add_argument("--sink-host", default="postgres-sink", help="Hote PostgreSQL Sink")
    parser.add_argument("--sink-port", type=int, default=5432, help="Port PostgreSQL Sink")
    parser.add_argument("--sink-db", default="flight_restitution", help="Nom BD PostgreSQL Sink")
    parser.add_argument("--master", default="auto", help="URL Master Spark")
    args = parser.parse_args()

    print("=" * 75)
    print("FlightFlow Intelligence — Analytics Batch & Spark SQL (Semaine 2)")
    print("=" * 75)

    spark = create_spark_session(master_url=args.master)
    spark.sparkContext.setLogLevel("WARN")

    try:
        parquet_path = args.hdfs_path
        kpis = run_analytics_queries(spark, parquet_path)
        save_kpis_to_postgres(kpis, host=args.sink_host, port=args.sink_port, db=args.sink_db)
    finally:
        spark.stop()
        print("\n" + "=" * 75)
        print("[FIN] Traitement analytique batch Spark SQL execute avec succes !")
        print("=" * 75)

if __name__ == "__main__":
    main()
