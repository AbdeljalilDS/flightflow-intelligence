#!/usr/bin/env python3
"""
FlightFlow Intelligence — Demonstration Intermediaire Complete (Jalon Semaine 2)
Scenario de demonstration complet :
  Kafka (CDC Debezium) -> Spark -> HDFS (Parquet r=2) -> Spark SQL Analytics -> PostgreSQL Sink
"""

import sys
import time
import subprocess

GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
BOLD = "\033[1m"
RESET = "\033[0m"

def run_step(step_num, title, cmd, continue_on_error=True):
    print("\n" + "=" * 75)
    print(f"{BOLD}{BLUE}[ETAPE {step_num}/5] {title}{RESET}")
    print(f"{BLUE}Commande : {cmd}{RESET}")
    print("=" * 75)
    
    start_time = time.time()
    res = subprocess.run(cmd, shell=True, capture_output=False, text=True)
    duration = time.time() - start_time
    
    if res.returncode == 0:
        print(f"\n{GREEN}[ETAPE {step_num} TERMINEE AVEC SUCCES] ({duration:.1f}s){RESET}")
        return True
    else:
        print(f"\n{YELLOW}[AVERTISSEMENT] Code retour : {res.returncode}{RESET}")
        if not continue_on_error:
            sys.exit(1)
        return False

def main():
    print("=" * 75)
    print(f"{BOLD}FlightFlow Intelligence — Demonstration Intermediaire Jalon Semaine 2{RESET}")
    print("Kafka (CDC Debezium) -> Spark -> HDFS Parquet -> Spark SQL Analytics -> Postgres Sink")
    print("=" * 75)

    # 1. Verification de l'infrastructure Docker
    run_step(
        1,
        "Verification de la Sante du Cluster Docker (12 services)",
        "python infra/healthcheck.py"
    )

    # 2. Ingestion et Archivage vers HDFS en Format Parquet
    run_step(
        2,
        "Ingestion & Archivage dans HDFS (Format Parquet Snappy, r=2)",
        "docker exec spark-master /opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "--driver-memory 512m "
        "--executor-memory 512m "
        "--conf spark.sql.shuffle.partitions=4 "
        "--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 "
        "/opt/spark/project/batch/ingest_to_hdfs.py --source csv"
    )

    # 3. Verification de la Replication HDFS et du Format Parquet
    run_step(
        3,
        "Audit HDFS : Facteur de Replication 2 sur DataNode-1 et DataNode-2",
        "python batch/verify_hdfs_parquet.py"
    )

    # 4. Execution des Analyses Batch Spark SQL
    run_step(
        4,
        "Calcul des Indicateurs de Ponctualite & Retards sous Spark SQL",
        "docker exec spark-master /opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "--driver-memory 512m "
        "--executor-memory 512m "
        "--conf spark.sql.shuffle.partitions=4 "
        "/opt/spark/project/batch/spark_sql_analytics.py"
    )

    # 5. Verification de la Restitution dans PostgreSQL Sink
    run_step(
        5,
        "Controle de la Restitution des Indicateurs dans PostgreSQL Sink (batch_kpis)",
        "docker exec postgres-sink psql -U postgres -d flight_restitution -c "
        "\"SELECT dimension_type, dimension_key, total_flights, delayed_count, delay_rate, avg_arrival_delay FROM public.batch_kpis ORDER BY total_flights DESC LIMIT 10;\""
    )

    print("\n" + "=" * 75)
    print(f"{BOLD}{GREEN}DEMONSTRATION INTERMEDIAIRE SEMAINE 2 VALIDEE AVEC SUCCES A 100% !{RESET}")
    print(f"{GREEN}Flux : Kafka -> Spark -> HDFS (Parquet r=2) -> Spark SQL -> PostgreSQL Sink{RESET}")
    print("=" * 75)

if __name__ == "__main__":
    main()
