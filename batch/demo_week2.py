#!/usr/bin/env python3
"""
FlightFlow Intelligence — Demonstration Intermediaire Complete (Jalon Semaine 2)
Scenario de demonstration complet :
  Kafka (CDC Debezium) -> Spark -> HDFS (Parquet r=2) -> Spark SQL Analytics -> PostgreSQL Sink

FIX : Les etapes critiques (ingestion HDFS, analytics Spark) sont maintenant bloquantes.
      Si une etape critique echoue, la demo s'arrete et affiche un bilan d'echec reel.
      Le message final "VALIDEE A 100%" n'est affiche que si TOUTES les etapes ont reussi.
"""

import sys
import time
import subprocess
from dataclasses import dataclass, field

GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BLUE   = "\033[94m"
BOLD   = "\033[1m"
RESET  = "\033[0m"


@dataclass
class StepResult:
    num:      int
    title:    str
    success:  bool
    duration: float
    note:     str = ""


def run_step(
    step_num:          int,
    title:             str,
    cmd:               str,
    critical:          bool = True,
    results:           list[StepResult] | None = None,
) -> bool:
    """
    Execute une etape de la demo.

    Args:
        step_num : Numero de l'etape (affichage).
        title    : Titre descriptif de l'etape.
        cmd      : Commande shell a executer.
        critical : Si True et que l'etape echoue, la demo s'arrete immediatement.
        results  : Liste dans laquelle enregistrer le StepResult.

    Returns:
        True si l'etape a reussi (returncode == 0), False sinon.
    """
    print("\n" + "=" * 75)
    print(f"{BOLD}{BLUE}[ETAPE {step_num}/5] {title}{RESET}")
    print(f"{BLUE}Commande : {cmd}{RESET}")
    print("=" * 75)

    t0  = time.time()
    res = subprocess.run(cmd, shell=True, capture_output=False, text=True)
    duration = time.time() - t0
    success  = (res.returncode == 0)

    if success:
        print(f"\n{GREEN}[ETAPE {step_num} — SUCCES] ({duration:.1f}s){RESET}")
    else:
        marker = f"{RED}[ETAPE {step_num} — ECHEC]{RESET}" if critical else f"{YELLOW}[ETAPE {step_num} — AVERTISSEMENT]{RESET}"
        print(f"\n{marker} Code retour : {res.returncode} ({duration:.1f}s)")
        if critical:
            print(f"{RED}  => Etape critique echouee. Arret de la demonstration.{RESET}")

    if results is not None:
        results.append(StepResult(
            num      = step_num,
            title    = title,
            success  = success,
            duration = duration,
        ))

    # Arret immediat si etape critique echouee
    if critical and not success:
        _print_bilan(results or [], aborted=True, aborted_at=step_num)
        sys.exit(1)

    return success


def _print_bilan(results: list[StepResult], aborted: bool = False, aborted_at: int = 0) -> None:
    """Affiche le bilan final de la demonstration."""
    print("\n" + "=" * 75)
    print(f"{BOLD}BILAN DE LA DEMONSTRATION INTERMEDIAIRE SEMAINE 2{RESET}")
    print("=" * 75)

    nb_ok    = sum(1 for r in results if r.success)
    nb_total = len(results)

    for r in results:
        icon = f"{GREEN}[OK]{RESET}" if r.success else f"{RED}[KO]{RESET}"
        print(f"  {icon}  Etape {r.num} — {r.title[:50]:<50s} ({r.duration:.1f}s)")

    print("-" * 75)
    if aborted:
        print(
            f"{RED}{BOLD}ECHEC a l'etape {aborted_at} — Demonstration interrompue.{RESET}\n"
            f"  {nb_ok}/{nb_total} etapes reussies avant l'arret.\n"
            f"  Corrigez l'erreur ci-dessus et relancez : python batch/demo_week2.py"
        )
    elif nb_ok == nb_total:
        print(
            f"{GREEN}{BOLD}DEMONSTRATION INTERMEDIAIRE SEMAINE 2 VALIDEE A 100% !{RESET}\n"
            f"{GREEN}  Flux : PostgreSQL Source -> Debezium CDC -> Kafka -> Spark -> "
            f"HDFS (Parquet r=2) -> Spark SQL -> PostgreSQL Sink{RESET}"
        )
    else:
        failed = [r.num for r in results if not r.success]
        print(
            f"{YELLOW}{BOLD}DEMONSTRATION PARTIELLEMENT REUSSIE : {nb_ok}/{nb_total} etapes OK.{RESET}\n"
            f"  Etapes non critiques echouees : {failed}\n"
            f"  Verifiez les logs ci-dessus."
        )
    print("=" * 75)


def main() -> None:
    print("=" * 75)
    print(f"{BOLD}FlightFlow Intelligence — Demonstration Intermediaire Jalon Semaine 2{RESET}")
    print("Kafka (CDC Debezium) -> Spark -> HDFS Parquet -> Spark SQL Analytics -> Postgres Sink")
    print("=" * 75)

    results: list[StepResult] = []

    # ------------------------------------------------------------------
    # ETAPE 1 — Verification de l'infrastructure Docker (non bloquante)
    # Meme si certains conteneurs sont KO, on continue pour voir ce qui marche.
    # ------------------------------------------------------------------
    run_step(
        step_num = 1,
        title    = "Verification de la Sante du Cluster Docker (12 services)",
        cmd      = "python infra/healthcheck.py",
        critical = False,   # non bloquant : on veut voir le detail
        results  = results,
    )

    # ------------------------------------------------------------------
    # ETAPE 2 — Ingestion & Archivage HDFS (CRITIQUE)
    # Si HDFS n'est pas alimente, les etapes suivantes n'ont aucun sens.
    # ------------------------------------------------------------------
    run_step(
        step_num = 2,
        title    = "Ingestion & Archivage dans HDFS (Format Parquet Snappy, r=2)",
        cmd      = (
            "docker exec spark-master /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "--driver-memory 512m "
            "--executor-memory 512m "
            "--conf spark.sql.shuffle.partitions=4 "
            "--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 "
            "/opt/spark/project/batch/ingest_to_hdfs.py --source csv"
        ),
        critical = True,    # BLOQUANT : sans donnees HDFS, rien ne peut continuer
        results  = results,
    )

    # ------------------------------------------------------------------
    # ETAPE 3 — Audit HDFS : replication r=2 et format Parquet (CRITIQUE)
    # ------------------------------------------------------------------
    run_step(
        step_num = 3,
        title    = "Audit HDFS : Facteur de Replication 2 sur DataNode-1 et DataNode-2",
        cmd      = "python batch/verify_hdfs_parquet.py",
        critical = True,    # BLOQUANT : la conformite HDFS est un critere du jalon
        results  = results,
    )

    # ------------------------------------------------------------------
    # ETAPE 4 — Analyses Batch Spark SQL & persistance KPIs (CRITIQUE)
    # ------------------------------------------------------------------
    run_step(
        step_num = 4,
        title    = "Calcul des Indicateurs de Ponctualite & Retards sous Spark SQL",
        cmd      = (
            "docker exec spark-master /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "--driver-memory 512m "
            "--executor-memory 512m "
            "--conf spark.sql.shuffle.partitions=4 "
            "/opt/spark/project/batch/spark_sql_analytics.py"
        ),
        critical = True,    # BLOQUANT : les KPIs sont le livrable principal
        results  = results,
    )

    # ------------------------------------------------------------------
    # ETAPE 5 — Verification de la restitution PostgreSQL Sink (non bloquante)
    # Meme si psql echoue (port non expose), les KPIs sont dans la table staging.
    # ------------------------------------------------------------------
    run_step(
        step_num = 5,
        title    = "Controle de la Restitution dans PostgreSQL Sink (batch_kpis)",
        cmd      = (
            "docker exec postgres-sink psql -U postgres -d flight_restitution -c "
            '"SELECT dimension_type, dimension_key, total_flights, '
            'delayed_count, delay_rate, avg_arrival_delay '
            'FROM public.batch_kpis ORDER BY total_flights DESC LIMIT 10;"'
        ),
        critical = False,   # non bloquant : informatif uniquement
        results  = results,
    )

    # Bilan final (seulement atteint si aucune etape critique n'a echoue)
    _print_bilan(results)


if __name__ == "__main__":
    main()
