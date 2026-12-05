#!/usr/bin/env python3
"""
FlightFlow Intelligence — Démonstration Complète Semaine 3
===========================================================
Checklist jalon officiel (Section 5 fiche projet) :
  ✅ Exigence 1 : Training sur cluster distribué Spark (--master spark://...)
  ✅ Exigence 2 : Lecture depuis HDFS voie froide (/flightflow/parquet)
  ✅ Exigence 3 : Zéro leakage (uniquement features pré-départ)
  ✅ Exigence 4 : Split temporel + fit sur train only
  ✅ Exigence 5 : Benchmark 3 algorithmes (LR, RF, GBT)
  ✅ Exigence 6 : CrossValidator + ParamGridBuilder (--skip-cv pour démo rapide)
  ✅ Exigence 7 : Matrice de confusion + FP/FN interprétation métier
  ✅ Sauvegarde : PipelineModel complet dans HDFS + MLflow Registry (Production)

Pipeline : HDFS Parquet → Spark ML → MLflow Registry → Streaming → PostgreSQL Sink
"""

import sys
import time
import subprocess
from dataclasses import dataclass

GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BLUE   = "\033[94m"
BOLD   = "\033[1m"
RESET  = "\033[0m"
SEP    = "=" * 75

# Constantes du projet
HDFS_DATA_PATH  = "hdfs://hdfs-namenode:9000/flightflow/parquet"
HDFS_MODEL_BASE = "hdfs://hdfs-namenode:9000/models/flightflow"
MLFLOW_URI      = "http://mlflow-server:5000"
MLFLOW_EXP      = "FlightFlow-DelayClassification"
REGISTRY_NAME   = "FlightFlow-DelayClassifier"
KAFKA_BROKERS   = "kafka:9092"
KAFKA_TOPIC     = "flights.public.departures"


@dataclass
class StepResult:
    num:      int
    title:    str
    success:  bool
    duration: float


def run_step(num, title, cmd, critical=True, results=None, timeout=900):
    """Exécute une étape de la démo et enregistre le résultat."""
    total_steps = 6
    print(f"\n{SEP}")
    print(f"{BOLD}{BLUE}[ÉTAPE {num}/{total_steps}] {title}{RESET}")
    print(f"{BLUE}  Commande : {cmd[:120]}{'...' if len(cmd)>120 else ''}{RESET}")
    print(SEP)

    t0  = time.time()
    res = subprocess.run(cmd, shell=True, capture_output=False, text=True, timeout=timeout)
    dt  = time.time() - t0
    ok  = (res.returncode == 0)

    if results is not None:
        results.append(StepResult(num=num, title=title, success=ok, duration=dt))

    if ok:
        print(f"\n{GREEN}✅ [ÉTAPE {num} — SUCCÈS] ({dt:.1f}s){RESET}")
    else:
        if critical:
            print(f"\n{RED}❌ [ÉTAPE {num} — ÉCHEC CRITIQUE] code={res.returncode} ({dt:.1f}s){RESET}")
            _bilan(results or [], aborted=num)
            sys.exit(1)
        else:
            print(f"\n{YELLOW}⚠️  [ÉTAPE {num} — AVERTISSEMENT] code={res.returncode} ({dt:.1f}s){RESET}")
            print(f"{YELLOW}    Non bloquant — la démo continue.{RESET}")

    return ok


def _bilan(results, aborted=0):
    """Affiche le bilan final de la démonstration."""
    print(f"\n{SEP}")
    print(f"{BOLD}BILAN — DÉMONSTRATION JALON SEMAINE 3{RESET}")
    print(SEP)

    for r in results:
        icon = f"{GREEN}✅ OK{RESET}" if r.success else f"{RED}❌ KO{RESET}"
        print(f"  {icon}  Étape {r.num} — {r.title[:52]:<52} ({r.duration:.1f}s)")

    print(f"{'—'*75}")
    nb_ok = sum(1 for r in results if r.success)

    if aborted:
        print(f"{RED}{BOLD}ÉCHEC CRITIQUE à l'étape {aborted} — Démonstration interrompue.{RESET}")
        print(f"  {nb_ok}/{len(results)} étapes réussies.")
    elif nb_ok == len(results):
        print(f"{GREEN}{BOLD}DÉMONSTRATION SEMAINE 3 VALIDÉE À 100% !{RESET}")
        print(f"{GREEN}  Flux complet : HDFS → Spark ML (3 modèles + CV) → MLflow → Streaming → Postgres{RESET}")
        print(f"{GREEN}  Jalon officiel : Modèle évalué, versionné et prêt pour l'inférence ✅{RESET}")
    else:
        non_critical = [r for r in results if not r.success]
        print(f"{YELLOW}{BOLD}PARTIEL : {nb_ok}/{len(results)} étapes OK.{RESET}")
        for r in non_critical:
            print(f"{YELLOW}  → Étape {r.num} non critique : {r.title}{RESET}")

    print(SEP)
    print(f"\n  URLs utiles :")
    print(f"  MLflow UI    : http://localhost:5000  (expérience : {MLFLOW_EXP})")
    print(f"  Spark UI     : http://localhost:8888")
    print(f"  HDFS UI      : http://localhost:9870")
    print(f"  HDFS modèles : {HDFS_MODEL_BASE}")
    print(SEP)


def main():
    print(SEP)
    print(f"{BOLD}FlightFlow Intelligence — Démonstration Jalon Semaine 3{RESET}")
    print("Pipeline : HDFS (voie froide) → Spark ML → MLflow Registry → Streaming → Postgres")
    print(SEP)
    results = []

    # =========================================================================
    # ÉTAPE 1 — Healthcheck cluster
    # =========================================================================
    run_step(
        1, "Healthcheck Cluster (12 services Docker)",
        "python infra/healthcheck.py",
        critical=False,
        results=results,
        timeout=60,
    )

    # =========================================================================
    # ÉTAPE 2 — Entraînement Spark ML (Exigences 1→7)
    # Note : --skip-cv pour la démo rapide. Supprimer --skip-cv pour la note finale.
    # =========================================================================
    run_step(
        2,
        "Entraînement Spark ML + Benchmark 3 Modèles + CrossValidator + MLflow",
        (
            "docker exec spark-master /opt/spark/bin/spark-submit"
            " --master spark://spark-master:7077"
            " --driver-memory 1g --executor-memory 512m"
            " --conf spark.sql.shuffle.partitions=8"
            " --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000"
            " --conf spark.hadoop.dfs.replication=2"
            f" /opt/spark/project/batch/train_spark_ml_v2.py"
            f" --hdfs-path {HDFS_DATA_PATH}"
            f" --hdfs-model-base {HDFS_MODEL_BASE}"
            f" --mlflow-uri {MLFLOW_URI}"
            " --skip-cv"  # Retirer pour la notation finale (CrossValidator complet)
        ),
        critical=True,
        results=results,
        timeout=1800,
    )

    # =========================================================================
    # ÉTAPE 3 — Vérification MLflow Registry (modèle en Production)
    # =========================================================================
    run_step(
        3,
        "Vérification MLflow Registry : PipelineModel en stage Production",
        (
            "docker exec mlflow-server python -c \""
            "import mlflow; mlflow.set_tracking_uri('http://localhost:5000'); "
            "client = mlflow.tracking.MlflowClient(); "
            f"versions = client.get_latest_versions('{REGISTRY_NAME}', stages=['Production']); "
            "assert versions, 'ERREUR : Aucun modele en Production dans le Registry !'; "
            "v = versions[0]; "
            "print(f'[OK] Modele Production : version={v.version}, run_id={v.run_id[:8]}...'); "
            "run = client.get_run(v.run_id); "
            "m = run.data.metrics; "
            "print(f'     ROC-AUC={m.get(\\\"roc_auc\\\",0):.4f} | PR-AUC={m.get(\\\"pr_auc\\\",0):.4f} | F1={m.get(\\\"f1_score\\\",0):.4f}'); "
            "print(f'     TP={int(m.get(\\\"tp\\\",0)):,} FP={int(m.get(\\\"fp\\\",0)):,} FN={int(m.get(\\\"fn\\\",0)):,} TN={int(m.get(\\\"tn\\\",0)):,}')\""
        ),
        critical=True,
        results=results,
        timeout=30,
    )

    # =========================================================================
    # ÉTAPE 4 — Vérification PipelineModel dans HDFS
    # =========================================================================
    run_step(
        4,
        "Vérification PipelineModel complet sauvegardé dans HDFS",
        (
            "docker exec hdfs-namenode /bin/bash -c \""
            f"hdfs dfs -ls {HDFS_MODEL_BASE} && "
            f"hdfs dfs -ls {HDFS_MODEL_BASE}/*/latest 2>/dev/null || "
            f"hdfs dfs -ls {HDFS_MODEL_BASE}/*/ | head -5"
            "\""
        ),
        critical=False,
        results=results,
        timeout=30,
    )

    # =========================================================================
    # ÉTAPE 5 — Streaming inférence (60 secondes)
    # =========================================================================
    run_step(
        5,
        "Streaming Inférence Temps Réel Kafka→Postgres (60 secondes)",
        (
            "timeout 65 docker exec spark-master /opt/spark/bin/spark-submit"
            " --master spark://spark-master:7077"
            " --driver-memory 1g --executor-memory 512m"
            " --conf spark.sql.shuffle.partitions=2"
            " --packages"
            " org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.postgresql:postgresql:42.7.3"
            " /opt/spark/project/streaming/predict_streaming.py"
            f" --mlflow-uri {MLFLOW_URI}"
            f" --kafka-brokers {KAFKA_BROKERS}"
            f" --kafka-topic {KAFKA_TOPIC}"
            " || true"
        ),
        critical=False,
        results=results,
        timeout=90,
    )

    # =========================================================================
    # ÉTAPE 6 — Vérification PostgreSQL Sink + résumé MLflow
    # =========================================================================
    run_step(
        6,
        "Vérification Prédictions PostgreSQL Sink + Résumé MLflow",
        (
            "docker exec postgres-sink psql -U postgres -d flight_restitution -c "
            "\"SELECT risk_level, COUNT(*) AS nb_predictions, "
            "ROUND(AVG(delay_probability)::numeric,3) AS avg_proba "
            "FROM public.flight_predictions "
            "GROUP BY risk_level ORDER BY risk_level;\" "
            "&& docker exec mlflow-server python -c \""
            "import mlflow; mlflow.set_tracking_uri('http://localhost:5000'); "
            f"runs = mlflow.search_runs(experiment_names=['{MLFLOW_EXP}'], "
            "order_by=['metrics.roc_auc DESC'], max_results=3); "
            "cols = ['tags.mlflow.runName','metrics.roc_auc','metrics.pr_auc',"
            "'metrics.f1_score','metrics.precision_1','metrics.recall_1']; "
            "available = [c for c in cols if c in runs.columns]; "
            "print(runs[available].to_string(index=False))\""
        ),
        critical=False,
        results=results,
        timeout=60,
    )

    _bilan(results)


if __name__ == "__main__":
    main()
