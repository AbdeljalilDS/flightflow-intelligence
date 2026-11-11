#!/usr/bin/env python3
"""
FlightFlow Intelligence — Démonstration Complète Semaine 3
Enchaîne : Training Spark ML → MLflow Registry → Streaming Inférence → Vérification Sink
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


@dataclass
class StepResult:
    num:      int
    title:    str
    success:  bool
    duration: float


def run_step(num, title, cmd, critical=True, results=None, timeout=600):
    print(f"\n{SEP}")
    print(f"{BOLD}{BLUE}[ÉTAPE {num}/6] {title}{RESET}")
    print(f"{BLUE}  → {cmd}{RESET}")
    print(SEP)

    t0  = time.time()
    res = subprocess.run(cmd, shell=True, capture_output=False, text=True, timeout=timeout)
    dt  = time.time() - t0
    ok  = (res.returncode == 0)

    if results is not None:
        results.append(StepResult(num=num, title=title, success=ok, duration=dt))

    if ok:
        print(f"\n{GREEN}[ÉTAPE {num} — SUCCÈS] ({dt:.1f}s){RESET}")
    else:
        marker = f"{RED}[ÉTAPE {num} — ÉCHEC CRITIQUE]{RESET}" if critical else f"{YELLOW}[ÉTAPE {num} — AVERTISSEMENT]{RESET}"
        print(f"\n{marker} code={res.returncode} ({dt:.1f}s)")
        if critical:
            _bilan(results or [], aborted=num)
            sys.exit(1)

    return ok


def _bilan(results, aborted=0):
    print(f"\n{SEP}")
    print(f"{BOLD}BILAN — DÉMONSTRATION SEMAINE 3{RESET}")
    print(SEP)
    for r in results:
        icon = f"{GREEN}[OK]{RESET}" if r.success else f"{RED}[KO]{RESET}"
        print(f"  {icon}  Étape {r.num} — {r.title[:55]:<55s} ({r.duration:.1f}s)")
    print(f"{'—'*75}")
    nb_ok = sum(1 for r in results if r.success)
    if aborted:
        print(f"{RED}{BOLD}ÉCHEC à l'étape {aborted} — Démonstration interrompue.{RESET}")
        print(f"  {nb_ok}/{len(results)} étapes réussies.")
    elif nb_ok == len(results):
        print(f"{GREEN}{BOLD}DÉMONSTRATION SEMAINE 3 VALIDÉE À 100% !{RESET}")
        print(f"{GREEN}  Flux : HDFS → Spark ML → MLflow → Streaming → PostgreSQL Sink{RESET}")
    else:
        print(f"{YELLOW}{BOLD}PARTIEL : {nb_ok}/{len(results)} étapes OK.{RESET}")
    print(SEP)


def main():
    print(SEP)
    print(f"{BOLD}FlightFlow Intelligence — Démonstration Jalon Semaine 3{RESET}")
    print("HDFS Parquet → Spark ML → MLflow Registry → Streaming → PostgreSQL Sink")
    print(SEP)
    results = []

    # Étape 1 — Healthcheck
    run_step(1, "Healthcheck Cluster (12 services)",
             "python infra/healthcheck.py", critical=False, results=results)

    # Étape 2 — Training Spark ML
    run_step(2, "Entraînement Spark ML + Benchmark 3 Modèles + MLflow",
             "docker exec spark-master /opt/spark/bin/spark-submit "
             "--master spark://spark-master:7077 "
             "--driver-memory 1g --executor-memory 1g "
             "--conf spark.sql.shuffle.partitions=8 "
             "--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 "
             "/opt/spark/project/batch/train_spark_ml.py --skip-cv",
             critical=True, results=results, timeout=900)

    # Étape 3 — Vérification MLflow
    run_step(3, "Vérification MLflow Registry (modèle en Production)",
             "docker exec mlflow-server python -c \""
             "import mlflow; mlflow.set_tracking_uri('http://localhost:5000'); "
             "client = mlflow.tracking.MlflowClient(); "
             "versions = client.get_latest_versions('FlightFlow-DelayClassifier', stages=['Production']); "
             "assert versions, 'Aucun modèle en Production !'; "
             "print(f'[OK] Modèle Production : version={versions[0].version}')\"",
             critical=True, results=results)

    # Étape 4 — Streaming 60 secondes
    run_step(4, "Streaming Inférence Temps Réel (60 secondes)",
             "timeout 60 docker exec spark-master /opt/spark/bin/spark-submit "
             "--master spark://spark-master:7077 "
             "--driver-memory 1g --executor-memory 512m "
             "--conf spark.sql.shuffle.partitions=4 "
             "/opt/spark/project/streaming/predict_streaming.py "
             "--trigger '10 seconds' || true",
             critical=False, results=results, timeout=90)

    # Étape 5 — Vérification PostgreSQL Sink
    run_step(5, "Vérification Prédictions dans PostgreSQL Sink",
             "docker exec postgres-sink psql -U postgres -d flight_restitution -c "
             "\"SELECT risk_level, COUNT(*) AS nb, "
             "ROUND(AVG(delay_probability)::numeric,3) AS avg_proba "
             "FROM public.flight_predictions "
             "GROUP BY risk_level ORDER BY risk_level;\"",
             critical=False, results=results)

    # Étape 6 — Affichage MLflow UI
    run_step(6, "Affichage résumé MLflow (top métriques)",
             "docker exec mlflow-server python -c \""
             "import mlflow; mlflow.set_tracking_uri('http://localhost:5000'); "
             "runs = mlflow.search_runs(experiment_names=['FlightFlow-DelayClassification'], "
             "order_by=['metrics.roc_auc DESC'], max_results=5); "
             "print(runs[['tags.mlflow.runName','metrics.roc_auc','metrics.pr_auc','metrics.f1_score']].to_string())\"",
             critical=False, results=results)

    _bilan(results)


if __name__ == "__main__":
    main()
