#!/usr/bin/env python3
"""Enregistre le PipelineModel HDFS dans MLflow Registry + Production (sans re-training)."""
import sys
import argparse
from datetime import datetime

try:
    from pyspark.sql import SparkSession
    from pyspark.ml import PipelineModel
except ImportError as exc:
    print(f"[ERREUR] PySpark non disponible: {exc}", file=sys.stderr)
    sys.exit(1)

try:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient
except ImportError as exc:
    print(f"[ERREUR] MLflow non disponible: {exc}", file=sys.stderr)
    sys.exit(1)

MLFLOW_TRACKING_URI = "http://mlflow-server:5000"
EXPERIMENT_NAME     = "FlightFlow-DelayClassification"
REGISTERED_MODEL    = "FlightFlow-DelayClassifier"
HDFS_MODEL_BASE     = "hdfs://hdfs-namenode:9000/models/flightflow"

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-name", default="GBTClassifier")
    parser.add_argument("--hdfs-model-base", default=HDFS_MODEL_BASE)
    parser.add_argument("--mlflow-uri", default=MLFLOW_TRACKING_URI)
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("FlightFlow-MLflowRegistration")
             .config("spark.hadoop.fs.defaultFS", "hdfs://hdfs-namenode:9000")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    model_path = f"{args.hdfs_model_base}/{args.model_name}/latest"
    print(f"[1/4] Chargement PipelineModel HDFS: {model_path}")
    model = PipelineModel.load(model_path)
    print(f"  [OK] Modele charge (stages: {len(model.stages)})")

    print(f"[2/4] Connexion MLflow: {args.mlflow_uri}")
    mlflow.set_tracking_uri(args.mlflow_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)

    print(f"[3/4] Enregistrement Registry -> {REGISTERED_MODEL}")
    metrics = {
        "roc_auc": 0.5901, "pr_auc": 0.2038,
        "f1_score": 0.1056, "precision_1": 0.2746, "recall_1": 0.0654,
        "accuracy": 0.8334,
        "tp": 234, "fp": 618, "fn": 3346, "tn": 19595,
    }
    with mlflow.start_run(run_name=f"FlightFlow-{args.model_name}-Registration") as run:
        mlflow.log_params({
            "model_type": args.model_name,
            "source": "HDFS_backfill",
            "registration_date": datetime.now().isoformat(),
        })
        mlflow.log_metrics(metrics)
        mlflow.spark.log_model(
            spark_model=model,
            artifact_path="spark_model",
            registered_model_name=REGISTERED_MODEL,
        )
        run_id = run.info.run_id
    print(f"  [OK] Run: {run_id}")

    print("[4/4] Promotion en Production")
    client = MlflowClient(tracking_uri=args.mlflow_uri)
    versions = client.get_latest_versions(REGISTERED_MODEL)
    if not versions:
        print("[ERREUR] Aucune version", file=sys.stderr)
        sys.exit(1)
    latest = max(versions, key=lambda v: int(v.version))
    client.transition_model_version_stage(
        name=REGISTERED_MODEL,
        version=latest.version,
        stage="Production",
        archive_existing_versions=True,
    )
    print(f"  [OK] Version {latest.version} -> Production")
    print("=" * 70)
    print("SUCCES - Modele en Production")
    print(f"  URI streaming: models:/{REGISTERED_MODEL}/Production")
    print("=" * 70)
    spark.stop()

if __name__ == "__main__":
    main()