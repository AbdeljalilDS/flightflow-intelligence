# ==============================================================================
# FlightFlow Intelligence - PowerShell Management Script for Windows
# ==============================================================================
param(
    [Parameter(Position=0)]
    [string]$Command = "help"
)

function Show-Help {
    Write-Host "FlightFlow Intelligence - Available PowerShell Commands:" -ForegroundColor Cyan
    Write-Host "  .\run.ps1 up                  Start all 12 containers in background"
    Write-Host "  .\run.ps1 down                Stop and remove containers"
    Write-Host "  .\run.ps1 status              Check status of containers"
    Write-Host "  .\run.ps1 data                Download and generate BTS flight dataset"
    Write-Host "  .\run.ps1 register-cdc        Register Debezium CDC Connector in Kafka Connect"
    Write-Host "  .\run.ps1 simulate            Run live flight departures simulator to PostgreSQL"
    Write-Host "  .\run.ps1 verify-stream       Run Kafka consumer to verify CDC live stream"
    Write-Host "  .\run.ps1 health              Run automated cluster audit and healthcheck"
    Write-Host "  .\run.ps1 week2-ingest        Archive data into HDFS in Snappy Parquet format"
    Write-Host "  .\run.ps1 week2-analytics     Run Spark SQL batch analytics and save KPIs to Sink"
    Write-Host "  .\run.ps1 week2-verify-hdfs   Audit HDFS Parquet storage and replication factor = 2"
    Write-Host "  .\run.ps1 week2-demo          Run the batch chain demo (HDFS + Spark SQL)"
    Write-Host "  --- SEMAINE 3 ---" -ForegroundColor Yellow
    Write-Host "  .\run.ps1 week3-eda-spark     EDA Spark SQL sur l'historique HDFS -> docs/eda/eda_stats.json"
    Write-Host "  .\run.ps1 week3-eda-figures   Figures EDA du rapport (docs/figures/eda_spark_*.png)"
    Write-Host "  .\run.ps1 week3-eda           Run EDA + ML Benchmark + SHAP XAI analysis (Python)"
    Write-Host "  .\run.ps1 week3-train         Spark ML LR+RF+GBT + CrossValidator + MLflow [NOTE FINALE]"
    Write-Host "  .\run.ps1 week3-train-fast    Spark ML sans CrossValidator (demo rapide)"
    Write-Host "  .\run.ps1 week3-stream        Start Spark Structured Streaming: Kafka -> Postgres"
    Write-Host "  .\run.ps1 week3-demo          Run full Week 3 end-to-end milestone demo"
    Write-Host "  --- SEMAINE 4 ---" -ForegroundColor Yellow
    Write-Host "  .\run.ps1 week4-stream        Start Spark Structured Streaming: Kafka -> Postgres Sink"
    Write-Host "  .\run.ps1 week4-dashboard     Start Streamlit Flight Control Tower Dashboard"
    Write-Host "  .\run.ps1 week4-fault-tolerance Run streaming fault-tolerance & recovery audit"
    Write-Host "  .\run.ps1 week4-demo          Run full Week 4 end-to-end milestone demo (Producer -> Dashboard)"
    Write-Host "  .\run.ps1 week3-test          Run the whole test suite (99 tests, in the containers)"
    Write-Host "  .\run.ps1 clean               Teardown containers and wipe volumes"
}

switch ($Command.ToLower()) {
    "up" {
        Write-Host "Starting FlightFlow Intelligence Cluster..." -ForegroundColor Green
        docker compose up -d
        docker compose ps
    }
    "down" {
        Write-Host "Stopping Cluster..." -ForegroundColor Yellow
        docker compose down
    }
    "status" {
        docker compose ps
    }
    "data" {
        Write-Host "Acquiring and preparing BTS Flight dataset..." -ForegroundColor Cyan
        python ingestion/download_flights_data.py --batch-size 100000 --stream-size 5000
    }
    "register-cdc" {
        Write-Host "Registering Debezium PostgreSQL Connector..." -ForegroundColor Cyan
        $body = Get-Content -Raw -Path "infra/debezium/flight_cdc_connector.json"
        Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -ContentType "application/json" -Body $body
        Start-Sleep -Seconds 2
        Invoke-RestMethod -Uri "http://localhost:8083/connectors/flight-cdc-connector/status" -Method Get | ConvertTo-Json -Depth 4
    }
    "simulate" {
        Write-Host "Starting Live Flight Departures Simulator..." -ForegroundColor Green
        python ingestion/flight_producer_simulator.py --delay 0.2
    }
    "verify-stream" {
        Write-Host "Starting Kafka Stream Verification Consumer..." -ForegroundColor Green
        python ingestion/verify_kafka_stream.py
    }
    "health" {
        python infra/healthcheck.py
    }
    "week2-ingest" {
        Write-Host "Ingesting dataset into HDFS Parquet..." -ForegroundColor Cyan
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 512m --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=4 `
            --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 `
            /opt/spark/project/batch/ingest_to_hdfs.py --source csv
    }
    "week2-analytics" {
        Write-Host "Running Spark SQL Batch Analytics..." -ForegroundColor Cyan
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 512m --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=4 `
            --packages org.postgresql:postgresql:42.7.3 `
            /opt/spark/project/batch/spark_sql_analytics.py
    }
    "week2-verify-hdfs" {
        Write-Host "Auditing HDFS Parquet and Replication Factor = 2..." -ForegroundColor Cyan
        python batch/verify_hdfs_parquet.py
    }
    "week2-demo" {
        Write-Host "Executing Complete Week 2 Intermediate Demonstration..." -ForegroundColor Green
        python batch/demo_week2.py
    }

    # ==========================================================================
    # SEMAINE 3 — ML Pipeline + XAI + Streaming
    # ==========================================================================

    "week3-eda-spark" {
        Write-Host "EDA Spark SQL sur l'historique HDFS..." -ForegroundColor Cyan
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 512m --executor-memory 512m `
            /opt/spark/project/batch/eda_spark.py `
            --output /opt/spark/project/docs/eda/eda_stats.json
    }
    "week3-eda-figures" {
        Write-Host "Figures EDA du rapport (matplotlib)..." -ForegroundColor Cyan
        python batch/eda_figures.py --stats docs/eda/eda_stats.json --out docs/figures
    }
    "week3-eda" {
        Write-Host "Running EDA + ML Benchmark + SHAP XAI Analysis..." -ForegroundColor Cyan
        python batch/eda_ml_analysis.py `
            --data-dir data/ `
            --output-dir docs/ `
            --sample-size 100000 `
            --shap-samples 2000
    }
    "week3-train" {
        # Modele final : 3 techniques (LR, RF, GBT) + tuning CrossValidator d'une technique + MLflow
        Write-Host "Spark ML v2 : LR + RF + GBT, split temporel, tuning CrossValidator, MLflow [NOTE FINALE]" -ForegroundColor Green
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 1g `
            --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=8 `
            --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 `
            --conf spark.hadoop.dfs.replication=2 `
            /opt/spark/project/batch/train_spark_ml_v2.py `
            --hdfs-path hdfs://hdfs-namenode:9000/data/raw/flights `
            --hdfs-model-base hdfs://hdfs-namenode:9000/models/flightflow `
            --mlflow-uri http://mlflow-server:5000 `
            --cv-folds 3
    }
    "week3-train-v1" {
        # Ancienne version (5 modeles dont XGBoost/LightGBM) conservee pour reference
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 1g `
            --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=8 `
            --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 `
            --packages ml.dmlc:xgboost4j-spark_2.12:2.0.3,com.microsoft.azure:synapseml_2.12:0.11.4 `
            --repositories https://mmlspark.azureedge.net/maven `
            /opt/spark/project/batch/train_spark_ml.py `
            --hdfs-path hdfs://hdfs-namenode:9000/data/raw/flights `
            --hdfs-model-base hdfs://hdfs-namenode:9000/models/flightflow `
            --mlflow-uri http://mlflow-server:5000 `
            --cv-folds 3
    }
    "week3-train-fast" {
        # Meme script v2 (LR + RF + GBT) sans CrossValidator : demo rapide, compatible streaming
        Write-Host "Spark ML v2 sans CrossValidator (demo rapide)" -ForegroundColor Yellow
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 1g `
            --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=8 `
            --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 `
            --conf spark.hadoop.dfs.replication=2 `
            /opt/spark/project/batch/train_spark_ml_v2.py `
            --hdfs-path hdfs://hdfs-namenode:9000/data/raw/flights `
            --hdfs-model-base hdfs://hdfs-namenode:9000/models/flightflow `
            --mlflow-uri http://mlflow-server:5000 `
            --skip-cv
    }
    "week3-stream" {
        Write-Host "Starting Spark Structured Streaming Inference (Kafka CDC -> Postgres Sink)..." -ForegroundColor Green
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 1g `
            --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=4 `
            --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 `
            --conf spark.cores.max=2 --conf spark.executor.cores=2 `
            --conf spark.hadoop.dfs.replication=2 `
            --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 `
            /opt/spark/project/streaming/predict_streaming.py `
            --mlflow-uri http://mlflow-server:5000 `
            --kafka-servers kafka:29092 `
            --topic flight_cdc.public.flight_departures
    }
    "week3-demo" {
        Write-Host "Executing FlightFlow Intelligence Week 3 Milestone Demo..." -ForegroundColor Green
        python batch/demo_week3.py
    }
    "week3-test-unit" {
        Write-Host "=== Tests EDA + dashboard (conteneur flightflow-dashboard) ===" -ForegroundColor Cyan
        docker exec flightflow-dashboard pip install -q pytest matplotlib seaborn scikit-learn scipy
        docker cp tests flightflow-dashboard:/tmp/tests
        docker cp batch flightflow-dashboard:/tmp/batch
        docker cp pytest.ini flightflow-dashboard:/tmp/pytest.ini
        docker exec -w /tmp flightflow-dashboard sh -c 'PYTHONPATH=/app:/app/dashboard:/tmp/batch python -m pytest tests/test_eda.py tests/test_dashboard.py -q -p no:cacheprovider'
    }
    "week3-test-spark" {
        Write-Host "=== Tests Spark (conteneur spark-master) ===" -ForegroundColor Cyan
        docker exec -w /opt/spark/project spark-master sh -c 'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip); export SPARK_HOME=/opt/spark; python3 -m pytest tests -q -p no:cacheprovider --ignore=tests/test_dashboard.py --ignore=tests/test_eda.py'
    }
    "week3-test" {
        & $PSCommandPath week3-test-spark
        & $PSCommandPath week3-test-unit
    }
    # ==========================================================================
    # SEMAINE 4 — Structured Streaming + Restitution + Dashboard Streamlit
    # ==========================================================================
    "week4-stream" {
        Write-Host "Starting Spark Structured Streaming Inference (Kafka CDC -> Postgres Sink)..." -ForegroundColor Green
        docker exec spark-master /opt/spark/bin/spark-submit `
            --master spark://spark-master:7077 `
            --driver-memory 1g `
            --executor-memory 512m `
            --conf spark.sql.shuffle.partitions=4 `
            --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 `
            --conf spark.cores.max=2 --conf spark.executor.cores=2 `
            --conf spark.hadoop.dfs.replication=2 `
            --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 `
            /opt/spark/project/streaming/predict_streaming.py `
            --mlflow-uri http://mlflow-server:5000 `
            --kafka-servers kafka:29092 `
            --topic flight_cdc.public.flight_departures
    }
    "week4-dashboard" {
        Write-Host "Starting Streamlit Flight Control Dashboard on http://localhost:8501..." -ForegroundColor Cyan
        streamlit run dashboard/app.py --server.port=8501
    }
    "week4-fault-tolerance" {
        Write-Host "Running Streaming Fault-Tolerance and Checkpoint Recovery Audit..." -ForegroundColor Cyan
        python streaming/verify_fault_tolerance.py --min-day 25
    }
    "week4-demo" {
        Write-Host "Executing FlightFlow Intelligence Week 4 End-to-End Milestone Demo..." -ForegroundColor Green
        python batch/demo_week4.py
    }
    "week4-test" {
        & $PSCommandPath week3-test
    }
    "clean" {
        Write-Host "Cleaning up containers and volumes..." -ForegroundColor Red
        docker compose down -v
    }
    default {
        Show-Help
    }
}
