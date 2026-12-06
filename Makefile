# ==============================================================================
# FlightFlow Intelligence — Automation Makefile
# ==============================================================================

.PHONY: help up down status logs clean data register-cdc simulate verify-stream health \
        week2-ingest week2-analytics week2-verify-hdfs week2-demo \
        week3-eda-spark week3-eda-figures week3-eda week3-train week3-train-fast week3-stream week3-demo \
        week3-test week3-test-spark week3-test-unit \
        week4-stream week4-dashboard week4-fault-tolerance week4-demo week4-test

help:
	@echo "FlightFlow Intelligence — Available Commands:"
	@echo "  make up                 Start the entire 12-container cluster in background"
	@echo "  make down               Stop and teardown containers"
	@echo "  make status             Show running container status"
	@echo "  make logs               Follow all docker logs"
	@echo "  make data               Download and generate BTS flight dataset"
	@echo "  make register-cdc       Register Debezium PostgreSQL CDC connector via REST API"
	@echo "  make simulate           Run live flight departures simulator to PostgreSQL"
	@echo "  make verify-stream      Run Kafka consumer to verify CDC live stream"
	@echo "  make health             Run automated cluster audit and healthcheck"
	@echo "  make week2-ingest       Ingest CSV/Kafka into HDFS in Snappy Parquet format"
	@echo "  make week2-analytics    Run Spark SQL batch analytics and save KPIs to Postgres"
	@echo "  make week2-verify-hdfs  Audit HDFS Parquet storage and replication factor = 2"
	@echo "  make week2-demo         Run the batch chain demo (HDFS + Spark SQL)"
	@echo "  --- SEMAINE 3 ---"
	@echo "  make week3-eda-spark    EDA Spark SQL sur l'historique HDFS -> docs/eda/eda_stats.json"
	@echo "  make week3-eda-figures  Figures EDA du rapport (docs/figures/eda_spark_*.png)"
	@echo "  make week3-eda          Run full EDA + ML Benchmark + SHAP XAI analysis"
	@echo "  make week3-train        Train Spark ML (LR+RF+GBT) + CrossValidator + MLflow [NOTE FINALE]"
	@echo "  make week3-train-fast   Train Spark ML sans CrossValidator (demo rapide)"
	@echo "  make week3-stream       Start Spark Structured Streaming: Kafka -> Postgres"
	@echo "  make week3-demo         Run full Week 3 end-to-end milestone demo"
	@echo "  make week3-test-unit    Run EDA + dashboard tests (dashboard container)"
	@echo "  make week3-test-spark   Run Spark tests (spark-master container)"
	@echo "  make week3-test        Run the whole test suite (99 tests)"
	@echo "  --- SEMAINE 4 ---"
	@echo "  make week4-stream       Start Spark Structured Streaming: Kafka -> Postgres Sink"
	@echo "  make week4-dashboard    Start Streamlit airport control tower dashboard"
	@echo "  make week4-fault-tolerance Run streaming checkpoint & fault-tolerance recovery audit"
	@echo "  make week4-demo         Run full Week 4 end-to-end milestone demo (Producer -> Dashboard)"
	@echo "  make clean              Clean local volumes and temporary files"

up:
	docker compose up -d

down:
	docker compose down

status:
	docker compose ps

logs:
	docker compose logs -f

data:
	python ingestion/download_flights_data.py --batch-size 100000 --stream-size 5000

register-cdc:
	@echo "Registering Debezium CDC Connector..."
	curl -X POST -H "Content-Type: application/json" --data @infra/debezium/flight_cdc_connector.json http://localhost:8083/connectors
	@echo "\nChecking connector status:"
	curl -s http://localhost:8083/connectors/flight-cdc-connector/status

simulate:
	python ingestion/flight_producer_simulator.py --delay 0.2

verify-stream:
	python ingestion/verify_kafka_stream.py

health:
	python infra/healthcheck.py

week2-ingest:
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \
		/opt/spark/project/batch/ingest_to_hdfs.py --source csv

week2-analytics:
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 512m --executor-memory 512m \
		--conf spark.sql.shuffle.partitions=4 \
		--packages org.postgresql:postgresql:42.7.3 \
		/opt/spark/project/batch/spark_sql_analytics.py

week2-verify-hdfs:
	python batch/verify_hdfs_parquet.py

week2-demo:
	python batch/demo_week2.py

# ==============================================================================
# SEMAINE 3 — ML Pipeline + XAI + Streaming
# ==============================================================================

# Analyse exploratoire Spark SQL sur le cluster (lit le Parquet HDFS)
week3-eda-spark:
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 512m --executor-memory 512m \
		/opt/spark/project/batch/eda_spark.py \
		--output /opt/spark/project/docs/eda/eda_stats.json

# Figures EDA du rapport a partir des agregats Spark (matplotlib en local)
week3-eda-figures:
	python batch/eda_figures.py --stats docs/eda/eda_stats.json --out docs/figures

week3-eda:
	@echo "Running EDA + ML Benchmark + SHAP XAI analysis..."
	python batch/eda_ml_analysis.py \
		--data-dir data/ \
		--output-dir docs/ \
		--sample-size 100000 \
		--shap-samples 2000

# Entraînement COMPLET : LR + RF + GBT, découpage chronologique, tuning CrossValidator, MLflow + HDFS
week3-train:
	@echo "Spark ML v2 : LR + RF + GBT, split temporel, tuning CrossValidator, MLflow [NOTE FINALE]"
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 1g \
		--executor-memory 512m \
		--conf spark.sql.shuffle.partitions=8 \
		--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \
		--conf spark.hadoop.dfs.replication=2 \
		/opt/spark/project/batch/train_spark_ml_v2.py \
		--hdfs-path hdfs://hdfs-namenode:9000/data/raw/flights \
		--hdfs-model-base hdfs://hdfs-namenode:9000/models/flightflow \
		--mlflow-uri http://mlflow-server:5000 \
		--cv-folds 3

# Entraînement RAPIDE : même script v2 (LR + RF + GBT), sans CrossValidator
week3-train-fast:
	@echo "Spark ML v2 sans CrossValidator (demo rapide)"
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 1g \
		--executor-memory 512m \
		--conf spark.sql.shuffle.partitions=8 \
		--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \
		--conf spark.hadoop.dfs.replication=2 \
		/opt/spark/project/batch/train_spark_ml_v2.py \
		--hdfs-path hdfs://hdfs-namenode:9000/data/raw/flights \
		--hdfs-model-base hdfs://hdfs-namenode:9000/models/flightflow \
		--mlflow-uri http://mlflow-server:5000 \
		--skip-cv

week3-stream:
	@echo "Starting Spark Structured Streaming inference (Kafka -> Postgres)..."
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 1g \
		--executor-memory 512m \
		--conf spark.sql.shuffle.partitions=4 \
		--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \
		--conf spark.cores.max=2 --conf spark.executor.cores=2 \
		--conf spark.hadoop.dfs.replication=2 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 \
		/opt/spark/project/streaming/predict_streaming.py \
		--mlflow-uri http://mlflow-server:5000 \
		--kafka-servers kafka:29092 \
		--topic flight_cdc.public.flight_departures

week3-demo:
	@echo "Running FlightFlow Intelligence Week 3 Milestone Demo..."
	python batch/demo_week3.py

# Tests : partie Spark dans spark-master, partie EDA / dashboard dans le conteneur du dashboard
SPARK_TEST_ENV = export PYTHONPATH=/opt/spark/python:$$(ls /opt/spark/python/lib/py4j-*.zip); export SPARK_HOME=/opt/spark
week3-test-spark:
	@echo "=== Tests Spark (conteneur spark-master) ==="
	docker exec -w /opt/spark/project spark-master sh -c '$(SPARK_TEST_ENV); python3 -m pytest tests -q -p no:cacheprovider --ignore=tests/test_dashboard.py --ignore=tests/test_eda.py'

week3-test-unit:
	@echo "=== Tests EDA + dashboard (conteneur flightflow-dashboard) ==="
	docker exec flightflow-dashboard pip install -q pytest matplotlib seaborn scikit-learn scipy
	docker cp tests flightflow-dashboard:/tmp/tests
	docker cp batch flightflow-dashboard:/tmp/batch
	docker cp pytest.ini flightflow-dashboard:/tmp/pytest.ini
	docker exec -w /tmp flightflow-dashboard sh -c 'PYTHONPATH=/app:/app/dashboard:/tmp/batch python -m pytest tests/test_eda.py tests/test_dashboard.py -q -p no:cacheprovider'

week3-test: week3-test-spark week3-test-unit

# ==============================================================================
# SEMAINE 4 — Structured Streaming + Restitution + Dashboard Streamlit
# ==============================================================================

week4-stream:
	@echo "Starting Spark Structured Streaming inference (Kafka CDC -> Postgres Sink)..."
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 1g \
		--executor-memory 512m \
		--conf spark.sql.shuffle.partitions=4 \
		--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \
		--conf spark.cores.max=2 --conf spark.executor.cores=2 \
		--conf spark.hadoop.dfs.replication=2 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 \
		/opt/spark/project/streaming/predict_streaming.py \
		--mlflow-uri http://mlflow-server:5000 \
		--kafka-servers kafka:29092 \
		--topic flight_cdc.public.flight_departures

week4-dashboard:
	@echo "Starting Streamlit Flight Control Dashboard on http://localhost:8501..."
	streamlit run dashboard/app.py --server.port=8501

week4-fault-tolerance:
	@echo "Running Streaming Fault-Tolerance and Checkpoint Recovery Audit..."
	python streaming/verify_fault_tolerance.py --min-day 25

week4-demo:
	@echo "Running FlightFlow Intelligence Week 4 End-to-End Milestone Demo..."
	python batch/demo_week4.py

week4-test: week3-test

clean:
	docker compose down -v
	rm -rf checkpoints/ metastore_db/ spark-warehouse/
