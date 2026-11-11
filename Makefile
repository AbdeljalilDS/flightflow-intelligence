# ==============================================================================
# FlightFlow Intelligence — Automation Makefile
# ==============================================================================

.PHONY: help up down status logs clean data register-cdc simulate verify-stream health \
        week2-ingest week2-analytics week2-verify-hdfs week2-demo \
        week3-eda week3-train week3-stream week3-demo

help:
	@echo "FlightFlow Intelligence — Available Commands:"
	@echo "  make up               Start the entire 12-container cluster in background"
	@echo "  make down             Stop and teardown containers"
	@echo "  make status           Show running container status"
	@echo "  make logs             Follow all docker logs"
	@echo "  make data             Download and generate BTS flight dataset"
	@echo "  make register-cdc     Register Debezium PostgreSQL CDC connector via REST API"
	@echo "  make simulate         Run live flight departures simulator to PostgreSQL"
	@echo "  make verify-stream    Run Kafka consumer to verify CDC live stream"
	@echo "  make health           Run automated cluster audit and healthcheck"
	@echo "  make week2-ingest     Ingest CSV/Kafka into HDFS in Snappy Parquet format"
	@echo "  make week2-analytics  Run Spark SQL batch analytics & save KPIs to Postgres Sink"
	@echo "  make week2-verify-hdfs Audit HDFS Parquet storage and replication factor = 2"
	@echo "  make week2-demo       Run full intermediate milestone end-to-end demo"
	@echo "  make week3-eda        Run full EDA + ML Benchmark + SHAP XAI analysis (Python)"
	@echo "  make week3-train      Train Spark ML models (LR + RF + GBT) with MLflow tracking"
	@echo "  make week3-stream     Start Spark Structured Streaming inference: Kafka → Postgres"
	@echo "  make week3-demo       Run full Week 3 end-to-end milestone demo"
	@echo "  make clean            Clean local volumes and temporary files"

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
		/opt/spark/project/batch/spark_sql_analytics.py

week2-verify-hdfs:
	python batch/verify_hdfs_parquet.py

week2-demo:
	python batch/demo_week2.py

# ==============================================================================
# WEEK 3 — ML Pipeline + XAI + Streaming
# ==============================================================================

week3-eda:
	@echo "Running EDA + ML Benchmark + SHAP XAI analysis..."
	python batch/eda_ml_analysis.py \
		--data-dir data/ \
		--output-dir docs/ \
		--sample-size 100000 \
		--shap-samples 2000

week3-train:
	@echo "Submitting Spark ML training job (LR + RF + GBT) with MLflow tracking..."
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 1g \
		--executor-memory 1g \
		--conf spark.sql.shuffle.partitions=4 \
		--conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode:9000 \
		--packages org.mlflow:mlflow-spark_2.12:2.9.2 \
		/opt/spark/project/batch/train_spark_ml.py \
		--hdfs-path hdfs://hdfs-namenode:9000/flightflow/parquet \
		--mlflow-uri http://mlflow-server:5000 \
		--skip-cv

week3-stream:
	@echo "Starting Spark Structured Streaming inference (Kafka -> Postgres)..."
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--driver-memory 512m \
		--executor-memory 512m \
		--conf spark.sql.shuffle.partitions=2 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mlflow:mlflow-spark_2.12:2.9.2,org.postgresql:postgresql:42.7.3 \
		/opt/spark/project/streaming/predict_streaming.py \
		--mlflow-uri http://mlflow-server:5000 \
		--kafka-brokers kafka:9092 \
		--kafka-topic flights.public.departures

week3-demo:
	@echo "Running FlightFlow Intelligence Week 3 Milestone Demo..."
	python batch/demo_week3.py

clean:
	docker compose down -v
	rm -rf checkpoints/ metastore_db/ spark-warehouse/
