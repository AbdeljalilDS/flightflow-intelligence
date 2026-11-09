# ==============================================================================
# FlightFlow Intelligence — Automation Makefile
# ==============================================================================

.PHONY: help up down status logs clean data register-cdc simulate verify-stream health \
        week2-ingest week2-analytics week2-verify-hdfs week2-demo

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

clean:
	docker compose down -v
	rm -rf checkpoints/ metastore_db/ spark-warehouse/
