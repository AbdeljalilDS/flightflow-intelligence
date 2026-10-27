# ==============================================================================
# FlightFlow Intelligence — Automation Makefile
# ==============================================================================

.PHONY: help up down status logs clean data register-cdc simulate verify-stream health

help:
	@echo "FlightFlow Intelligence — Available Commands:"
	@echo "  make up             Start the entire 12-container cluster in background"
	@echo "  make down           Stop and teardown containers"
	@echo "  make status         Show running container status"
	@echo "  make logs           Follow all docker logs"
	@echo "  make data           Download and generate BTS flight dataset"
	@echo "  make register-cdc   Register Debezium PostgreSQL CDC connector via REST API"
	@echo "  make simulate       Run live flight departures simulator to PostgreSQL"
	@echo "  make verify-stream  Run Kafka consumer to verify CDC live stream"
	@echo "  make health         Run automated cluster audit and healthcheck"
	@echo "  make clean          Clean local volumes and temporary files"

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

clean:
	docker compose down -v
	rm -rf checkpoints/ metastore_db/ spark-warehouse/
