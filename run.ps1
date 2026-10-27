# ==============================================================================
# FlightFlow Intelligence — PowerShell Management Script for Windows
# ==============================================================================
param(
    [Parameter(Position=0)]
    [string]$Command = "help"
)

function Show-Help {
    Write-Host "FlightFlow Intelligence — Available PowerShell Commands:" -ForegroundColor Cyan
    Write-Host "  .\run.ps1 up            Start all 12 containers in background"
    Write-Host "  .\run.ps1 down          Stop and remove containers"
    Write-Host "  .\run.ps1 status        Check status of containers"
    Write-Host "  .\run.ps1 data          Download & generate BTS flight dataset"
    Write-Host "  .\run.ps1 register-cdc  Register Debezium CDC Connector in Kafka Connect"
    Write-Host "  .\run.ps1 simulate      Run live flight departures simulator to PostgreSQL"
    Write-Host "  .\run.ps1 verify-stream Run Kafka consumer to verify CDC live stream"
    Write-Host "  .\run.ps1 health        Run automated cluster audit and healthcheck"
    Write-Host "  .\run.ps1 clean         Teardown containers and wipe volumes"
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
        Write-Host "Acquiring & preparing BTS Flight dataset..." -ForegroundColor Cyan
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
    "clean" {
        Write-Host "Cleaning up containers and volumes..." -ForegroundColor Red
        docker compose down -v
    }
    default {
        Show-Help
    }
}
