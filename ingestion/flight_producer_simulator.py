#!/usr/bin/env python3
"""
FlightFlow Intelligence — Live Flight Departures Simulator
Simulates a real-time airport flight scheduling stream by inserting flight
records chronologically into the PostgreSQL Source database.
Debezium CDC intercepts these INSERTs via PostgreSQL Logical WAL replication
and automatically streams them into Apache Kafka.
"""

import os
import sys
import time
import argparse
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

# Default connection parameters
DB_HOST = os.getenv("POSTGRES_SOURCE_HOST", "localhost")
DB_PORT = int(os.getenv("POSTGRES_SOURCE_PORT", 5432))
DB_USER = os.getenv("POSTGRES_SOURCE_USER", "postgres")
DB_PASS = os.getenv("POSTGRES_SOURCE_PASSWORD", "postgres")
DB_NAME = os.getenv("POSTGRES_SOURCE_DB", "flightdb")

STREAM_FILE = os.path.join(os.path.dirname(__file__), "..", "data", "streaming", "flights_streaming.csv")

def connect_db(retries=5, delay=3):
    """Establishes connection to PostgreSQL Source with retry mechanism."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                port=DB_PORT,
                user=DB_USER,
                password=DB_PASS,
                dbname=DB_NAME
            )
            return conn
        except psycopg2.OperationalError as e:
            print(f"[WARN] Connection attempt {attempt}/{retries} failed: {e}. Retrying in {delay}s...")
            time.sleep(delay)
    raise ConnectionError(f"Could not connect to PostgreSQL Source at {DB_HOST}:{DB_PORT}/{DB_NAME}")

def simulate_departures(csv_path, delay=0.2, limit=None):
    """Reads flights CSV and inserts them row by row into PostgreSQL."""
    if not os.path.exists(csv_path):
        print(f"[ERROR] Stream file not found: {csv_path}")
        print("Please run 'python ingestion/download_flights_data.py' first.")
        sys.exit(1)

    df = pd.read_csv(csv_path)
    if limit:
        df = df.head(limit)

    print("=" * 70)
    print("FlightFlow Intelligence — Live Flight Departures Simulator")
    print(f"Target DB: postgresql://{DB_USER}@{DB_HOST}:{DB_PORT}/{DB_NAME}")
    print(f"Simulating: {len(df)} flight departures (Speed: {delay}s per flight)")
    print("Debezium CDC will capture WAL transactions into Kafka...")
    print("=" * 70)

    conn = connect_db()
    cursor = conn.cursor()

    insert_query = """
        INSERT INTO public.flight_departures (
            flight_id, year, month, day, day_of_week, airline, flight_number,
            origin_airport, destination_airport, scheduled_departure, distance,
            scheduled_time, arrival_delay, is_delayed
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (flight_id) DO UPDATE SET
            arrival_delay = EXCLUDED.arrival_delay,
            is_delayed = EXCLUDED.is_delayed;
    """

    count = 0
    delayed_count = 0

    try:
        for idx, row in df.iterrows():
            params = (
                str(row["flight_id"]),
                int(row["year"]),
                int(row["month"]),
                int(row["day"]),
                int(row["day_of_week"]),
                str(row["airline"]),
                int(row["flight_number"]),
                str(row["origin_airport"]),
                str(row["destination_airport"]),
                int(row["scheduled_departure"]),
                float(row["distance"]),
                float(row["scheduled_time"]),
                float(row["arrival_delay"]),
                int(row["is_delayed"])
            )
            
            cursor.execute(insert_query, params)
            conn.commit()
            
            count += 1
            if row["is_delayed"] == 1:
                delayed_count += 1
                status_str = f"\033[91m[RETARD CRITIQUE +{row['arrival_delay']:.0f}min]\033[0m"
            else:
                status_str = f"\033[92m[À L'HEURE {row['arrival_delay']:+.0f}min]\033[0m"

            dep_hh = int(row["scheduled_departure"]) // 100
            dep_mm = int(row["scheduled_departure"]) % 100
            
            print(f"[{count:04d}/{len(df)}] Dep: {dep_hh:02d}h{dep_mm:02d} | "
                  f"Vol #{row['airline']}{row['flight_number']:<4} | "
                  f"{row['origin_airport']} -> {row['destination_airport']} "
                  f"({row['distance']:4.0f} mi) {status_str} -> WAL Committed!")
            
            if delay > 0:
                time.sleep(delay)

    except KeyboardInterrupt:
        print("\n[INFO] Simulation paused by user.")
    finally:
        cursor.close()
        conn.close()
        print("=" * 70)
        print(f"Summary: {count} flights dispatched | {delayed_count} delayed ({(delayed_count/max(count,1)*100):.1f}%)")
        print("=" * 70)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulate live flight departures to PostgreSQL for CDC")
    parser.add_argument("--file", type=str, default=STREAM_FILE, help="Path to streaming flights CSV")
    parser.add_argument("--delay", type=float, default=0.2, help="Delay in seconds between flight insertions")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of flights to simulate")
    args = parser.parse_args()

    simulate_departures(args.file, delay=args.delay, limit=args.limit)
