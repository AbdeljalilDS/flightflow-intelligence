#!/usr/bin/env python
"""FlightFlow Intelligence - Simulateur de departs (voie chaude).

Rejoue data/streaming/flights_streaming.csv dans PostgreSQL source,
ligne par ligne, trie par (annee, mois, jour, heure de depart).

Chaque INSERT est committe individuellement : Debezium capte ainsi
chaque mutation via le WAL logique (plugin pgoutput) et publie un
evenement dans Kafka sur le topic
  flight_cdc.public.flight_departures

ON CONFLICT (flight_id) DO NOTHING rend le rejeu idempotent : on peut
relancer le script sans creer de doublons.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from datetime import datetime
from pathlib import Path

try:
    import psycopg
except ImportError:
    print("ERREUR: psycopg non installe. Lancer: pip install -r ingestion/requirements.txt",
          file=sys.stderr)
    sys.exit(1)


DEFAULT_CSV = Path(__file__).resolve().parent.parent / "data" / "streaming" / "flights_streaming.csv"

INSERT_SQL = """
INSERT INTO public.flight_departures (
    flight_id, year, month, day, day_of_week,
    airline, flight_number,
    origin_airport, destination_airport,
    scheduled_departure, distance, scheduled_time,
    arrival_delay, is_delayed, created_at
) VALUES (
    %(flight_id)s, %(year)s, %(month)s, %(day)s, %(day_of_week)s,
    %(airline)s, %(flight_number)s,
    %(origin_airport)s, %(destination_airport)s,
    %(scheduled_departure)s, %(distance)s, %(scheduled_time)s,
    %(arrival_delay)s, %(is_delayed)s, %(created_at)s
)
ON CONFLICT (flight_id) DO NOTHING;
"""


def parse_row(row: dict) -> dict:
    """Convertit une ligne CSV en dict pret pour l'INSERT psycopg."""
    return {
        "flight_id": row["flight_id"],
        "year": int(row["year"]),
        "month": int(row["month"]),
        "day": int(row["day"]),
        "day_of_week": int(row["day_of_week"]),
        "airline": row["airline"],
        "flight_number": int(row["flight_number"]),
        "origin_airport": row["origin_airport"],
        "destination_airport": row["destination_airport"],
        "scheduled_departure": int(row["scheduled_departure"]),
        "distance": float(row["distance"]),
        "scheduled_time": float(row["scheduled_time"]),
        # arrival_delay peut etre vide si le vol est futur (mais notre CSV est complet)
        "arrival_delay": float(row["arrival_delay"]) if row["arrival_delay"] != "" else None,
        "is_delayed": int(row["is_delayed"]) if row["is_delayed"] != "" else None,
        "created_at": datetime.utcnow(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="FlightFlow - simulateur de departs (CDC -> Kafka)")
    parser.add_argument("--csv", type=str, default=str(DEFAULT_CSV),
                        help="Chemin du CSV streaming. Defaut: data/streaming/flights_streaming.csv")
    parser.add_argument("--delay", type=float, default=0.2,
                        help="Pause entre deux INSERT (secondes). Defaut: 0.2")
    parser.add_argument("--limit", type=int, default=0,
                        help="Limiter le nombre de vols rejoues (0 = tout). Defaut: 0")
    parser.add_argument("--host", default=os.environ.get("PGHOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PGPORT", "5435")))
    parser.add_argument("--dbname", default=os.environ.get("PGDATABASE", "flightdb"))
    parser.add_argument("--user", default=os.environ.get("PGUSER", "flight"))
    parser.add_argument("--password", default=os.environ.get("PGPASSWORD", "flight"))
    args = parser.parse_args()

    csv_path = Path(args.csv)
    if not csv_path.exists():
        print(f"ERREUR: CSV introuvable: {csv_path}", file=sys.stderr)
        sys.exit(1)

    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    print(f"[SIM] {len(rows):>6d} vols charges depuis {csv_path}")

    if args.limit > 0:
        rows = rows[: args.limit]
        print(f"[SIM] Limite demandee : {len(rows)} vols")

    conninfo = (
        f"host={args.host} port={args.port} dbname={args.dbname} "
        f"user={args.user} password={args.password}"
    )
    print(f"[SIM] Connexion a PostgreSQL : {args.host}:{args.port}/{args.dbname}")

    inserted = 0
    skipped = 0
    t0 = time.time()

    with psycopg.connect(conninfo, autocommit=False) as conn:
        with conn.cursor() as cur:
            for i, raw in enumerate(rows, start=1):
                data = parse_row(raw)
                cur.execute(INSERT_SQL, data)
                if cur.rowcount > 0:
                    inserted += 1
                else:
                    skipped += 1
                conn.commit()  # un commit par vol -> Debezium capte chaque mutation

                if i % 100 == 0 or i == len(rows):
                    elapsed = time.time() - t0
                    rate = i / elapsed if elapsed > 0 else 0.0
                    print(f"[SIM] {i:>6d}/{len(rows)} "
                          f"| inseres={inserted} | ignores={skipped} "
                          f"| {rate:5.1f} vols/s")

                if args.delay > 0 and i < len(rows):
                    time.sleep(args.delay)

    elapsed = time.time() - t0
    print("-" * 60)
    print(f"[SIM] Termine : {inserted} inseres, {skipped} ignores "
          f"en {elapsed:.1f} s ({inserted/elapsed:.1f} vols/s)")


if __name__ == "__main__":
    main()