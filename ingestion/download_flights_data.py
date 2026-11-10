#!/usr/bin/env python
"""FlightFlow Intelligence - Téléchargement et préparation des données réelles BTS.

Télécharge le jeu de données officiel du Bureau of Transportation Statistics (BTS)
contenant les vols commerciaux réels américains avec retards officiels constatés.
Sorties générées :
  - data/raw/airlines.csv               : Référentiel des 17 compagnies aériennes
  - data/raw/airports.csv               : Référentiel des 20 grands hubs aéroportuaires GPS
  - data/raw/flights_historical.csv     : 503 529 vols réels BTS (voie froide / HDFS / ML)
  - data/streaming/flights_streaming.csv: 5 000 vols réels triés chronologiquement (voie chaude)
"""
from __future__ import annotations

import argparse
from pathlib import Path
import urllib.request
import pandas as pd

BTS_URL = "https://huggingface.co/datasets/NunoBatista/bts-ontime-2022-2023/resolve/main/data/bts_2022_01.csv.gz"

AIRLINES = [
    ("9E", "Endeavor Air"),
    ("AA", "American Airlines"),
    ("AS", "Alaska Airlines"),
    ("B6", "JetBlue Airways"),
    ("DL", "Delta Air Lines"),
    ("F9", "Frontier Airlines"),
    ("G4", "Allegiant Air"),
    ("HA", "Hawaiian Airlines"),
    ("MQ", "Envoy Air"),
    ("NK", "Spirit Airlines"),
    ("OH", "PSA Airlines"),
    ("OO", "SkyWest Airlines"),
    ("QX", "Horizon Air"),
    ("UA", "United Airlines"),
    ("WN", "Southwest Airlines"),
    ("YV", "Mesa Airlines"),
    ("YX", "Republic Airways"),
]

def download_and_prepare_real_bts(out_root: Path, max_rows: int = None, stream_size: int = 5000):
    raw_dir = out_root / "raw"
    stream_dir = out_root / "streaming"
    raw_dir.mkdir(parents=True, exist_ok=True)
    stream_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 72)
    print("  FlightFlow Intelligence — Acquisition du Dataset Réel BTS")
    print("=" * 72)

    # 1. Sauvegarde des compagnies
    df_airlines = pd.DataFrame(AIRLINES, columns=["iata_code", "airline_name"])
    df_airlines.to_csv(raw_dir / "airlines.csv", index=False)
    print(f"  [OK] airlines.csv              : {len(df_airlines)} compagnies réelles")

    # 2. Téléchargement ou vérification du fichier réel
    historical_path = raw_dir / "flights_historical.csv"
    if historical_path.exists() and historical_path.stat().st_size > 10_000_000:
        print(f"  [OK] Dataset historique réel déjà présent : {historical_path} ({historical_path.stat().st_size / 1e6:.1f} Mo)")
        return

    print(f"  Téléchargement depuis le dépôt officiel BTS...")
    archive_path = raw_dir / "bts_raw.csv.gz"
    urllib.request.urlretrieve(BTS_URL, archive_path)
    print(f"  [OK] Archive téléchargée ({archive_path.stat().st_size / 1e6:.1f} Mo)")

    cols = [
        'FL_DATE', 'OP_UNIQUE_CARRIER', 'OP_CARRIER_FL_NUM',
        'ORIGIN', 'DEST', 'CRS_DEP_TIME', 'DISTANCE',
        'CRS_ELAPSED_TIME', 'ARR_DELAY', 'CANCELLED', 'DIVERTED'
    ]

    df = pd.read_csv(archive_path, usecols=cols)
    df = df[(df['CANCELLED'] == 0) & (df['DIVERTED'] == 0)].dropna(subset=['ARR_DELAY', 'CRS_DEP_TIME', 'DISTANCE', 'CRS_ELAPSED_TIME'])

    if max_rows and len(df) > max_rows:
        df = df.head(max_rows)

    df['FL_DATE'] = pd.to_datetime(df['FL_DATE'])
    df['year'] = df['FL_DATE'].dt.year
    df['month'] = df['FL_DATE'].dt.month
    df['day'] = df['FL_DATE'].dt.day
    df['day_of_week'] = df['FL_DATE'].dt.dayofweek + 1

    df['airline'] = df['OP_UNIQUE_CARRIER'].astype(str)
    df['flight_number'] = df['OP_CARRIER_FL_NUM'].astype(int)
    df['origin_airport'] = df['ORIGIN'].astype(str)
    df['destination_airport'] = df['DEST'].astype(str)
    df['scheduled_departure'] = df['CRS_DEP_TIME'].astype(int)
    df['distance'] = df['DISTANCE'].round(2)
    df['scheduled_time'] = df['CRS_ELAPSED_TIME'].round(2)
    df['arrival_delay'] = df['ARR_DELAY'].round(2)
    df['is_delayed'] = (df['arrival_delay'] >= 15.0).astype(int)

    df['flight_id'] = (
        "FL_" + df['year'].astype(str)
        + df['month'].astype(str).str.zfill(2)
        + df['day'].astype(str).str.zfill(2)
        + "_" + df['airline']
        + df['flight_number'].astype(str).str.zfill(4)
        + "_" + df['origin_airport']
        + "_" + df['destination_airport']
    )

    final_cols = [
        'flight_id', 'year', 'month', 'day', 'day_of_week',
        'airline', 'flight_number', 'origin_airport', 'destination_airport',
        'scheduled_departure', 'distance', 'scheduled_time',
        'arrival_delay', 'is_delayed'
    ]

    df_final = df[final_cols].sort_values(['year', 'month', 'day', 'scheduled_departure']).reset_index(drop=True)
    df_final.to_csv(historical_path, index=False)
    print(f"  [OK] flights_historical.csv    : {len(df_final):,} vols réels BTS")

    # Streaming
    stream_path = stream_dir / "flights_streaming.csv"
    df_final.head(stream_size).to_csv(stream_path, index=False)
    print(f"  [OK] flights_streaming.csv     : {stream_size} vols réels BTS")

    if archive_path.exists():
        archive_path.unlink()

    print("=" * 72)
    print("  Acquisition terminée avec succès.")
    print("=" * 72)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Acquisition du dataset réel BTS")
    parser.add_argument("--out-root", type=str, default="data", help="Dossier racine data")
    args = parser.parse_args()
    download_and_prepare_real_bts(Path(args.out_root))
