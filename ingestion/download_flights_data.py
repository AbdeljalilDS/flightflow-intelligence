#!/usr/bin/env python
"""FlightFlow Intelligence - Téléchargement et préparation des données réelles BTS.

Télécharge le jeu de données officiel du Bureau of Transportation Statistics (BTS)
contenant les vols commerciaux réels américains avec retards officiels constatés.
Sorties générées :
  - data/raw/airlines.csv               : Référentiel des 17 compagnies aériennes
  - data/raw/airports.csv               : Référentiel des 20 grands hubs aéroportuaires GPS
  - data/raw/flights_historical.csv     : Vols réels BTS (taille controlee par --batch-size)
  - data/streaming/flights_streaming.csv: Vols triés chronologiquement (taille --stream-size)

FIX : Ajout des arguments --batch-size et --stream-size mentionnes dans le README.
      Ajout de la verification d'integrite du telechargement (taille minimale).
      Telechargement avec timeout et affichage de la progression.
"""
from __future__ import annotations

import argparse
import hashlib
import sys
import urllib.request
from pathlib import Path

import pandas as pd

BTS_URL = (
    "https://huggingface.co/datasets/NunoBatista/bts-ontime-2022-2023"
    "/resolve/main/data/bts_2022_01.csv.gz"
)

# Taille minimale attendue pour le fichier archive (~30 Mo compresse)
BTS_MIN_SIZE_BYTES = 10_000_000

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

AIRPORTS = [
    ("ATL", "Hartsfield-Jackson Atlanta International Airport", "Atlanta", "GA", 33.6404, -84.4269),
    ("ORD", "O'Hare International Airport", "Chicago", "IL", 41.9742, -87.9073),
    ("DFW", "Dallas/Fort Worth International Airport", "Dallas-Fort Worth", "TX", 32.8998, -97.0403),
    ("DEN", "Denver International Airport", "Denver", "CO", 39.8561, -104.6737),
    ("JFK", "John F. Kennedy International Airport", "New York", "NY", 40.6413, -73.7781),
    ("SFO", "San Francisco International Airport", "San Francisco", "CA", 37.6213, -122.379),
    ("LAX", "Los Angeles International Airport", "Los Angeles", "CA", 33.9416, -118.4085),
    ("CLT", "Charlotte Douglas International Airport", "Charlotte", "NC", 35.2144, -80.9473),
    ("LAS", "McCarran International Airport", "Las Vegas", "NV", 36.084, -115.1537),
    ("PHX", "Phoenix Sky Harbor International Airport", "Phoenix", "AZ", 33.4352, -112.0101),
    ("MIA", "Miami International Airport", "Miami", "FL", 25.7959, -80.287),
    ("SEA", "Seattle-Tacoma International Airport", "Seattle", "WA", 47.4502, -122.3088),
    ("BOS", "Gen. Edward Lawrence Logan International Airport", "Boston", "MA", 42.3656, -71.0096),
    ("EWR", "Newark Liberty International Airport", "Newark", "NJ", 40.6895, -74.1745),
    ("MSP", "Minneapolis-Saint Paul International Airport", "Minneapolis", "MN", 44.8848, -93.2223),
    ("DTW", "Detroit Metropolitan Airport", "Detroit", "MI", 42.2162, -83.3554),
    ("PHL", "Philadelphia International Airport", "Philadelphia", "PA", 39.8729, -75.2437),
    ("LGA", "LaGuardia Airport", "New York", "NY", 40.7769, -73.874),
    ("BWI", "Baltimore/Washington International Airport", "Baltimore", "MD", 39.1774, -76.6684),
    ("SLC", "Salt Lake City International Airport", "Salt Lake City", "UT", 40.7899, -111.9791),
]


def _progress_hook(block_count: int, block_size: int, total_size: int) -> None:
    """Affiche la progression du telechargement."""
    if total_size <= 0:
        return
    downloaded = min(block_count * block_size, total_size)
    pct = downloaded / total_size * 100
    bar  = "#" * int(pct // 5)
    print(f"\r  Progression : [{bar:<20s}] {pct:5.1f}%  ({downloaded / 1e6:.1f}/{total_size / 1e6:.1f} Mo)",
          end="", flush=True)
    if downloaded >= total_size:
        print()


def download_and_prepare_real_bts(
    out_root: Path,
    batch_size: int | None = None,
    stream_size: int = 5_000,
) -> None:
    """
    Telecharge et prepare les donnees BTS.

    Args:
        out_root:    Dossier racine de sortie (ex: Path("data")).
        batch_size:  Nombre max de vols dans le fichier historique (None = tous).
        stream_size: Nombre de vols dans le fichier streaming (defaut: 5000).
    """
    raw_dir    = out_root / "raw"
    stream_dir = out_root / "streaming"
    raw_dir.mkdir(parents=True, exist_ok=True)
    stream_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 72)
    print("  FlightFlow Intelligence — Acquisition du Dataset Reel BTS")
    print("=" * 72)
    print(f"  batch_size  : {batch_size if batch_size else 'tous les vols'}")
    print(f"  stream_size : {stream_size} vols")
    print("=" * 72)

    # 1. Referentiel des compagnies
    df_airlines = pd.DataFrame(AIRLINES, columns=["iata_code", "airline_name"])
    df_airlines.to_csv(raw_dir / "airlines.csv", index=False)
    print(f"  [OK] airlines.csv              : {len(df_airlines)} compagnies reelles")

    # 2. Referentiel des aeroports (GPS)
    df_airports = pd.DataFrame(
        AIRPORTS, columns=["IATA_CODE", "AIRPORT", "CITY", "STATE", "LATITUDE", "LONGITUDE"]
    )
    df_airports.to_csv(raw_dir / "airports.csv", index=False)
    print(f"  [OK] airports.csv              : {len(df_airports)} hubs aéroportuaires GPS")

    # 3. Telechargement ou verification du fichier historique
    historical_path = raw_dir / "flights_historical.csv"
    if historical_path.exists() and historical_path.stat().st_size > 1_000_000:
        print(
            f"  [OK] Dataset historique deja present : {historical_path} "
            f"({historical_path.stat().st_size / 1e6:.1f} Mo)"
        )
        # Mise a jour du fichier streaming si la taille a change
        _write_streaming(historical_path, stream_dir / "flights_streaming.csv", stream_size)
        return

    print(f"  Telechargement depuis le depot officiel BTS (HuggingFace)...")
    archive_path = raw_dir / "bts_raw.csv.gz"

    try:
        urllib.request.urlretrieve(BTS_URL, archive_path, reporthook=_progress_hook)
    except Exception as exc:
        print(f"\n  [ERREUR] Telechargement echoue : {exc}", file=sys.stderr)
        if archive_path.exists():
            archive_path.unlink()
        sys.exit(1)

    # Verification d'integrite basique (taille minimale)
    actual_size = archive_path.stat().st_size
    if actual_size < BTS_MIN_SIZE_BYTES:
        print(
            f"\n  [ERREUR] Archive suspecte ({actual_size / 1e6:.1f} Mo < {BTS_MIN_SIZE_BYTES / 1e6:.0f} Mo min). "
            f"Telechargement corrompu.",
            file=sys.stderr,
        )
        archive_path.unlink()
        sys.exit(1)

    print(f"  [OK] Archive telechargee : {actual_size / 1e6:.1f} Mo")

    # 4. Lecture et transformation
    cols = [
        "FL_DATE", "OP_UNIQUE_CARRIER", "OP_CARRIER_FL_NUM",
        "ORIGIN", "DEST", "CRS_DEP_TIME", "DISTANCE",
        "CRS_ELAPSED_TIME", "ARR_DELAY", "CANCELLED", "DIVERTED",
    ]

    print("  Lecture et transformation des donnees BTS...")
    df = pd.read_csv(archive_path, usecols=cols)
    df = (
        df[(df["CANCELLED"] == 0) & (df["DIVERTED"] == 0)]
        .dropna(subset=["ARR_DELAY", "CRS_DEP_TIME", "DISTANCE", "CRS_ELAPSED_TIME"])
    )

    if batch_size and len(df) > batch_size:
        df = df.head(batch_size)

    df["FL_DATE"]     = pd.to_datetime(df["FL_DATE"])
    df["year"]        = df["FL_DATE"].dt.year
    df["month"]       = df["FL_DATE"].dt.month
    df["day"]         = df["FL_DATE"].dt.day
    df["day_of_week"] = df["FL_DATE"].dt.dayofweek + 1

    df["airline"]             = df["OP_UNIQUE_CARRIER"].astype(str)
    df["flight_number"]       = df["OP_CARRIER_FL_NUM"].astype(int)
    df["origin_airport"]      = df["ORIGIN"].astype(str)
    df["destination_airport"] = df["DEST"].astype(str)
    df["scheduled_departure"] = df["CRS_DEP_TIME"].astype(int)
    df["distance"]            = df["DISTANCE"].round(2)
    df["scheduled_time"]      = df["CRS_ELAPSED_TIME"].round(2)
    df["arrival_delay"]       = df["ARR_DELAY"].round(2)
    df["is_delayed"]          = (df["arrival_delay"] >= 15.0).astype(int)

    df["flight_id"] = (
        "FL_"
        + df["year"].astype(str)
        + df["month"].astype(str).str.zfill(2)
        + df["day"].astype(str).str.zfill(2)
        + "_" + df["airline"]
        + df["flight_number"].astype(str).str.zfill(4)
        + "_" + df["origin_airport"]
        + "_" + df["destination_airport"]
    )

    final_cols = [
        "flight_id", "year", "month", "day", "day_of_week",
        "airline", "flight_number", "origin_airport", "destination_airport",
        "scheduled_departure", "distance", "scheduled_time",
        "arrival_delay", "is_delayed",
    ]
    df_final = (
        df[final_cols]
        .sort_values(["year", "month", "day", "scheduled_departure"])
        .reset_index(drop=True)
    )
    df_final.to_csv(historical_path, index=False)
    print(f"  [OK] flights_historical.csv    : {len(df_final):,} vols reels BTS")

    # 5. Fichier streaming
    _write_streaming(historical_path, stream_dir / "flights_streaming.csv", stream_size)

    # 6. Nettoyage de l'archive temporaire
    if archive_path.exists():
        archive_path.unlink()

    print("=" * 72)
    print("  Acquisition terminee avec succes.")
    print("=" * 72)


# Premier jour de la periode de TEST du modele (batch/train_spark_ml_v2.py :
# train = jours 1-20, validation = 21-24, test = 25-31). Le flux rejoue est pris
# dans cette periode : le modele n'a jamais vu ces vols a l'entrainement.
STREAM_FIRST_DAY = 25


def _write_streaming(historical_path: Path, stream_path: Path, stream_size: int) -> None:
    """Extrait N vols de la periode de test (jours >= 25), dans l'ordre chronologique."""
    df = pd.read_csv(historical_path)
    df = (df[df["day"] >= STREAM_FIRST_DAY]
          .sort_values(["year", "month", "day", "scheduled_departure"])
          .head(stream_size))
    df.to_csv(stream_path, index=False)
    print(f"  [OK] flights_streaming.csv     : {len(df)} vols reels BTS "
          f"(jours {df['day'].min()}-{df['day'].max()}, hors entrainement)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="FlightFlow Intelligence — Acquisition du dataset reel BTS"
    )
    parser.add_argument(
        "--out-root",
        type=str,
        default="data",
        help="Dossier racine de sortie (defaut: data)"
    )
    # FIX : Ces deux arguments etaient documentes dans le README mais absents du parser
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Nombre max de vols dans flights_historical.csv (defaut: tous)"
    )
    parser.add_argument(
        "--stream-size",
        type=int,
        default=5_000,
        help="Nombre de vols dans flights_streaming.csv (defaut: 5000)"
    )
    args = parser.parse_args()
    download_and_prepare_real_bts(
        Path(args.out_root),
        batch_size  = args.batch_size,
        stream_size = args.stream_size,
    )
