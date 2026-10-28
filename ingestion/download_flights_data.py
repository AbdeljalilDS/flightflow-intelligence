#!/usr/bin/env python
"""FlightFlow Intelligence - Generation des donnees synthetiques (schema BTS).

Genere quatre fichiers reproductibles (graines fixes) :
  - data/raw/airlines.csv               : referentiel 14 compagnies
  - data/raw/airports.csv               : referentiel 20 aeroports avec GPS
  - data/raw/flights_historical.csv     : 100 000 vols (voie froide / HDFS / ML)
  - data/streaming/flights_streaming.csv: 5 000 vols tries par date/heure (voie chaude)

La cible (is_delayed) est construite a partir de arrival_delay >= 15 minutes
(seuil FAA/BTS). Les effets realistes (heure de pointe, jour de la semaine,
saison) sont appliques pour obtenir un taux de retard d'environ 20%.
"""
from __future__ import annotations

import argparse
import math
import random
from pathlib import Path

import numpy as np
import pandas as pd

# ============================ Graines fixes ============================
SEED = 42
random.seed(SEED)
np.random.seed(SEED)

# ============================ Referentiels ============================
AIRLINES = [
    ("AA", "American Airlines"),
    ("AS", "Alaska Airlines"),
    ("B6", "JetBlue Airways"),
    ("DL", "Delta Air Lines"),
    ("F9", "Frontier Airlines"),
    ("G4", "Allegiant Air"),
    ("HA", "Hawaiian Airlines"),
    ("NK", "Spirit Airlines"),
    ("SY", "Sun Country Airlines"),
    ("UA", "United Airlines"),
    ("WN", "Southwest Airlines"),
    ("YV", "Mesa Airlines"),
    ("OH", "PSA Airlines"),
    ("MQ", "Envoy Air"),
]

# (IATA, Ville, Lat, Lon) - coordonnees GPS reelles approximatives
AIRPORTS = [
    ("ATL", "Atlanta",          33.6407,  -84.4277),
    ("LAX", "Los Angeles",      33.9416, -118.4085),
    ("ORD", "Chicago",          41.9742,  -87.9073),
    ("DFW", "Dallas",           32.8998,  -97.0403),
    ("DEN", "Denver",           39.8561, -104.6737),
    ("JFK", "New York",         40.6413,  -73.7781),
    ("SFO", "San Francisco",    37.6213, -122.3790),
    ("SEA", "Seattle",          47.4502, -122.3088),
    ("LAS", "Las Vegas",        36.0840, -115.1537),
    ("MCO", "Orlando",          28.4312,  -81.3081),
    ("MIA", "Miami",            25.7959,  -80.2870),
    ("CLT", "Charlotte",        35.2144,  -80.9473),
    ("PHX", "Phoenix",          33.4343, -112.0116),
    ("IAH", "Houston",          29.9902,  -95.3368),
    ("EWR", "Newark",           40.6895,  -74.1745),
    ("MSP", "Minneapolis",      44.8848,  -93.2223),
    ("BOS", "Boston",           42.3656,  -71.0096),
    ("DTW", "Detroit",          42.2124,  -83.3534),
    ("FLL", "Fort Lauderdale",  26.0742,  -80.1506),
    ("LGA", "New York LaGuardia", 40.7769, -73.8740),
]

# Mois saisonniers (0 = janvier) avec un surcroit de retards
PEAK_MONTHS = {7, 8, 12, 1}      # aout, juillet, decembre, janvier (0-index)
PEAK_DAYS = {5, 7}                # vendredi, dimanche (0-index, lundi=0)


# ============================ Fonctions utilitaires ============================
def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distance en miles entre deux points GPS (formule haversine)."""
    r = 3958.8  # rayon Terre en miles
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def sample_departure_hhmm() -> int:
    """Echantillonne une heure de depart HHMM avec plus de vols en journee."""
    # distribution biaisee vers 6h-22h, pic 7h-9h et 16h-19h
    h = int(np.clip(np.random.normal(14, 4), 0, 23))
    m = int(np.random.choice([0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55]))
    return h * 100 + m


def sample_arrival_delay(month0: int, day_of_week0: int, dep_hhmm: int,
                         distance_mi: float) -> float:
    """Genere un retard a l'arrivee (minutes) avec effets realistes."""
    base = -5.0  # legerement en avance en moyenne

    # effet heure : soir -> plus de retard
    hour = dep_hhmm // 100
    if hour >= 17:
        base += 10.0
    elif hour >= 12:
        base += 3.0

    # effet jour de la semaine (vendredi et dimanche)
    if day_of_week0 in PEAK_DAYS:
        base += 4.0

    # effet saisonnier
    if month0 in PEAK_MONTHS:
        base += 5.0

    # effet distance (long-courrier -> plus de variabilite)
    base += distance_mi / 1500.0

    # bruit lognormal (retards longs rares mais possibles)
    noise = np.random.lognormal(mean=0.0, sigma=0.9)
    delay = base + noise * 6.0
    return float(delay)


# ============================ Generation ============================
def generate_airlines(out_dir: Path) -> None:
    df = pd.DataFrame(AIRLINES, columns=["iata_code", "airline_name"])
    df.to_csv(out_dir / "airlines.csv", index=False)
    print(f"  airlines.csv              : {len(df):>6d} lignes")


def generate_airports(out_dir: Path) -> None:
    df = pd.DataFrame(AIRPORTS, columns=["iata_code", "city", "latitude", "longitude"])
    df.to_csv(out_dir / "airports.csv", index=False)
    print(f"  airports.csv              : {len(df):>6d} lignes")


def generate_flights(n_rows: int, out_dir: Path, fname: str,
                     with_delay: bool = True) -> pd.DataFrame:
    """Genere n_rows vols conformes au schema BTS."""
    rng = np.random.default_rng(SEED)

    airlines_iata = [a for a, _ in AIRLINES]
    airport_codes = [a for a, *_ in AIRPORTS]
    airport_index = {code: (lat, lon) for code, _, lat, lon in AIRPORTS}

    rows = []
    for i in range(n_rows):
        # date : annee 2024, mois et jour uniformes
        month0 = int(rng.integers(0, 12))          # 0-11
        day = int(rng.integers(1, 29))              # securise pour fevrier
        year = 2024
        # day_of_week ISO : lundi=1 ... dimanche=7
        dow = pd.Timestamp(year=year, month=month0 + 1, day=day).dayofweek  # 0=lundi
        day_of_week = dow + 1

        airline = airlines_iata[int(rng.integers(0, len(airlines_iata)))]
        flight_number = int(rng.integers(100, 9999))

        origin, destination = rng.choice(airport_codes, size=2, replace=False)
        lat_o, lon_o = airport_index[origin]
        lat_d, lon_d = airport_index[destination]
        distance = haversine_miles(lat_o, lon_o, lat_d, lon_d)
        distance = max(distance, 50.0)  # securite

        # duree programmee : 8 miles/min (~480 mph) + 30 min de taxi
        scheduled_time = distance / 8.0 + 30.0

        dep_hhmm = sample_departure_hhmm()

        if with_delay:
            arr_delay = sample_arrival_delay(month0, dow, dep_hhmm, distance)
            is_delayed = 1 if arr_delay >= 15.0 else 0
        else:
            arr_delay = np.nan
            is_delayed = np.nan

        flight_id = f"FL_{year:04d}{month0 + 1:02d}{day:02d}_{airline}{flight_number:04d}_{origin}_{destination}"

        rows.append({
            "flight_id": flight_id,
            "year": year,
            "month": month0 + 1,
            "day": day,
            "day_of_week": day_of_week,
            "airline": airline,
            "flight_number": flight_number,
            "origin_airport": origin,
            "destination_airport": destination,
            "scheduled_departure": dep_hhmm,
            "distance": round(distance, 2),
            "scheduled_time": round(scheduled_time, 2),
            "arrival_delay": round(arr_delay, 2) if with_delay else "",
            "is_delayed": int(is_delayed) if with_delay else "",
        })

    df = pd.DataFrame(rows)

    # Tri chronologique (annee, mois, jour, heure de depart)
    df = df.sort_values(["year", "month", "day", "scheduled_departure"]).reset_index(drop=True)
    df.to_csv(out_dir / fname, index=False)
    print(f"  {fname:<26s}: {len(df):>6d} lignes  (taux de retard = "
          f"{df['is_delayed'].mean():.2%})" if with_delay
          else f"  {fname:<26s}: {len(df):>6d} lignes")
    return df


# ============================ Entree ============================
def main() -> None:
    parser = argparse.ArgumentParser(
        description="FlightFlow - generation de donnees synthetiques (schema BTS)")
    parser.add_argument("--batch-size", type=int, default=100_000,
                        help="Nombre de vols historique (voie froide). Defaut: 100000")
    parser.add_argument("--stream-size", type=int, default=5_000,
                        help="Nombre de vols streaming (voie chaude). Defaut: 5000")
    parser.add_argument("--out-root", type=str, default="data",
                        help="Racine des dossiers de sortie. Defaut: data")
    args = parser.parse_args()

    root = Path(args.out_root)
    raw_dir = root / "raw"
    stream_dir = root / "streaming"
    raw_dir.mkdir(parents=True, exist_ok=True)
    stream_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 72)
    print("  FlightFlow Intelligence - generation des donnees synthetiques")
    print("=" * 72)
    print(f"  Dossier batch     : {raw_dir.resolve()}")
    print(f"  Dossier streaming : {stream_dir.resolve()}")
    print("-" * 72)

    generate_airlines(raw_dir)
    generate_airports(raw_dir)
    generate_flights(args.batch_size,  raw_dir,    "flights_historical.csv")
    generate_flights(args.stream_size, stream_dir, "flights_streaming.csv")

    print("-" * 72)
    print("  Generation terminee avec succes.")
    print("=" * 72)


if __name__ == "__main__":
    main()