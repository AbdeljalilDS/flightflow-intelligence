#!/usr/bin/env python3
"""
FlightFlow Intelligence — Analyse exploratoire des données (EDA) avec Spark SQL.

Lit l'historique des vols (Parquet HDFS par défaut, ou le CSV d'origine) et
calcule, avec Spark SQL, les statistiques qui documentent le jeu de données
avant la modélisation :

  1. Qualité      : volume, schéma, valeurs manquantes, doublons de flight_id,
                    valeurs hors domaine, cohérence de la cible avec arrival_delay.
  2. Distributions: statistiques descriptives et quantiles des variables
                    numériques, histogramme du retard à l'arrivée.
  3. Cible        : répartition is_delayed (déséquilibre des classes).
  4. Facteurs     : taux de retard par jour, jour de la semaine, heure prévue,
                    compagnie, aéroport d'origine, tranche de distance et de
                    durée prévue ; corrélations avec la cible.
  5. Découpage    : volumes et taux de retard des périodes entraînement
                    (jours 1-20), validation (21-24) et test (25-31), identiques
                    à batch/train_spark_ml_v2.py.

Les agrégats (quelques centaines de lignes) sont écrits dans un fichier JSON
(docs/eda/eda_stats.json par défaut) ; batch/eda_figures.py en tire les figures
du rapport. Le calcul lui-même reste distribué sur le cluster Spark.

Lancement sur le cluster (le dépôt est monté dans /opt/spark/project) :
  docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark/project/batch/eda_spark.py \
      --output /opt/spark/project/docs/eda/eda_stats.json

Lancement local sur le CSV (sans cluster) :
  python batch/eda_spark.py --source data/raw/flights_historical.csv --master local[2]
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import functions as F
except ImportError as exc:  # pragma: no cover - message d'aide uniquement
    print(
        f"[ERREUR] PySpark non disponible : {exc}\n"
        "Lancez ce script avec spark-submit depuis le conteneur spark-master.",
        file=sys.stderr,
    )
    sys.exit(1)

DEFAULT_SOURCE = "hdfs://hdfs-namenode:9000/data/raw/flights"
DEFAULT_OUTPUT = "docs/eda/eda_stats.json"

# Seuil FAA/BTS de la cible : retard à l'arrivée >= 15 minutes
DELAY_THRESHOLD_MIN = 15

# Découpage chronologique utilisé par l'entraînement (train_spark_ml_v2.py)
TRAIN_LAST_DAY = 20
VALID_LAST_DAY = 24

NUMERIC_COLS = ["distance", "scheduled_time", "scheduled_departure", "arrival_delay"]

# Variables connues avant le départ (seules autorisées comme variables explicatives)
PRE_DEPARTURE_FEATURES = [
    "airline", "origin_airport", "destination_airport", "month", "day_of_week",
    "scheduled_departure", "distance", "scheduled_time",
]
# Informations connues seulement après l'arrivée : exclues (fuite de la cible)
LEAKAGE_COLS = ["arrival_delay", "is_delayed"]


# ---------------------------------------------------------------------------
# Chargement
# ---------------------------------------------------------------------------

def create_spark(master: str | None) -> SparkSession:
    builder = (
        SparkSession.builder.appName("FlightFlow-EDA-SparkSQL")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "512m")
        .config("spark.executor.memory", "512m")
    )
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def load_flights(spark: SparkSession, source: str) -> DataFrame:
    """Charge l'historique : Parquet (HDFS) ou CSV selon l'extension."""
    if source.lower().endswith(".csv"):
        return spark.read.csv(source, header=True, inferSchema=True)
    return spark.read.parquet(source)


def _rows(df: DataFrame) -> list[dict]:
    """Convertit un petit DataFrame agrégé en liste de dictionnaires JSON."""
    out = []
    for r in df.collect():
        d = r.asDict()
        for k, v in d.items():
            if isinstance(v, float):
                d[k] = round(v, 4)
        out.append(d)
    return out


# ---------------------------------------------------------------------------
# Calculs Spark SQL
# ---------------------------------------------------------------------------

def quality_report(spark: SparkSession) -> dict:
    """Volume, valeurs manquantes, doublons, valeurs hors domaine, cohérence cible."""
    cols = spark.table("flights").columns
    null_expr = ", ".join(
        f"SUM(CASE WHEN `{c}` IS NULL THEN 1 ELSE 0 END) AS `{c}`" for c in cols
    )
    nulls = spark.sql(f"SELECT {null_expr} FROM flights").collect()[0].asDict()

    q = spark.sql(f"""
        SELECT
          COUNT(*)                                                    AS rows,
          COUNT(DISTINCT flight_id)                                   AS distinct_flight_id,
          COUNT(DISTINCT airline)                                     AS n_airlines,
          COUNT(DISTINCT origin_airport)                              AS n_origins,
          COUNT(DISTINCT destination_airport)                         AS n_destinations,
          COUNT(DISTINCT CONCAT(origin_airport, '-', destination_airport)) AS n_routes,
          MIN(make_date(year, month, day))                            AS first_date,
          MAX(make_date(year, month, day))                            AS last_date,
          SUM(CASE WHEN distance <= 0 THEN 1 ELSE 0 END)              AS bad_distance,
          SUM(CASE WHEN scheduled_time <= 0 THEN 1 ELSE 0 END)        AS bad_scheduled_time,
          SUM(CASE WHEN scheduled_departure < 0 OR scheduled_departure > 2359
                     OR scheduled_departure % 100 > 59 THEN 1 ELSE 0 END) AS bad_departure_hhmm,
          SUM(CASE WHEN day_of_week NOT BETWEEN 1 AND 7 THEN 1 ELSE 0 END) AS bad_day_of_week,
          SUM(CASE WHEN is_delayed <> CASE WHEN arrival_delay >= {DELAY_THRESHOLD_MIN}
                                           THEN 1 ELSE 0 END THEN 1 ELSE 0 END) AS target_inconsistent,
          SUM(CASE WHEN arrival_delay > 180 THEN 1 ELSE 0 END)        AS delay_over_3h,
          SUM(CASE WHEN arrival_delay < -60 THEN 1 ELSE 0 END)        AS early_over_1h
        FROM flights
    """).collect()[0].asDict()
    q["first_date"] = str(q["first_date"])
    q["last_date"] = str(q["last_date"])
    q["duplicate_flight_id"] = q["rows"] - q["distinct_flight_id"]
    q["columns"] = len(cols)
    q["schema"] = [
        {"name": f.name, "type": f.dataType.simpleString()}
        for f in spark.table("flights").schema.fields
    ]
    q["nulls"] = nulls
    return q


def numeric_summary(spark: SparkSession) -> list[dict]:
    """Statistiques descriptives et quantiles (percentile_approx) des variables numériques."""
    out = []
    for c in NUMERIC_COLS:
        r = spark.sql(f"""
            SELECT '{c}' AS variable,
                   MIN({c}) AS min, MAX({c}) AS max,
                   AVG({c}) AS mean, STDDEV({c}) AS std,
                   percentile_approx({c}, array(0.05, 0.25, 0.5, 0.75, 0.95), 10000) AS q
            FROM flights
        """).collect()[0].asDict()
        q = r.pop("q")
        r.update({"p05": q[0], "p25": q[1], "median": q[2], "p75": q[3], "p95": q[4]})
        out.append({k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()})
    return out


def target_distribution(spark: SparkSession) -> list[dict]:
    return _rows(spark.sql("""
        SELECT is_delayed, COUNT(*) AS flights,
               ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
        FROM flights GROUP BY is_delayed ORDER BY is_delayed
    """))


def delay_histogram(spark: SparkSession) -> list[dict]:
    """Histogramme du retard à l'arrivée, classes de 5 min bornées à [-60, 180]."""
    return _rows(spark.sql("""
        SELECT CAST(FLOOR(LEAST(GREATEST(arrival_delay, -60), 180) / 5) * 5 AS INT) AS bin_start,
               COUNT(*) AS flights
        FROM flights GROUP BY 1 ORDER BY 1
    """))


def rate_by(spark: SparkSession, key_expr: str, alias: str,
            min_flights: int = 0, order: str | None = None, limit: int | None = None,
            lower_bound: str | None = None) -> list[dict]:
    """Nombre de vols, taux de retard (%) et retard moyen par modalité.

    lower_bound : colonne numérique dont le minimum ordonne les tranches (distance...).
    """
    extra = f"MIN({lower_bound}) AS lower_bound," if lower_bound else ""
    sql = f"""
        SELECT {key_expr} AS {alias}, {extra}
               COUNT(*) AS flights,
               ROUND(100 * AVG(is_delayed), 2) AS delay_rate_pct,
               ROUND(AVG(arrival_delay), 2) AS avg_arrival_delay
        FROM flights GROUP BY {key_expr}
        HAVING COUNT(*) >= {min_flights}
        ORDER BY {order or alias}
    """
    if limit:
        sql += f" LIMIT {limit}"
    return _rows(spark.sql(sql))


def split_summary(spark: SparkSession) -> list[dict]:
    return _rows(spark.sql(f"""
        SELECT CASE WHEN day <= {TRAIN_LAST_DAY} THEN 'train'
                    WHEN day <= {VALID_LAST_DAY} THEN 'validation'
                    ELSE 'test' END AS split,
               MIN(day) AS first_day, MAX(day) AS last_day,
               COUNT(*) AS flights,
               ROUND(100 * AVG(is_delayed), 2) AS delay_rate_pct
        FROM flights GROUP BY 1 ORDER BY first_day
    """))


def correlations(df: DataFrame) -> dict:
    """Corrélation de Pearson entre variables numériques et avec la cible (Spark stat)."""
    cols = ["distance", "scheduled_time", "dep_hour", "day_of_week", "day", "is_delayed"]
    d = df.withColumn("dep_hour", (F.col("scheduled_departure") / 100).cast("int"))
    d = d.select(*[F.col(c).cast("double") for c in cols])
    matrix = [[round(d.stat.corr(a, b), 4) for b in cols] for a in cols]
    return {"columns": cols, "matrix": matrix}


def compute_eda(spark: SparkSession, df: DataFrame) -> dict:
    """Calcule l'ensemble des statistiques EDA ; retourne un dictionnaire sérialisable."""
    df.cache().createOrReplaceTempView("flights")
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "target_definition": f"is_delayed = 1 si arrival_delay >= {DELAY_THRESHOLD_MIN} min",
        "pre_departure_features": PRE_DEPARTURE_FEATURES,
        "excluded_leakage_columns": LEAKAGE_COLS,
        "quality": quality_report(spark),
        "numeric_summary": numeric_summary(spark),
        "target": target_distribution(spark),
        "arrival_delay_histogram": delay_histogram(spark),
        "by_day": rate_by(spark, "day", "day"),
        "by_day_of_week": rate_by(spark, "day_of_week", "day_of_week"),
        "by_dep_hour": rate_by(spark, "CAST(FLOOR(scheduled_departure / 100) AS INT)", "dep_hour"),
        "by_airline": rate_by(spark, "airline", "airline"),
        "by_origin_top15": rate_by(spark, "origin_airport", "origin_airport",
                                   order="flights DESC", limit=15),
        "by_distance_bin": rate_by(
            spark,
            "CASE WHEN distance < 250 THEN '0-249' WHEN distance < 500 THEN '250-499' "
            "WHEN distance < 1000 THEN '500-999' WHEN distance < 1500 THEN '1000-1499' "
            "WHEN distance < 2000 THEN '1500-1999' ELSE '2000+' END",
            "distance_bin", order="lower_bound", lower_bound="distance"),
        "by_scheduled_time_bin": rate_by(
            spark,
            "CASE WHEN scheduled_time < 60 THEN '<60' WHEN scheduled_time < 120 THEN '60-119' "
            "WHEN scheduled_time < 180 THEN '120-179' WHEN scheduled_time < 240 THEN '180-239' "
            "ELSE '240+' END",
            "scheduled_time_bin", order="lower_bound", lower_bound="scheduled_time"),
        "splits": split_summary(spark),
        "correlations": correlations(df),
    }


def print_summary(stats: dict) -> None:
    q = stats["quality"]
    print("=" * 70)
    print("FlightFlow — EDA Spark SQL")
    print("=" * 70)
    print(f"Vols : {q['rows']:,} | colonnes : {q['columns']} | période : "
          f"{q['first_date']} → {q['last_date']}")
    print(f"Compagnies {q['n_airlines']} | origines {q['n_origins']} | "
          f"destinations {q['n_destinations']} | routes {q['n_routes']}")
    print(f"Valeurs manquantes : {sum(q['nulls'].values())} | doublons flight_id : "
          f"{q['duplicate_flight_id']} | cible incohérente : {q['target_inconsistent']}")
    for t in stats["target"]:
        print(f"  is_delayed={t['is_delayed']} : {t['flights']:,} ({t['pct']} %)")
    for s in stats["splits"]:
        print(f"  {s['split']:<10} jours {s['first_day']}-{s['last_day']} : "
              f"{s['flights']:,} vols, {s['delay_rate_pct']} % de retards")


def main() -> None:
    parser = argparse.ArgumentParser(description="EDA Spark SQL de l'historique FlightFlow")
    parser.add_argument("--source", default=DEFAULT_SOURCE,
                        help="Parquet HDFS (défaut) ou chemin d'un fichier CSV")
    parser.add_argument("--output", default=DEFAULT_OUTPUT, help="Fichier JSON des agrégats")
    parser.add_argument("--master", default=None,
                        help="URL du master Spark (défaut : celle de spark-submit)")
    args = parser.parse_args()

    spark = create_spark(args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        df = load_flights(spark, args.source)
        stats = compute_eda(spark, df)
        stats["source"] = args.source
    finally:
        spark.stop()

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(stats, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print_summary(stats)
    print(f"[OK] Agrégats EDA écrits dans {out}")


if __name__ == "__main__":
    main()
