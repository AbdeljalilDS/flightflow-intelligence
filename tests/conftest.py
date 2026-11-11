"""
Fixtures pytest partagées pour FlightFlow Intelligence.
SparkSession locale + DataFrames synthétiques reproductibles.
"""
import sys
import math
import pytest

# Rend les modules du projet importables depuis n'importe quel CWD
sys.path.insert(0, str(__import__("pathlib").Path(__file__).parent.parent))

TWO_PI = 2.0 * math.pi


# ---------------------------------------------------------------------------
# SparkSession locale (réutilisée pour toute la session de test)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    """
    Session Spark locale avec 2 threads.
    scope='session' : une seule instance pour tous les tests → beaucoup plus rapide.
    """
    try:
        from pyspark.sql import SparkSession
        session = (
            SparkSession.builder
            .master("local[2]")
            .appName("FlightFlow-Tests")
            .config("spark.driver.memory", "512m")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.adaptive.enabled", "false")
            .getOrCreate()
        )
        session.sparkContext.setLogLevel("ERROR")
        yield session
        session.stop()
    except ImportError:
        pytest.skip("PySpark non disponible dans cet environnement.")


# ---------------------------------------------------------------------------
# DataFrames synthétiques
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def sample_flight_df(spark):
    """
    DataFrame Spark de 60 vols synthétiques couvrant les jours 1-30.
    Colonnes : toutes celles attendues par train_spark_ml.py.
    """
    from pyspark.sql.types import (
        StructType, StructField, IntegerType, DoubleType, StringType,
    )

    schema = StructType([
        StructField("day",                  IntegerType(), False),
        StructField("day_of_week",          IntegerType(), False),
        StructField("month",                IntegerType(), False),
        StructField("airline",              StringType(),  False),
        StructField("origin_airport",       StringType(),  False),
        StructField("destination_airport",  StringType(),  False),
        StructField("scheduled_departure",  IntegerType(), False),
        StructField("distance",             DoubleType(),  False),
        StructField("scheduled_time",       DoubleType(),  False),
        StructField("is_delayed",           IntegerType(), False),
    ])

    airlines  = ["AA", "DL", "UA", "WN", "AS", "B6"]
    airports  = ["ATL", "ORD", "LAX", "DFW", "JFK", "SFO"]

    rows = []
    for i in range(60):
        day         = (i % 30) + 1
        day_of_week = (i % 7) + 1
        month       = 6
        dep_hhmm    = 800 + (i % 16) * 100   # 0800 → 2300
        rows.append((
            day, day_of_week, month,
            airlines[i % len(airlines)],
            airports[i % len(airports)],
            airports[(i + 1) % len(airports)],
            dep_hhmm,
            float(500 + i * 30),   # distance 500-2270 miles
            float(90 + i * 2),     # scheduled_time 90-208 min
            int(i % 3 == 0),       # ~33% delayed
        ))

    return spark.createDataFrame(rows, schema)


@pytest.fixture(scope="session")
def sample_train_df(sample_flight_df):
    """Jours 1-24 (training set)."""
    from pyspark.sql.functions import col
    return sample_flight_df.filter(col("day") <= 24)


@pytest.fixture(scope="session")
def sample_test_df(sample_flight_df):
    """Jours 25-30 (test set)."""
    from pyspark.sql.functions import col
    return sample_flight_df.filter(col("day") > 24)


@pytest.fixture(scope="session")
def sample_pandas_df():
    """
    DataFrame pandas synthétique pour les tests EDA (sans Spark).
    Mimique le dataset BTS réel.
    """
    import numpy as np
    import pandas as pd

    rng = np.random.default_rng(42)
    n   = 300

    df = pd.DataFrame({
        "DAY_OF_MONTH":    rng.integers(1, 29, n),
        "DAY_OF_WEEK":     rng.integers(1, 8, n),
        "MONTH":           rng.integers(1, 13, n),
        "UNIQUE_CARRIER":  rng.choice(["AA", "DL", "UA", "WN"], n),
        "ORIGIN":          rng.choice(["ATL", "ORD", "LAX", "JFK"], n),
        "DEST":            rng.choice(["ATL", "ORD", "LAX", "JFK"], n),
        "CRS_DEP_TIME":    rng.integers(600, 2300, n),
        "TAXI_OUT":        rng.uniform(5, 60, n),
        "DISTANCE":        rng.uniform(200, 2500, n),
        "CRS_ELAPSED_TIME":rng.uniform(60, 360, n),
        "IS_DELAY":        rng.choice([0, 1], n, p=[0.65, 0.35]),
    })
    return df
