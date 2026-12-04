"""
Parite entrainement / inference (training-serving skew).

Importe les VRAIS modules batch/train_spark_ml_v2.py et streaming/predict_streaming.py
et verifie que :
  * les variables horaires calculees a l'inference sont identiques a celles de l'entrainement ;
  * la valeur de repli des taux historiques est la meme (compagnie / aeroport inconnus) ;
  * les niveaux de risque sont coherents avec la prediction binaire
    (MEDIUM ou HIGH  <=>  retard predit).
"""
import os
import sys

import pytest

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
for sub in ("", "batch", "streaming"):
    p = os.path.join(PROJECT_ROOT, sub)
    if p not in sys.path:
        sys.path.insert(0, p)

pytest.importorskip("pyspark", reason="pyspark not installed")

from pyspark.sql import functions as F  # noqa: E402

import train_spark_ml_v2 as train  # noqa: E402
import predict_streaming as stream  # noqa: E402

ROWS = [
    # flight_id, airline, origin, dest, sched_dep, distance, sched_time, month, day, dow
    ("F1", "UA", "ORD", "SFO", 5, 1846.0, 280.0, 1, 25, 2),
    ("F2", "OO", "DEN", "SLC", 1359, 391.0, 85.0, 1, 25, 2),
    ("F3", "YX", "EWR", "BOS", 1800, 200.0, 70.0, 1, 26, 3),
    ("F4", "ZZ", "XXX", "YYY", 2359, 900.0, 150.0, 1, 26, 3),   # inconnus
]
COLS = ["flight_id", "airline", "origin_airport", "destination_airport",
        "scheduled_departure", "distance", "scheduled_time", "month", "day", "day_of_week"]
MODEL_INPUTS = ["hour_sin", "hour_cos", "distance_x_evening",
                "airline_delay_rate", "origin_delay_rate"]


@pytest.fixture(scope="module")
def flights(spark):
    return spark.createDataFrame(ROWS, COLS)


@pytest.fixture(scope="module")
def rates(spark):
    airline = spark.createDataFrame([("UA", 0.25), ("OO", 0.18), ("YX", 0.15)],
                                    ["airline", "airline_delay_rate"])
    origin = spark.createDataFrame([("ORD", 0.30), ("DEN", 0.22), ("EWR", 0.27)],
                                   ["origin_airport", "origin_delay_rate"])
    return airline, origin


def _collect(df):
    return {r["flight_id"]: r for r in df.select("flight_id", *MODEL_INPUTS).collect()}


def test_same_default_rate():
    assert stream.DEFAULT_RATE == train.DEFAULT_RATE


def test_hour_features_identical(flights):
    t = _collect(train.build_base_features(flights)
                 .withColumn("airline_delay_rate", F.lit(0.0))
                 .withColumn("origin_delay_rate", F.lit(0.0)))
    s = _collect(stream.build_model_features(flights)
                 .withColumn("airline_delay_rate", F.lit(0.0))
                 .withColumn("origin_delay_rate", F.lit(0.0)))
    for fid in t:
        for c in ("hour_sin", "hour_cos", "distance_x_evening"):
            assert t[fid][c] == pytest.approx(s[fid][c]), (fid, c)


def test_full_preparation_identical(flights, rates):
    airline, origin = rates
    t = _collect(train.enrich(train.build_base_features(flights), airline, origin))
    s = _collect(stream.build_streaming_features(flights, airline, origin))
    assert t.keys() == s.keys()
    for fid in t:
        for c in MODEL_INPUTS:
            assert t[fid][c] == pytest.approx(s[fid][c]), (fid, c)
    # vol a compagnie / aeroport inconnus -> repli identique
    assert s["F4"]["airline_delay_rate"] == pytest.approx(train.DEFAULT_RATE)
    assert s["F4"]["origin_delay_rate"] == pytest.approx(train.DEFAULT_RATE)


def test_risk_levels_consistent_with_prediction(spark):
    thr, high = 0.55, 0.70
    df = spark.createDataFrame([(p,) for p in (0.10, 0.549, 0.55, 0.69, 0.70, 0.95)], ["p"])
    out = df.select(
        "p",
        stream.risk_level_col(F.col("p"), thr, high).alias("risk"),
        (F.col("p") >= thr).cast("int").alias("pred"),
    ).collect()
    for r in out:
        assert (r["risk"] in ("MEDIUM", "HIGH")) == (r["pred"] == 1), r
        assert (r["risk"] == "HIGH") == (r["p"] >= high), r
