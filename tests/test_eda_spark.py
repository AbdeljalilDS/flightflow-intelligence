"""
Tests — EDA Spark SQL (batch/eda_spark.py).

Vérifie sur un petit jeu construit à la main que les agrégats de l'analyse
exploratoire sont exacts : qualité (doublons, manquants, cohérence de la
cible), répartition de la cible, taux par modalité et découpage
chronologique identique à l'entraînement.
"""
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark

sys.path.insert(0, str(Path(__file__).parent.parent / "batch"))
eda_spark = pytest.importorskip("eda_spark")


def _flight(i, day, airline, origin, dep, delay):
    return (
        f"FL_{i}", 2022, 1, day, ((day + 4) % 7) + 1, airline, i, origin, "ORD",
        dep, 500.0 + i, 90.0 + i, float(delay), 1 if delay >= 15 else 0,
    )


@pytest.fixture(scope="module")
def eda_stats(spark):
    cols = ["flight_id", "year", "month", "day", "day_of_week", "airline", "flight_number",
            "origin_airport", "destination_airport", "scheduled_departure", "distance",
            "scheduled_time", "arrival_delay", "is_delayed"]
    rows = [
        _flight(1, 2, "UA", "DEN", 830, 40),    # train, retard
        _flight(2, 5, "UA", "DEN", 1745, -5),   # train
        _flight(3, 18, "OO", "SFO", 1210, 15),  # train, retard (seuil inclus)
        _flight(4, 22, "OO", "SFO", 905, 3),    # validation
        _flight(5, 26, "OO", "DEN", 2010, 60),  # test, retard
        _flight(6, 30, "YX", "SFO", 615, -12),  # test
    ]
    df = spark.createDataFrame(rows, cols)
    return eda_spark.compute_eda(spark, df)


def test_quality_report(eda_stats):
    q = eda_stats["quality"]
    assert q["rows"] == 6
    assert q["duplicate_flight_id"] == 0
    assert sum(q["nulls"].values()) == 0
    assert q["target_inconsistent"] == 0
    assert q["bad_departure_hhmm"] == 0
    assert q["n_airlines"] == 3
    assert q["first_date"] == "2022-01-02" and q["last_date"] == "2022-01-30"


def test_target_distribution(eda_stats):
    t = {r["is_delayed"]: r for r in eda_stats["target"]}
    assert t[1]["flights"] == 3 and t[0]["flights"] == 3
    assert t[1]["pct"] == pytest.approx(50.0)


def test_rate_by_airline(eda_stats):
    by = {r["airline"]: r for r in eda_stats["by_airline"]}
    assert by["UA"]["flights"] == 2
    assert by["UA"]["delay_rate_pct"] == pytest.approx(50.0)
    assert by["OO"]["delay_rate_pct"] == pytest.approx(66.67)
    assert by["YX"]["delay_rate_pct"] == pytest.approx(0.0)


def test_dep_hour_buckets(eda_stats):
    hours = {r["dep_hour"] for r in eda_stats["by_dep_hour"]}
    assert hours == {6, 8, 9, 12, 17, 20}


def test_splits_match_training(eda_stats):
    s = {r["split"]: r for r in eda_stats["splits"]}
    assert (s["train"]["flights"], s["validation"]["flights"], s["test"]["flights"]) == (3, 1, 2)
    assert s["train"]["last_day"] <= eda_spark.TRAIN_LAST_DAY
    assert s["test"]["first_day"] > eda_spark.VALID_LAST_DAY


def test_leakage_columns_not_in_features(eda_stats):
    feats = set(eda_stats["pre_departure_features"])
    assert not feats & set(eda_stats["excluded_leakage_columns"])


def test_correlation_matrix_shape(eda_stats):
    c = eda_stats["correlations"]
    n = len(c["columns"])
    assert len(c["matrix"]) == n and all(len(r) == n for r in c["matrix"])
    assert all(c["matrix"][i][i] == pytest.approx(1.0) for i in range(n))
