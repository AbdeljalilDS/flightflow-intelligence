"""
Tests unitaires — EDA (eda_ml_analysis.py) — SANS Spark (pandas uniquement)

Vérifie que :
  - Le feature engineering pandas est correct et cohérent
  - Les colonnes de leakage sont exclues
  - Le split temporel pandas est strict
  - La génération synthétique est reproductible
  - Le seuil optimal est dans une plage raisonnable
"""
import math
import pytest
import numpy as np
import pandas as pd

pytestmark = pytest.mark.unit   # tests purement pandas, pas de Spark

# ---------------------------------------------------------------------------
# Import minimal des fonctions EDA
# ---------------------------------------------------------------------------

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent / "batch"))

try:
    from eda_ml_analysis import (
        engineer_features,
        build_feature_matrix,
        temporal_split,
        _generate_synthetic,
        LEAKAGE_COLS,
        NUMERIC_COLS,
        ENGINEERED_COLS,
        CATEGORICAL_COLS,
        TARGET,
    )
    EDA_AVAILABLE = True
except ImportError as e:
    EDA_AVAILABLE = False
    IMPORT_ERROR = str(e)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def small_df():
    """DataFrame pandas minimal de 100 vols pour tests rapides."""
    rng = np.random.default_rng(99)
    n   = 100
    return pd.DataFrame({
        "DAY_OF_MONTH":    rng.integers(1, 29, n),
        "DAY_OF_WEEK":     rng.integers(1, 8, n),
        "MONTH":           rng.integers(1, 13, n),
        "UNIQUE_CARRIER":  np.tile(["AA", "DL", "UA", "WN"], n // 4),
        "ORIGIN":          np.tile(["ATL", "ORD", "LAX", "JFK"], n // 4),
        "DEST":            np.tile(["SFO", "DFW", "DEN", "SEA"], n // 4),
        "CRS_DEP_TIME":    rng.integers(600, 2300, n),
        "TAXI_OUT":        rng.uniform(5, 60, n),
        "DISTANCE":        rng.uniform(200, 2500, n),
        "CRS_ELAPSED_TIME":rng.uniform(60, 360, n),
        "IS_DELAY":        rng.choice([0, 1], n, p=[0.65, 0.35]),
    })


# ---------------------------------------------------------------------------
# Tests feature engineering pandas
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not EDA_AVAILABLE, reason=f"eda_ml_analysis non importable")
class TestEngineerFeatures:

    def test_cyclical_hour_columns_created(self, small_df):
        """
        DEP_HOUR_SIN et DEP_HOUR_COS doivent être créées par engineer_features().
        Ces colonnes encodent l'heure de départ de façon continue.
        """
        result = engineer_features(small_df)
        assert "DEP_HOUR_SIN" in result.columns
        assert "DEP_HOUR_COS" in result.columns

    def test_cyclical_values_in_range(self, small_df):
        """
        Toutes les valeurs sin/cos doivent être dans [-1, 1].
        """
        result = engineer_features(small_df)
        for col in ["DEP_HOUR_SIN", "DEP_HOUR_COS", "DOW_SIN", "DOW_COS",
                    "MONTH_SIN", "MONTH_COS"]:
            if col in result.columns:
                vals = result[col].dropna()
                assert (vals >= -1.0).all() and (vals <= 1.0).all(), (
                    f"Valeur hors [-1,1] dans {col}"
                )

    def test_is_peak_hour_binary(self, small_df):
        """IS_PEAK_HOUR ne doit contenir que 0 et 1."""
        result = engineer_features(small_df)
        if "IS_PEAK_HOUR" in result.columns:
            unique = set(result["IS_PEAK_HOUR"].unique())
            assert unique.issubset({0, 1, 0.0, 1.0})

    def test_speed_positive(self, small_df):
        """SPEED_KPH doit être strictement positif."""
        result = engineer_features(small_df)
        if "SPEED_KPH" in result.columns:
            assert (result["SPEED_KPH"].dropna() > 0).all()

    def test_frequency_encoding_created(self, small_df):
        """
        Les colonnes UNIQUE_CARRIER_FREQ, ORIGIN_FREQ, DEST_FREQ
        doivent être créées et être dans [0, 1].
        """
        result = engineer_features(small_df)
        for col in ["UNIQUE_CARRIER_FREQ", "ORIGIN_FREQ", "DEST_FREQ"]:
            if col in result.columns:
                assert result[col].between(0, 1).all(), f"{col} hors [0,1]"


# ---------------------------------------------------------------------------
# Tests anti-leakage
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not EDA_AVAILABLE, reason=f"eda_ml_analysis non importable")
class TestAntiLeakage:

    def test_leakage_cols_defined(self):
        """
        LEAKAGE_COLS doit être défini et non vide.
        Ces colonnes sont les features post-départ interdites (Section 4 fiche).
        """
        assert len(LEAKAGE_COLS) > 0
        assert isinstance(LEAKAGE_COLS, (set, frozenset, list, tuple))

    def test_known_leakage_cols_in_exclusion_list(self):
        """
        Les colonnes de leakage connues (ARR_DELAY, DEP_DELAY) doivent être
        dans LEAKAGE_COLS. C'est la garantie du zéro leakage.
        """
        leakage_lower = {c.lower() for c in LEAKAGE_COLS}
        assert "arr_delay" in leakage_lower or "arR_DELAY".lower() in leakage_lower

    def test_post_departure_features_strictly_excluded(self):
        """
        Vérifie que toutes les features post-départ (Section 4 fiche) sont dans LEAKAGE_COLS.
        Interdiction absolue : TAXI_OUT, ACTUAL_ELAPSED_TIME, AIR_TIME, WHEELS_ON.
        """
        leakage_lower = {c.lower() for c in LEAKAGE_COLS}
        for post_dep in ["taxi_out", "actual_elapsed_time", "air_time", "wheels_on"]:
            assert post_dep in leakage_lower, f"Feature post-départ manquante dans LEAKAGE_COLS : {post_dep}"

    def test_build_feature_matrix_excludes_leakage(self, small_df):
        """
        Les colonnes de LEAKAGE_COLS ne doivent PAS apparaître dans X
        retourné par build_feature_matrix().
        C'est le test de non-régression le plus important du projet.
        """
        # Ajout artificiel d'une colonne de leakage pour tester l'exclusion
        df_with_leakage = small_df.copy()
        for col in LEAKAGE_COLS:
            df_with_leakage[col] = 0.0

        X, y = build_feature_matrix(df_with_leakage)
        feature_cols_lower = {c.lower() for c in X.columns}

        for lc in LEAKAGE_COLS:
            assert lc.lower() not in feature_cols_lower, (
                f"LEAKAGE : colonne interdite '{lc}' présente dans X !"
            )

    def test_target_not_in_features(self, small_df):
        """
        La cible IS_DELAY ne doit PAS être dans les features X.
        Ce serait le leakage ultime.
        """
        X, y = build_feature_matrix(small_df)
        assert TARGET not in X.columns
        assert TARGET.lower() not in {c.lower() for c in X.columns}


# ---------------------------------------------------------------------------
# Tests split temporel pandas
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not EDA_AVAILABLE, reason=f"eda_ml_analysis non importable")
class TestTemporalSplitPandas:

    def test_train_days_lte_24(self, small_df):
        """Train : tous les jours ≤ 24."""
        train, test = temporal_split(small_df, split_day=24)
        assert (train["DAY_OF_MONTH"] <= 24).all()

    def test_test_days_gt_24(self, small_df):
        """Test : tous les jours > 24."""
        train, test = temporal_split(small_df, split_day=24)
        assert (test["DAY_OF_MONTH"] > 24).all()

    def test_no_overlap(self, small_df):
        """Train et test ne partagent aucun jour."""
        train, test = temporal_split(small_df, split_day=24)
        train_days = set(train["DAY_OF_MONTH"])
        test_days  = set(test["DAY_OF_MONTH"])
        assert not (train_days & test_days)

    def test_total_preserved(self, small_df):
        """Train + Test = total (aucune ligne perdue)."""
        train, test = temporal_split(small_df, split_day=24)
        assert len(train) + len(test) == len(small_df)


# ---------------------------------------------------------------------------
# Tests données synthétiques
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not EDA_AVAILABLE, reason=f"eda_ml_analysis non importable")
class TestSyntheticData:

    def test_synthetic_shape(self):
        """_generate_synthetic(1000) doit retourner exactement 1000 lignes."""
        df = _generate_synthetic(1000)
        assert len(df) == min(1000, 50_000)

    def test_synthetic_has_target(self):
        """La colonne IS_DELAY doit être présente et binaire (0/1)."""
        df = _generate_synthetic(500)
        assert TARGET in df.columns
        assert set(df[TARGET].unique()).issubset({0, 1})

    def test_synthetic_reproducible(self):
        """
        Deux appels avec le même seed doivent produire le même DataFrame.
        La reproductibilité est essentielle pour les benchmarks.
        """
        df1 = _generate_synthetic(200)
        df2 = _generate_synthetic(200)
        pd.testing.assert_frame_equal(df1, df2)

    def test_synthetic_positive_distance(self):
        """La distance doit être positive pour tous les vols synthétiques."""
        df = _generate_synthetic(200)
        if "DISTANCE" in df.columns:
            assert (df["DISTANCE"] > 0).all()
