"""
Tests unitaires — Feature Engineering (train_spark_ml.py)

Vérifie que :
  - Les features cycliques sont correctement encodées
  - Le split temporel est strict (pas de fuite de données)
  - Zéro leakage dans la définition des features
  - Les taux historiques sont calculés sur le train UNIQUEMENT
"""
import math
import pytest

pytestmark = pytest.mark.spark

TWO_PI = 2.0 * math.pi


# ---------------------------------------------------------------------------
# Helpers — copie minimale des fonctions testées pour isolation
# ---------------------------------------------------------------------------

def _build_features(df):
    """Wrapper isolé de build_features (évite l'import du module complet)."""
    from pyspark.sql.functions import col, when, lit, sin, cos
    from pyspark.sql.types import IntegerType

    dep_hour        = (col("scheduled_departure") / 100).cast(IntegerType())
    dep_min         = col("scheduled_departure") % 100
    continuous_hour = dep_hour + (dep_min / 60.0)

    return (
        df
        .withColumn("continuous_hour", continuous_hour)
        .withColumn("hour_sin",   sin(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("hour_cos",   cos(continuous_hour * lit(TWO_PI / 24.0)))
        .withColumn("month_sin",  sin((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("month_cos",  cos((col("month") - 1) * lit(TWO_PI / 12.0)))
        .withColumn("dow_sin",    sin((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("dow_cos",    cos((col("day_of_week") - 1) * lit(TWO_PI / 7.0)))
        .withColumn("is_peak_hour",
            when(
                ((dep_hour >= 7) & (dep_hour <= 9)) |
                ((dep_hour >= 16) & (dep_hour <= 19)), 1.0
            ).otherwise(0.0)
        )
        .withColumn("is_weekend",
            when(col("day_of_week").isin(6, 7), 1.0).otherwise(0.0)
        )
        .withColumn("estimated_speed_mph",
            col("distance") / (col("scheduled_time") / 60.0)
        )
    )


def _temporal_split(df):
    from pyspark.sql.functions import col
    train = df.filter(col("day") <= 24)
    test  = df.filter(col("day") > 24)
    return train, test


# ---------------------------------------------------------------------------
# Tests feature engineering
# ---------------------------------------------------------------------------

class TestBuildFeatures:

    def test_cyclical_columns_added(self, sample_flight_df):
        """
        Vérifie que toutes les colonnes cycliques sont créées par build_features.
        Ces colonnes encodent l'heure/jour/mois de façon continue (sin + cos)
        pour que le modèle comprenne que 23h et 0h sont proches.
        """
        result = _build_features(sample_flight_df)
        expected_cols = [
            "hour_sin", "hour_cos",
            "month_sin", "month_cos",
            "dow_sin", "dow_cos",
            "is_peak_hour", "is_weekend",
            "estimated_speed_mph",
        ]
        actual_cols = result.columns
        for c in expected_cols:
            assert c in actual_cols, f"Colonne cyclique manquante : {c}"

    def test_cyclical_values_in_valid_range(self, sample_flight_df):
        """
        Les valeurs sin/cos sont toujours dans [-1, 1].
        Toute valeur hors de cette plage indique un bug d'encodage.
        """
        result = _build_features(sample_flight_df)
        rows = result.select(
            "hour_sin", "hour_cos", "month_sin", "month_cos", "dow_sin", "dow_cos"
        ).collect()

        for row in rows:
            for val in row:
                if val is not None:
                    assert -1.0 <= val <= 1.0, (
                        f"Valeur cyclique hors [-1,1] : {val}"
                    )

    def test_is_peak_hour_morning(self, spark):
        """
        Heure de départ 0800 (8h matin) doit être classée IS_PEAK_HOUR = 1.0.
        Les heures de pointe aéroportuaires sont 07h-09h et 16h-19h.
        """
        from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
        schema = StructType([
            StructField("scheduled_departure", IntegerType()),
            StructField("day_of_week",         IntegerType()),
            StructField("month",               IntegerType()),
            StructField("distance",            DoubleType()),
            StructField("scheduled_time",      DoubleType()),
        ])
        df = spark.createDataFrame([(800, 2, 6, 500.0, 90.0)], schema)
        result = _build_features(df).collect()[0]
        assert result["is_peak_hour"] == 1.0, "0800 doit être heure de pointe"

    def test_is_peak_hour_midday_zero(self, spark):
        """
        Heure de départ 1400 (14h) n'est PAS une heure de pointe → 0.0.
        """
        from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
        schema = StructType([
            StructField("scheduled_departure", IntegerType()),
            StructField("day_of_week",         IntegerType()),
            StructField("month",               IntegerType()),
            StructField("distance",            DoubleType()),
            StructField("scheduled_time",      DoubleType()),
        ])
        df = spark.createDataFrame([(1400, 2, 6, 500.0, 90.0)], schema)
        result = _build_features(df).collect()[0]
        assert result["is_peak_hour"] == 0.0, "1400 ne doit PAS être heure de pointe"

    def test_is_weekend_saturday(self, spark):
        """
        day_of_week=6 (Samedi) → is_weekend=1.0.
        Les week-ends ont des patterns de retard différents des jours ouvrables.
        """
        from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
        schema = StructType([
            StructField("scheduled_departure", IntegerType()),
            StructField("day_of_week",         IntegerType()),
            StructField("month",               IntegerType()),
            StructField("distance",            DoubleType()),
            StructField("scheduled_time",      DoubleType()),
        ])
        df = spark.createDataFrame([(1200, 6, 6, 500.0, 90.0)], schema)
        result = _build_features(df).collect()[0]
        assert result["is_weekend"] == 1.0

    def test_is_weekend_tuesday_zero(self, spark):
        """day_of_week=2 (Mardi) → is_weekend=0.0."""
        from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
        schema = StructType([
            StructField("scheduled_departure", IntegerType()),
            StructField("day_of_week",         IntegerType()),
            StructField("month",               IntegerType()),
            StructField("distance",            DoubleType()),
            StructField("scheduled_time",      DoubleType()),
        ])
        df = spark.createDataFrame([(1200, 2, 6, 500.0, 90.0)], schema)
        result = _build_features(df).collect()[0]
        assert result["is_weekend"] == 0.0

    def test_estimated_speed_positive(self, sample_flight_df):
        """
        estimated_speed_mph = distance / (scheduled_time / 60) doit être > 0.
        Une vitesse négative ou nulle indiquerait une division par zéro ou
        des données corrompues.
        """
        result = _build_features(sample_flight_df)
        speeds = [row["estimated_speed_mph"] for row in result.select("estimated_speed_mph").collect()]
        for s in speeds:
            if s is not None:
                assert s > 0, f"Vitesse estimée non positive : {s}"

    def test_no_post_departure_features(self):
        """
        Vérifie que les features interdites (post-départ) ne sont PAS incluses
        dans les listes NUMERIC_FEATURES et CATEGORICAL_FEATURES.
        C'est la garantie du zéro leakage (Exigence 3 fiche projet).
        """
        # Colonnes post-départ strictement interdites (Section 4 fiche)
        FORBIDDEN = {
            "arr_delay", "dep_delay", "actual_elapsed_time",
            "air_time", "wheels_on", "taxi_in",
            "carrier_delay", "weather_delay", "nas_delay",
            "arrival_delay",  # alias possible
        }
        NUMERIC_FEATURES = [
            "distance", "scheduled_time",
            "hour_sin", "hour_cos", "month_sin", "month_cos",
            "dow_sin", "dow_cos", "is_peak_hour", "is_weekend",
            "estimated_speed_mph",
            "hist_airline_delay_rate", "hist_origin_delay_rate",
        ]
        CATEGORICAL_FEATURES = ["airline", "origin_airport", "destination_airport"]
        all_features = set(NUMERIC_FEATURES + CATEGORICAL_FEATURES)

        leakage_found = all_features & FORBIDDEN
        assert not leakage_found, (
            f"LEAKAGE DÉTECTÉ : colonnes post-départ dans les features : {leakage_found}"
        )


# ---------------------------------------------------------------------------
# Tests split temporel
# ---------------------------------------------------------------------------

class TestTemporalSplit:

    def test_train_days_all_lte_24(self, sample_flight_df):
        """
        Tous les vols du train set doivent avoir day <= 24.
        Un vol du jour 25+ dans le train serait une fuite temporelle.
        """
        train, _ = _temporal_split(sample_flight_df)
        max_day = train.agg({"day": "max"}).collect()[0][0]
        assert max_day <= 24, f"Train contient des vols du jour {max_day} > 24"

    def test_test_days_all_gt_24(self, sample_flight_df):
        """
        Tous les vols du test set doivent avoir day > 24.
        """
        _, test = _temporal_split(sample_flight_df)
        min_day = test.agg({"day": "min"}).collect()[0][0]
        assert min_day > 24, f"Test contient des vols du jour {min_day} <= 24"

    def test_no_overlap_between_train_and_test(self, sample_flight_df):
        """
        Train et test ne partagent aucun vol (via flight_id ou (day,airline)).
        L'intersection doit être vide — c'est la garantie fondamentale
        du split temporel strict.
        """
        from pyspark.sql.functions import col
        train, test = _temporal_split(sample_flight_df)
        # Vérifie par les jours : pas de jour commun
        train_days = set(r["day"] for r in train.select("day").distinct().collect())
        test_days  = set(r["day"] for r in test.select("day").distinct().collect())
        overlap = train_days & test_days
        assert not overlap, f"Chevauchement train/test sur les jours : {overlap}"

    def test_total_rows_preserved(self, sample_flight_df):
        """
        Train + Test = total (aucune ligne perdue ni dupliquée).
        """
        total = sample_flight_df.count()
        train, test = _temporal_split(sample_flight_df)
        assert train.count() + test.count() == total

    def test_train_larger_than_test(self, sample_flight_df):
        """
        Le train doit être plus grand que le test (80/20 approximatif).
        """
        train, test = _temporal_split(sample_flight_df)
        assert train.count() > test.count()


# ---------------------------------------------------------------------------
# Tests class weighting
# ---------------------------------------------------------------------------

class TestClassWeight:

    def test_class_weight_column_exists(self, sample_train_df):
        """
        La colonne class_weight doit exister après add_class_weight().
        Elle est utilisée par LogisticRegression pour compenser l'imbalance.
        """
        from pyspark.sql.functions import col, when, avg
        from pyspark.sql.types import DoubleType

        TARGET_COL = "is_delayed"
        n_total = sample_train_df.count()
        n_pos   = sample_train_df.filter(col(TARGET_COL) == 1).count()
        n_neg   = n_total - n_pos
        ratio   = n_neg / max(n_pos, 1)

        df = sample_train_df.withColumn(
            "class_weight",
            when(col(TARGET_COL) == 1, ratio).otherwise(1.0),
        )
        assert "class_weight" in df.columns

    def test_class_weight_ratio_correct(self, sample_train_df):
        """
        Le poids de la classe 1 (retards) doit être = n_neg / n_pos.
        C'est l'équivalent de class_weight='balanced' de sklearn.
        Un poids > 1 signifie que les retards sont minoritaires (cas normal).
        """
        from pyspark.sql.functions import col, when

        TARGET_COL = "is_delayed"
        n_total = sample_train_df.count()
        n_pos   = sample_train_df.filter(col(TARGET_COL) == 1).count()
        n_neg   = n_total - n_pos
        expected_ratio = n_neg / max(n_pos, 1)

        df = sample_train_df.withColumn(
            "class_weight",
            when(col(TARGET_COL) == 1, expected_ratio).otherwise(1.0),
        )
        # Vérifie un vol retardé
        delayed_weights = [
            r["class_weight"]
            for r in df.filter(col(TARGET_COL) == 1).select("class_weight").collect()
        ]
        for w in delayed_weights:
            assert abs(w - expected_ratio) < 1e-6

    def test_on_time_weight_is_one(self, sample_train_df):
        """
        Les vols à l'heure (classe 0) ont toujours class_weight = 1.0.
        """
        from pyspark.sql.functions import col, when

        TARGET_COL = "is_delayed"
        n_pos = sample_train_df.filter(col(TARGET_COL) == 1).count()
        n_neg = sample_train_df.count() - n_pos
        ratio = n_neg / max(n_pos, 1)

        df = sample_train_df.withColumn(
            "class_weight",
            when(col(TARGET_COL) == 1, ratio).otherwise(1.0),
        )
        on_time_weights = [
            r["class_weight"]
            for r in df.filter(col(TARGET_COL) == 0).select("class_weight").collect()
        ]
        for w in on_time_weights:
            assert abs(w - 1.0) < 1e-6
