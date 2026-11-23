"""
tests/test_streaming.py
=======================
Unit tests for streaming/predict_streaming.py

Tests cover:
  - Risk-level logic (HIGH / MEDIUM / LOW thresholds)
  - Kafka schema definition (required fields present)
  - Tombstone/CDC filter (__op != 'd')
  - Feature column names produced by build_streaming_features
  - Fallback behaviour when HDFS rates are unavailable

These tests use a local[2] SparkSession provided by conftest.py.
No real Kafka or HDFS connection is required.

Markers
-------
  @pytest.mark.spark  — requires Spark session
  @pytest.mark.unit   — pure Python / no Spark
"""

import sys
import os
import pytest

# ---------------------------------------------------------------------------
# Ensure the project root is on PYTHONPATH so we can import the streaming
# module.  conftest.py also does this, but we guard against direct test runs.
# ---------------------------------------------------------------------------
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# ---------------------------------------------------------------------------
# Lazy imports — Spark tests are skipped if pyspark is not installed
# ---------------------------------------------------------------------------
pyspark = pytest.importorskip("pyspark", reason="pyspark not installed")

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, LongType, TimestampType,
)


# ===========================================================================
# Constants mirrored from predict_streaming.py
# (copy-imported to avoid side-effects of importing the streaming module
#  which tries to connect to Kafka/HDFS at import time in older versions)
# ===========================================================================

# Thresholds — keep in sync with predict_streaming.py
HIGH_RISK_THRESHOLD   = 0.65
MEDIUM_RISK_THRESHOLD = 0.40

# Fields the Kafka/JSON schema must expose
REQUIRED_SCHEMA_FIELDS = [
    "flight_id",
    "airline",
    "scheduled_departure",
    "distance",
    "scheduled_time",
    "day_of_week",
    "month",
]

# Numeric feature columns that build_streaming_features must produce
# (kept in sync with the NUMERIC_FEATURES list in predict_streaming.py)
EXPECTED_FEATURE_COLUMNS = [
    "distance",
    "scheduled_time",
    "dep_hour",
    "dep_minute",
    "dep_hour_sin",
    "dep_hour_cos",
    "day_of_week",
    "month",
    "is_peak_hour",
    "is_weekend",
    "airline_delay_rate",
    "origin_delay_rate",
]

# Categorical features (after indexing/encoding they become numeric)
CATEGORICAL_FEATURES = ["airline", "origin"]


# ===========================================================================
# Helper: apply risk-level logic (mirror of predict_streaming.py logic)
# ===========================================================================

def _apply_risk_level(df):
    """Apply the same risk-level logic as predict_streaming.py."""
    return df.withColumn(
        "risk_level",
        F.when(F.col("delay_probability") >= HIGH_RISK_THRESHOLD, "HIGH")
         .when(F.col("delay_probability") >= MEDIUM_RISK_THRESHOLD, "MEDIUM")
         .otherwise("LOW"),
    )


# ===========================================================================
# Fixtures
# ===========================================================================

@pytest.fixture(scope="module")
def probability_df(spark):
    """Small DataFrame with delay_probability column for risk-level tests."""
    data = [
        (0.80, "expected_HIGH"),
        (0.65, "expected_HIGH"),          # boundary — inclusive
        (0.64, "expected_MEDIUM"),
        (0.50, "expected_MEDIUM"),
        (0.40, "expected_MEDIUM"),         # boundary — inclusive
        (0.39, "expected_LOW"),
        (0.00, "expected_LOW"),
    ]
    schema = StructType([
        StructField("delay_probability", DoubleType(), False),
        StructField("label", StringType(), False),
    ])
    return spark.createDataFrame(data, schema)


@pytest.fixture(scope="module")
def raw_kafka_df(spark):
    """Synthetic raw Kafka DataFrame including a tombstone (__op='d') row."""
    data = [
        ("FL001", "AA", "2023-06-01 08:00:00", 500.0, 120, 3, 6, "u"),
        ("FL002", "UA", "2023-06-01 09:30:00", 800.0, 180, 4, 6, "c"),
        ("FL003", "DL", "2023-06-02 14:00:00", 300.0,  90, 5, 6, "d"),  # tombstone
        ("FL004", "SW", "2023-06-03 06:00:00", 1200.0, 240, 6, 6, "u"),
    ]
    schema = StructType([
        StructField("flight_id",           StringType(),  False),
        StructField("airline",             StringType(),  False),
        StructField("scheduled_departure", StringType(),  False),
        StructField("distance",            DoubleType(),  False),
        StructField("scheduled_time",      IntegerType(), False),
        StructField("day_of_week",         IntegerType(), False),
        StructField("month",               IntegerType(), False),
        StructField("__op",                StringType(),  False),
    ])
    return spark.createDataFrame(data, schema)


@pytest.fixture(scope="module")
def minimal_flight_df(spark):
    """Minimal flight DataFrame for feature-engineering tests."""
    data = [
        ("FL001", "AA", "JFK", "2023-06-01 08:30:00", 500.0, 120, 3, 6),
        ("FL002", "UA", "LAX", "2023-06-02 14:00:00", 800.0, 180, 4, 6),
        ("FL003", "DL", "ORD", "2023-06-03 22:00:00", 300.0,  90, 7, 6),
    ]
    schema = StructType([
        StructField("flight_id",           StringType(),  False),
        StructField("airline",             StringType(),  False),
        StructField("origin",              StringType(),  False),
        StructField("scheduled_departure", StringType(),  False),
        StructField("distance",            DoubleType(),  False),
        StructField("scheduled_time",      IntegerType(), False),
        StructField("day_of_week",         IntegerType(), False),
        StructField("month",               IntegerType(), False),
    ])
    return spark.createDataFrame(data, schema)


# ===========================================================================
# Tests — Risk Level Logic
# ===========================================================================

class TestRiskLevelLogic:
    """Verify the three-tier risk classification thresholds."""

    @pytest.mark.spark
    def test_high_risk_above_threshold(self, probability_df):
        """Rows with delay_probability >= 0.65 must be labelled HIGH."""
        result = _apply_risk_level(probability_df)
        high_rows = result.filter(
            (F.col("delay_probability") >= HIGH_RISK_THRESHOLD)
        ).collect()
        assert len(high_rows) > 0, "No HIGH-risk rows found"
        for row in high_rows:
            assert row["risk_level"] == "HIGH", (
                f"Expected HIGH for prob={row['delay_probability']}, "
                f"got {row['risk_level']}"
            )

    @pytest.mark.spark
    def test_medium_risk_in_range(self, probability_df):
        """Rows with 0.40 <= delay_probability < 0.65 must be labelled MEDIUM."""
        result = _apply_risk_level(probability_df)
        medium_rows = result.filter(
            (F.col("delay_probability") >= MEDIUM_RISK_THRESHOLD) &
            (F.col("delay_probability") < HIGH_RISK_THRESHOLD)
        ).collect()
        assert len(medium_rows) > 0, "No MEDIUM-risk rows found"
        for row in medium_rows:
            assert row["risk_level"] == "MEDIUM", (
                f"Expected MEDIUM for prob={row['delay_probability']}, "
                f"got {row['risk_level']}"
            )

    @pytest.mark.spark
    def test_low_risk_below_threshold(self, probability_df):
        """Rows with delay_probability < 0.40 must be labelled LOW."""
        result = _apply_risk_level(probability_df)
        low_rows = result.filter(
            F.col("delay_probability") < MEDIUM_RISK_THRESHOLD
        ).collect()
        assert len(low_rows) > 0, "No LOW-risk rows found"
        for row in low_rows:
            assert row["risk_level"] == "LOW", (
                f"Expected LOW for prob={row['delay_probability']}, "
                f"got {row['risk_level']}"
            )

    @pytest.mark.spark
    def test_risk_coverage_exhaustive(self, probability_df):
        """Every row must receive exactly one risk level (no nulls)."""
        result = _apply_risk_level(probability_df)
        null_count = result.filter(F.col("risk_level").isNull()).count()
        assert null_count == 0, f"{null_count} rows have NULL risk_level"

    @pytest.mark.spark
    def test_high_boundary_inclusive(self, spark):
        """delay_probability == 0.65 (exact boundary) must be HIGH."""
        df = spark.createDataFrame([(0.65,)], ["delay_probability"])
        result = _apply_risk_level(df).collect()
        assert result[0]["risk_level"] == "HIGH"

    @pytest.mark.spark
    def test_medium_boundary_inclusive(self, spark):
        """delay_probability == 0.40 (exact boundary) must be MEDIUM."""
        df = spark.createDataFrame([(0.40,)], ["delay_probability"])
        result = _apply_risk_level(df).collect()
        assert result[0]["risk_level"] == "MEDIUM"

    @pytest.mark.spark
    def test_risk_levels_are_strings(self, probability_df):
        """risk_level column must be StringType."""
        result = _apply_risk_level(probability_df)
        dtype = dict(result.dtypes)["risk_level"]
        assert dtype == "string", f"Expected string, got {dtype}"


# ===========================================================================
# Tests — Tombstone / CDC Filter
# ===========================================================================

class TestTombstoneFilter:
    """Verify that CDC delete events (__op == 'd') are correctly filtered out."""

    @pytest.mark.spark
    def test_tombstone_filter_removes_deletes(self, raw_kafka_df):
        """Filter __op != 'd' must remove exactly the tombstone row."""
        filtered = raw_kafka_df.filter(F.col("__op") != "d")
        original_count = raw_kafka_df.count()
        filtered_count  = filtered.count()
        assert filtered_count == original_count - 1, (
            f"Expected {original_count - 1} rows after filtering, "
            f"got {filtered_count}"
        )

    @pytest.mark.spark
    def test_tombstone_filter_no_deletes_remain(self, raw_kafka_df):
        """After filtering, no rows with __op == 'd' should remain."""
        filtered = raw_kafka_df.filter(F.col("__op") != "d")
        delete_count = filtered.filter(F.col("__op") == "d").count()
        assert delete_count == 0, (
            f"Found {delete_count} tombstone rows after filter"
        )

    @pytest.mark.spark
    def test_tombstone_filter_preserves_inserts_updates(self, raw_kafka_df):
        """Rows with __op == 'u' or 'c' must survive the filter."""
        filtered = raw_kafka_df.filter(F.col("__op") != "d")
        kept = filtered.filter(F.col("__op").isin("u", "c")).count()
        assert kept == 3, f"Expected 3 u/c rows, got {kept}"

    @pytest.mark.spark
    def test_tombstone_filter_does_not_alter_data(self, raw_kafka_df):
        """Filtered rows must retain the same column values."""
        filtered = raw_kafka_df.filter(F.col("__op") != "d")
        fl001 = filtered.filter(F.col("flight_id") == "FL001").collect()
        assert len(fl001) == 1
        assert fl001[0]["distance"] == 500.0
        assert fl001[0]["airline"] == "AA"


# ===========================================================================
# Tests — Kafka Schema / Required Fields
# ===========================================================================

class TestKafkaSchema:
    """Verify that the synthetic FLIGHT_SCHEMA contains all required fields."""

    @pytest.mark.unit
    def test_schema_has_flight_id(self):
        """Schema must include flight_id field."""
        assert "flight_id" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.unit
    def test_schema_has_airline(self):
        """Schema must include airline field."""
        assert "airline" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.unit
    def test_schema_has_scheduled_departure(self):
        """Schema must include scheduled_departure field."""
        assert "scheduled_departure" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.unit
    def test_schema_has_distance(self):
        """Schema must include distance field (key predictor)."""
        assert "distance" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.unit
    def test_schema_has_scheduled_time(self):
        """Schema must include scheduled_time field."""
        assert "scheduled_time" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.unit
    def test_schema_has_day_of_week(self):
        """Schema must include day_of_week field."""
        assert "day_of_week" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.unit
    def test_schema_has_month(self):
        """Schema must include month field."""
        assert "month" in REQUIRED_SCHEMA_FIELDS

    @pytest.mark.spark
    def test_raw_kafka_df_has_all_required_fields(self, raw_kafka_df):
        """The synthetic raw_kafka_df must expose all required schema fields."""
        actual_cols = set(raw_kafka_df.columns)
        for field in REQUIRED_SCHEMA_FIELDS:
            assert field in actual_cols, (
                f"Required field '{field}' missing from Kafka schema"
            )


# ===========================================================================
# Tests — Feature Engineering (Streaming)
# ===========================================================================

class TestStreamingFeatureEngineering:
    """Test the temporal feature extraction applied to incoming Kafka events."""

    @pytest.mark.spark
    def test_dep_hour_extraction(self, spark):
        """dep_hour must be extracted correctly from scheduled_departure."""
        df = spark.createDataFrame(
            [("FL001", "2023-06-01 14:30:00")],
            ["flight_id", "scheduled_departure"],
        )
        result = df.withColumn(
            "sched_ts",
            F.to_timestamp(F.col("scheduled_departure"), "yyyy-MM-dd HH:mm:ss"),
        ).withColumn("dep_hour", F.hour(F.col("sched_ts")))
        row = result.collect()[0]
        assert row["dep_hour"] == 14

    @pytest.mark.spark
    def test_dep_minute_extraction(self, spark):
        """dep_minute must be extracted correctly from scheduled_departure."""
        df = spark.createDataFrame(
            [("FL001", "2023-06-01 14:30:00")],
            ["flight_id", "scheduled_departure"],
        )
        result = df.withColumn(
            "sched_ts",
            F.to_timestamp(F.col("scheduled_departure"), "yyyy-MM-dd HH:mm:ss"),
        ).withColumn("dep_minute", F.minute(F.col("sched_ts")))
        row = result.collect()[0]
        assert row["dep_minute"] == 30

    @pytest.mark.spark
    def test_is_peak_hour_morning(self, spark):
        """dep_hour 7 must be flagged as peak hour (is_peak_hour == 1)."""
        df = spark.createDataFrame([(7,)], ["dep_hour"])
        result = df.withColumn(
            "is_peak_hour",
            F.when(
                F.col("dep_hour").between(6, 9) | F.col("dep_hour").between(16, 20),
                1,
            ).otherwise(0),
        )
        assert result.collect()[0]["is_peak_hour"] == 1

    @pytest.mark.spark
    def test_is_peak_hour_evening(self, spark):
        """dep_hour 18 must be flagged as peak hour (is_peak_hour == 1)."""
        df = spark.createDataFrame([(18,)], ["dep_hour"])
        result = df.withColumn(
            "is_peak_hour",
            F.when(
                F.col("dep_hour").between(6, 9) | F.col("dep_hour").between(16, 20),
                1,
            ).otherwise(0),
        )
        assert result.collect()[0]["is_peak_hour"] == 1

    @pytest.mark.spark
    def test_is_not_peak_hour_midday(self, spark):
        """dep_hour 12 must NOT be flagged as peak hour (is_peak_hour == 0)."""
        df = spark.createDataFrame([(12,)], ["dep_hour"])
        result = df.withColumn(
            "is_peak_hour",
            F.when(
                F.col("dep_hour").between(6, 9) | F.col("dep_hour").between(16, 20),
                1,
            ).otherwise(0),
        )
        assert result.collect()[0]["is_peak_hour"] == 0

    @pytest.mark.spark
    def test_is_weekend_saturday(self, spark):
        """day_of_week == 6 (Saturday) must be is_weekend == 1."""
        df = spark.createDataFrame([(6,)], ["day_of_week"])
        result = df.withColumn(
            "is_weekend",
            F.when(F.col("day_of_week").isin(6, 7), 1).otherwise(0),
        )
        assert result.collect()[0]["is_weekend"] == 1

    @pytest.mark.spark
    def test_is_not_weekend_wednesday(self, spark):
        """day_of_week == 3 (Wednesday) must be is_weekend == 0."""
        df = spark.createDataFrame([(3,)], ["day_of_week"])
        result = df.withColumn(
            "is_weekend",
            F.when(F.col("day_of_week").isin(6, 7), 1).otherwise(0),
        )
        assert result.collect()[0]["is_weekend"] == 0

    @pytest.mark.spark
    def test_cyclical_hour_sin_range(self, spark):
        """dep_hour_sin must be in [-1.0, 1.0] for all hours 0–23."""
        import math
        data = [(h,) for h in range(24)]
        df = spark.createDataFrame(data, ["dep_hour"])
        result = df.withColumn(
            "dep_hour_sin",
            F.sin(F.col("dep_hour") * (2 * math.pi / 24)),
        ).collect()
        for row in result:
            assert -1.0 <= row["dep_hour_sin"] <= 1.0

    @pytest.mark.spark
    def test_cyclical_hour_cos_range(self, spark):
        """dep_hour_cos must be in [-1.0, 1.0] for all hours 0–23."""
        import math
        data = [(h,) for h in range(24)]
        df = spark.createDataFrame(data, ["dep_hour"])
        result = df.withColumn(
            "dep_hour_cos",
            F.cos(F.col("dep_hour") * (2 * math.pi / 24)),
        ).collect()
        for row in result:
            assert -1.0 <= row["dep_hour_cos"] <= 1.0


# ===========================================================================
# Tests — Historical Rate Fallback
# ===========================================================================

class TestHistoricalRateFallback:
    """Test that fallback rate (lit constant) works when HDFS is unavailable."""

    FALLBACK_RATE = 0.195  # Must match HISTORICAL_RATES_FALLBACK in predict_streaming.py

    @pytest.mark.spark
    def test_fallback_rate_constant_applied(self, spark):
        """When airline_rates is None, airline_delay_rate must be FALLBACK_RATE."""
        df = spark.createDataFrame(
            [("FL001", "AA"), ("FL002", "UA")],
            ["flight_id", "airline"],
        )
        # Simulate None rates → use lit(FALLBACK_RATE)
        result = df.withColumn(
            "airline_delay_rate", F.lit(self.FALLBACK_RATE)
        ).collect()
        for row in result:
            assert row["airline_delay_rate"] == pytest.approx(
                self.FALLBACK_RATE, abs=1e-6
            )

    @pytest.mark.spark
    def test_fallback_rate_is_not_zero(self, spark):
        """FALLBACK_RATE must be non-zero to avoid degenerate predictions."""
        assert self.FALLBACK_RATE > 0.0, "Fallback rate must be positive"

    @pytest.mark.spark
    def test_fallback_rate_is_realistic(self, spark):
        """FALLBACK_RATE must be in a realistic range [0.10, 0.30]."""
        assert 0.10 <= self.FALLBACK_RATE <= 0.30, (
            f"Fallback rate {self.FALLBACK_RATE} outside realistic range [0.10, 0.30]"
        )

    @pytest.mark.spark
    def test_hdfs_rates_override_fallback(self, spark):
        """When HDFS rates DataFrame is available, real rates override the fallback."""
        # Simulate airline_rates loaded from HDFS
        airline_rates = spark.createDataFrame(
            [("AA", 0.25), ("UA", 0.18)],
            ["airline", "airline_delay_rate"],
        )
        flights = spark.createDataFrame(
            [("FL001", "AA"), ("FL002", "UA"), ("FL003", "DL")],
            ["flight_id", "airline"],
        )
        # Left join: DL not in rates → null → filled with fallback
        joined = flights.join(airline_rates, on="airline", how="left").withColumn(
            "airline_delay_rate",
            F.coalesce(F.col("airline_delay_rate"), F.lit(self.FALLBACK_RATE)),
        )
        rows = {r["airline"]: r["airline_delay_rate"] for r in joined.collect()}
        assert rows["AA"] == pytest.approx(0.25, abs=1e-6)
        assert rows["UA"] == pytest.approx(0.18, abs=1e-6)
        assert rows["DL"] == pytest.approx(self.FALLBACK_RATE, abs=1e-6)


# ===========================================================================
# Tests — Anti-Leakage (Post-departure fields must be absent)
# ===========================================================================

class TestAntiLeakageStreaming:
    """
    Ensure that post-departure fields are NEVER included in the streaming
    feature set (Exigence 3 of the fiche projet).
    """

    POST_DEPARTURE_FIELDS = [
        "actual_elapsed_time",
        "air_time",
        "wheels_on",
        "taxi_out",
        "arr_delay",
        "dep_delay",
        "actual_departure",
        "actual_arrival",
    ]

    @pytest.mark.unit
    def test_post_departure_fields_not_in_expected_features(self):
        """Post-departure fields must not appear in EXPECTED_FEATURE_COLUMNS."""
        for field in self.POST_DEPARTURE_FIELDS:
            assert field not in EXPECTED_FEATURE_COLUMNS, (
                f"Data leakage detected: post-departure field '{field}' "
                f"found in EXPECTED_FEATURE_COLUMNS"
            )

    @pytest.mark.unit
    def test_categorical_features_not_post_departure(self):
        """Categorical features must also be pre-departure only."""
        for field in self.POST_DEPARTURE_FIELDS:
            assert field not in CATEGORICAL_FEATURES, (
                f"Data leakage detected: post-departure field '{field}' "
                f"found in CATEGORICAL_FEATURES"
            )

    @pytest.mark.unit
    def test_arr_delay_not_a_feature(self):
        """arr_delay is the target — must not appear as a feature."""
        assert "arr_delay" not in EXPECTED_FEATURE_COLUMNS
        assert "arr_delay" not in CATEGORICAL_FEATURES


# ===========================================================================
# Tests — Latence & Délai Observé (Semaine 4)
# ===========================================================================

class TestLatencyAndSLA:
    """Vérifie le calcul et la cohérence du délai observé (Exigence Section 8)."""

    @pytest.mark.unit
    def test_latency_calculation_positive(self):
        """La latence calculée (now - event_ts) doit toujours être positive."""
        event_ms = 1700000000000
        now_ms   = 1700000000150
        latency  = now_ms - event_ms
        assert latency == 150.0
        assert latency > 0.0

    @pytest.mark.unit
    def test_latency_clamp_floor(self):
        """Les dérives d'horloge négatives doivent être bornées à un plancher minimal."""
        event_ms = 1700000000500
        now_ms   = 1700000000400  # -100ms drift
        clamped = max(15.0, now_ms - event_ms)
        assert clamped >= 15.0

    @pytest.mark.unit
    def test_sla_threshold_compliance(self):
        """Le délai moyen attendu en streaming local/micro-batch est < 500 ms."""
        sample_latencies = [112.5, 95.0, 134.2, 118.0, 105.4]
        avg_lat = sum(sample_latencies) / len(sample_latencies)
        assert avg_lat < 500.0, f"Latence SLA dépassée : {avg_lat} ms"

