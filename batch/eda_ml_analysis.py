"""
FlightFlow Intelligence — Week 3 | EDA + ML Benchmark + XAI
============================================================
Production-grade Python script (NO notebook).
Senior Data Scientist quality: temporal split, anti-leakage, full SHAP,
calibration curves, optimal-threshold analysis, 5-model benchmark.

Usage
-----
    python batch/eda_ml_analysis.py \\
        --data-dir data/ \\
        --output-dir docs/ \\
        --sample-size 200000

Output
------
    docs/figures/*.png       — All EDA + ML + XAI plots
    docs/benchmark_results.csv — Model comparison table
    docs/eda_report.txt      — Summary statistics
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import warnings
from pathlib import Path
from typing import Dict, List, Tuple

import matplotlib
matplotlib.use("Agg")  # headless rendering — no display required
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd
import seaborn as sns
from scipy import stats

warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", category=UserWarning)

# ── Scikit-learn ──────────────────────────────────────────────────────────────
from sklearn.calibration import CalibratedClassifierCV, calibration_curve
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    auc,
    average_precision_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import LabelEncoder, StandardScaler

# ── Optional boosting libs ────────────────────────────────────────────────────
try:
    from xgboost import XGBClassifier
    HAS_XGB = True
except ImportError:
    HAS_XGB = False

try:
    from lightgbm import LGBMClassifier
    HAS_LGB = True
except ImportError:
    HAS_LGB = False

# ── SHAP ─────────────────────────────────────────────────────────────────────
try:
    import shap
    HAS_SHAP = True
except ImportError:
    HAS_SHAP = False

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("flightflow.eda")

# ── Style ─────────────────────────────────────────────────────────────────────
PALETTE = sns.color_palette("Set2", 10)
sns.set_theme(style="whitegrid", palette=PALETTE, font_scale=1.1)
plt.rcParams.update({"figure.dpi": 130, "savefig.bbox": "tight"})

# =============================================================================
# 1. DATA LOADING
# =============================================================================

def load_data(data_dir: Path, sample_size: int) -> pd.DataFrame:
    """
    Load the flight dataset from Parquet files, falling back to CSV.
    Applies a deterministic sample to cap memory usage.
    """
    parquet_files = sorted(data_dir.glob("**/*.parquet"))
    csv_files = sorted([f for f in data_dir.glob("**/*.csv") if f.name.startswith("flights_")])

    if parquet_files:
        log.info("Loading %d Parquet files from %s …", len(parquet_files), data_dir)
        frames = []
        for f in parquet_files:
            try:
                frames.append(pd.read_parquet(f))
            except Exception as exc:
                log.warning("Skip %s: %s", f.name, exc)
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    elif csv_files:
        log.info("Loading %d CSV files from %s …", len(csv_files), data_dir)
        frames = []
        for f in csv_files:
            try:
                frames.append(pd.read_csv(f, low_memory=False))
            except Exception as exc:
                log.warning("Skip %s: %s", f.name, exc)
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    else:
        log.warning("No data files found — generating synthetic demo dataset.")
        df = _generate_synthetic(sample_size)

    if df.empty:
        log.warning("Empty dataset — using synthetic fallback.")
        df = _generate_synthetic(sample_size)

    # Sample deterministically
    if len(df) > sample_size:
        df = df.sample(n=sample_size, random_state=42).reset_index(drop=True)
        log.info("Sampled down to %d rows.", sample_size)
    else:
        log.info("Dataset size: %d rows.", len(df))

    df = _normalize_columns(df)
    return df


def _generate_synthetic(n: int = 50_000) -> pd.DataFrame:
    """
    Generate a realistic synthetic flight-delay dataset for demo purposes.
    Label: IS_DELAY (binary) — delayed ≥ 15 min.
    """
    rng = np.random.default_rng(42)
    n = min(n, 50_000)

    carriers = ["AA", "DL", "UA", "WN", "AS", "B6", "NK", "F9"]
    origins = ["ATL", "ORD", "LAX", "DFW", "DEN", "JFK", "SFO", "SEA", "LAS", "PHX"]
    day_of_week = rng.integers(1, 8, size=n)
    dep_hour = rng.integers(0, 24, size=n)
    distance = rng.integers(100, 3_000, size=n).astype(float)
    taxi_out = rng.gamma(shape=4, scale=3, size=n)
    dep_delay = rng.exponential(scale=12, size=n) * rng.choice([0, 1], size=n, p=[0.6, 0.4])
    dep_delay = np.where(dep_delay < 0, 0, dep_delay)
    arr_delay = dep_delay + rng.normal(0, 5, size=n)
    carrier_delay = rng.exponential(5, size=n) * rng.choice([0, 1], size=n, p=[0.7, 0.3])
    weather_delay = rng.exponential(3, size=n) * rng.choice([0, 1], size=n, p=[0.85, 0.15])
    nas_delay = rng.exponential(4, size=n) * rng.choice([0, 1], size=n, p=[0.75, 0.25])
    month = rng.integers(1, 13, size=n)
    day_of_month = rng.integers(1, 29, size=n)
    crs_elapsed_time = distance / rng.uniform(400, 600, size=n) * 60

    is_delay = (arr_delay >= 15).astype(int)

    df = pd.DataFrame({
        "DAY_OF_MONTH": day_of_month,
        "DAY_OF_WEEK": day_of_week,
        "MONTH": month,
        "UNIQUE_CARRIER": rng.choice(carriers, size=n),
        "ORIGIN": rng.choice(origins, size=n),
        "DEST": rng.choice(origins, size=n),
        "CRS_DEP_TIME": dep_hour * 100 + rng.integers(0, 60, size=n),
        "DEP_DELAY": dep_delay.round(1),
        "TAXI_OUT": taxi_out.round(1),
        "DISTANCE": distance,
        "CRS_ELAPSED_TIME": crs_elapsed_time.round(0),
        "CARRIER_DELAY": carrier_delay.round(1),
        "WEATHER_DELAY": weather_delay.round(1),
        "NAS_DELAY": nas_delay.round(1),
        "ARR_DELAY": arr_delay.round(1),
        "IS_DELAY": is_delay,
    })
    return df


def _normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize preprocessed snake_case schema to BTS raw format."""
    rename_map = {
        "airline": "UNIQUE_CARRIER",
        "origin_airport": "ORIGIN",
        "destination_airport": "DEST",
        "scheduled_departure": "CRS_DEP_TIME",
        "scheduled_time": "CRS_ELAPSED_TIME",
        "distance": "DISTANCE",
        "arrival_delay": "ARR_DELAY",
        "is_delayed": "IS_DELAY",
        "day": "DAY_OF_MONTH",
        "day_of_week": "DAY_OF_WEEK",
        "month": "MONTH",
    }
    existing = {k: v for k, v in rename_map.items() if k in df.columns}
    if existing:
        df = df.rename(columns=existing)
        log.info("Normalized %d columns to BTS schema.", len(existing))
    for opt in ["TAXI_OUT", "DEP_DELAY", "CARRIER_DELAY", "WEATHER_DELAY", "NAS_DELAY"]:
        if opt not in df.columns:
            df[opt] = 0.0
    if "IS_DELAY" in df.columns:
        df["IS_DELAY"] = df["IS_DELAY"].astype(int)
    return df


# =============================================================================
# 2. FEATURE ENGINEERING
# =============================================================================

TARGET = "IS_DELAY"

# Features used AFTER leakage audit:
#  - ARR_DELAY, DEP_DELAY → pure leakage (caused by delay) → EXCLUDED
#  - CARRIER_DELAY, WEATHER_DELAY, NAS_DELAY → leakage subtypes → EXCLUDED
#  - TAXI_OUT, ACTUAL_ELAPSED_TIME, AIR_TIME, WHEELS_ON → post-departure features (Section 4 fiche) → EXCLUDED
LEAKAGE_COLS = {
    "ARR_DELAY", "DEP_DELAY", "CARRIER_DELAY", "WEATHER_DELAY", "NAS_DELAY",
    "ACTUAL_ELAPSED_TIME", "AIR_TIME", "WHEELS_ON", "WHEELS_OFF", "TAXI_OUT", "TAXI_IN",
}

CATEGORICAL_COLS = ["UNIQUE_CARRIER", "ORIGIN", "DEST"]

NUMERIC_COLS = [
    "DAY_OF_MONTH", "DAY_OF_WEEK", "MONTH",
    "CRS_DEP_TIME", "DISTANCE", "CRS_ELAPSED_TIME",
]

ENGINEERED_COLS = [
    "DEP_HOUR", "DEP_MIN",
    "DEP_HOUR_SIN", "DEP_HOUR_COS",
    "DOW_SIN", "DOW_COS",
    "MONTH_SIN", "MONTH_COS",
    "SPEED_KPH",
    "IS_PEAK_HOUR", "IS_WEEKEND",
    "IS_SUMMER", "IS_WINTER",
]


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Create temporal cyclical features and domain-driven binary flags.
    Zero leakage: only uses pre-departure schedule information.
    """
    df = df.copy()

    # ── Temporal decomposition ────────────────────────────────────────────────
    crs = df["CRS_DEP_TIME"].fillna(0).astype(int)
    df["DEP_HOUR"] = crs // 100
    df["DEP_MIN"] = crs % 100

    # Cyclical encoding — avoids midnight discontinuity
    df["DEP_HOUR_SIN"] = np.sin(2 * np.pi * df["DEP_HOUR"] / 24)
    df["DEP_HOUR_COS"] = np.cos(2 * np.pi * df["DEP_HOUR"] / 24)
    df["DOW_SIN"] = np.sin(2 * np.pi * df["DAY_OF_WEEK"] / 7)
    df["DOW_COS"] = np.cos(2 * np.pi * df["DAY_OF_WEEK"] / 7)
    df["MONTH_SIN"] = np.sin(2 * np.pi * df["MONTH"] / 12)
    df["MONTH_COS"] = np.cos(2 * np.pi * df["MONTH"] / 12)

    # ── Speed proxy (schedule quality) ───────────────────────────────────────
    dist = df["DISTANCE"].fillna(0)
    elapsed = df["CRS_ELAPSED_TIME"].fillna(1).replace(0, 1)
    df["SPEED_KPH"] = (dist / elapsed * 60).round(2)

    # ── Binary flags ─────────────────────────────────────────────────────────
    df["IS_PEAK_HOUR"] = df["DEP_HOUR"].isin(range(7, 10)).astype(int)  # morning peak
    df["IS_PEAK_HOUR"] = df["IS_PEAK_HOUR"] | df["DEP_HOUR"].isin(range(16, 20)).astype(int)
    df["IS_PEAK_HOUR"] = df["IS_PEAK_HOUR"].astype(int)
    df["IS_WEEKEND"] = df["DAY_OF_WEEK"].isin([6, 7]).astype(int)
    df["IS_SUMMER"] = df["MONTH"].isin([6, 7, 8]).astype(int)
    df["IS_WINTER"] = df["MONTH"].isin([12, 1, 2]).astype(int)

    # ── Encode categoricals (frequency encoding for tree models) ─────────────
    for col in CATEGORICAL_COLS:
        if col in df.columns:
            freq = df[col].value_counts(normalize=True)
            df[f"{col}_FREQ"] = df[col].map(freq).fillna(0)

    return df


def build_feature_matrix(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.Series]:
    """
    Build the final feature matrix X and target y.
    Returns (X, y) with no leakage.
    """
    df = engineer_features(df)

    # Build feature list
    freq_encoded = [f"{c}_FREQ" for c in CATEGORICAL_COLS if f"{c}_FREQ" in df.columns]
    all_features = (
        [c for c in NUMERIC_COLS if c in df.columns]
        + ENGINEERED_COLS
        + freq_encoded
    )
    # Keep only features that exist
    feature_cols = [c for c in all_features if c in df.columns]

    X = df[feature_cols].fillna(0)
    y = df[TARGET].astype(int)

    return X, y


def temporal_split(
    df: pd.DataFrame,
    split_day: int = 24,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Temporal train/test split by day of month.
    Train: days 1–24 | Test: days 25–31.
    Prevents temporal leakage (never random split on time-series data).
    """
    if "DAY_OF_MONTH" not in df.columns:
        log.warning("DAY_OF_MONTH missing — using 80/20 tail split.")
        cutoff = int(len(df) * 0.8)
        return df.iloc[:cutoff], df.iloc[cutoff:]

    train = df[df["DAY_OF_MONTH"] <= split_day].copy()
    test = df[df["DAY_OF_MONTH"] > split_day].copy()
    log.info(
        "Temporal split: train=%d (days≤%d) | test=%d (days>%d)",
        len(train), split_day, len(test), split_day,
    )
    if len(test) == 0:
        log.warning("Test set is empty — relaxing split to day≤20.")
        train = df[df["DAY_OF_MONTH"] <= 20].copy()
        test = df[df["DAY_OF_MONTH"] > 20].copy()
    return train, test


# =============================================================================
# 3. EDA VISUALIZATIONS
# =============================================================================

def save_fig(fig: plt.Figure, path: Path, name: str) -> None:
    """Save figure and close it."""
    fpath = path / f"{name}.png"
    fig.savefig(fpath, dpi=130, bbox_inches="tight")
    plt.close(fig)
    log.info("  Saved → %s", fpath.name)


def eda_01_target_distribution(df: pd.DataFrame, out: Path) -> None:
    """EDA-01: Class imbalance overview."""
    counts = df[TARGET].value_counts()
    pct = df[TARGET].value_counts(normalize=True) * 100

    fig, axes = plt.subplots(1, 2, figsize=(12, 5))
    colors = [PALETTE[1], PALETTE[3]]

    # Bar plot
    axes[0].bar(["On-Time (0)", "Delayed (1)"], counts.values, color=colors, edgecolor="k", linewidth=0.8)
    for i, (cnt, p) in enumerate(zip(counts.values, pct.values)):
        axes[0].text(i, cnt + counts.max() * 0.01, f"{cnt:,}\n({p:.1f}%)", ha="center", fontsize=10)
    axes[0].set_title("Class Distribution (absolute counts)", fontweight="bold")
    axes[0].set_ylabel("Count")
    axes[0].yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))

    # Pie chart
    axes[1].pie(
        counts.values, labels=["On-Time", "Delayed"],
        autopct="%1.1f%%", colors=colors, startangle=90,
        wedgeprops={"edgecolor": "white", "linewidth": 1.5},
    )
    axes[1].set_title("Class Ratio", fontweight="bold")

    imbalance_ratio = counts.iloc[0] / counts.iloc[1] if counts.iloc[1] > 0 else 1
    fig.suptitle(
        f"EDA-01 | Target Distribution  (imbalance ratio = {imbalance_ratio:.1f}:1)",
        fontsize=13, fontweight="bold",
    )
    fig.tight_layout()
    save_fig(fig, out, "eda_01_target_distribution")


def eda_02_delay_by_carrier(df: pd.DataFrame, out: Path) -> None:
    """EDA-02: Delay rate per airline carrier."""
    if "UNIQUE_CARRIER" not in df.columns:
        return
    carrier_stats = (
        df.groupby("UNIQUE_CARRIER")[TARGET]
        .agg(["mean", "count"])
        .rename(columns={"mean": "delay_rate", "count": "n_flights"})
        .sort_values("delay_rate", ascending=False)
        .head(15)
    )

    fig, ax = plt.subplots(figsize=(12, 5))
    bars = ax.bar(
        carrier_stats.index, carrier_stats["delay_rate"] * 100,
        color=sns.color_palette("RdYlGn_r", len(carrier_stats)),
        edgecolor="k", linewidth=0.6,
    )
    ax.axhline(df[TARGET].mean() * 100, color="navy", linestyle="--", linewidth=1.5, label="Overall mean")
    ax.set_title("EDA-02 | Delay Rate by Carrier  (%)", fontweight="bold")
    ax.set_xlabel("Carrier")
    ax.set_ylabel("Delay Rate (%)")
    ax.legend()

    # Annotate n_flights
    for bar, (_, row) in zip(bars, carrier_stats.iterrows()):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + 0.5,
            f"n={row['n_flights']:,}",
            ha="center", va="bottom", fontsize=7,
        )
    fig.tight_layout()
    save_fig(fig, out, "eda_02_delay_by_carrier")


def eda_03_delay_by_hour(df: pd.DataFrame, out: Path) -> None:
    """EDA-03: Delay rate heatmap by hour of day × day of week."""
    if "CRS_DEP_TIME" not in df.columns:
        return

    df2 = engineer_features(df)
    if "DEP_HOUR" not in df2.columns:
        return

    pivot = (
        df2.groupby(["DEP_HOUR", "DAY_OF_WEEK"])[TARGET]
        .mean()
        .unstack(fill_value=0)
    )
    pivot.columns = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][: len(pivot.columns)]

    fig, ax = plt.subplots(figsize=(14, 7))
    sns.heatmap(
        pivot * 100, annot=True, fmt=".0f", cmap="YlOrRd",
        linewidths=0.3, ax=ax,
        cbar_kws={"label": "Delay Rate (%)"},
    )
    ax.set_title("EDA-03 | Delay Rate Heatmap: Hour × Day-of-Week", fontweight="bold")
    ax.set_xlabel("Day of Week")
    ax.set_ylabel("Departure Hour")
    fig.tight_layout()
    save_fig(fig, out, "eda_03_delay_heatmap_hour_dow")


def eda_04_delay_by_month(df: pd.DataFrame, out: Path) -> None:
    """EDA-04: Monthly delay seasonality."""
    if "MONTH" not in df.columns:
        return

    monthly = df.groupby("MONTH")[TARGET].agg(["mean", "count"])
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
              "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

    fig, ax1 = plt.subplots(figsize=(12, 5))
    ax2 = ax1.twinx()

    idx = monthly.index - 1
    ax1.bar(monthly.index, monthly["mean"] * 100, color=PALETTE[0], alpha=0.75, label="Delay Rate %")
    ax2.plot(monthly.index, monthly["count"], "o-", color=PALETTE[2], linewidth=2, label="Flight Count")

    ax1.set_xticks(range(1, 13))
    ax1.set_xticklabels(months)
    ax1.set_ylabel("Delay Rate (%)", color=PALETTE[0])
    ax2.set_ylabel("Flight Count", color=PALETTE[2])
    ax1.set_title("EDA-04 | Monthly Delay Seasonality", fontweight="bold")
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left")
    fig.tight_layout()
    save_fig(fig, out, "eda_04_delay_by_month")


def eda_05_distance_distribution(df: pd.DataFrame, out: Path) -> None:
    """EDA-05: Flight distance distribution by delay class."""
    if "DISTANCE" not in df.columns:
        return

    fig, axes = plt.subplots(1, 2, figsize=(14, 5))

    # KDE per class
    for label, grp in df.groupby(TARGET):
        name = "Delayed" if label == 1 else "On-Time"
        color = PALETTE[3] if label == 1 else PALETTE[1]
        axes[0].hist(grp["DISTANCE"].clip(0, 3000), bins=50, alpha=0.6, color=color, label=name, density=True)
    axes[0].set_title("Distance Distribution by Class", fontweight="bold")
    axes[0].set_xlabel("Distance (miles)")
    axes[0].set_ylabel("Density")
    axes[0].legend()

    # Box plot
    delay_labels = df[TARGET].map({0: "On-Time", 1: "Delayed"})
    df2 = df.copy()
    df2["CLASS"] = delay_labels
    df2.boxplot(column="DISTANCE", by="CLASS", ax=axes[1],
                boxprops=dict(color=PALETTE[0]),
                medianprops=dict(color="red", linewidth=2))
    axes[1].set_title("Distance Boxplot by Class", fontweight="bold")
    axes[1].set_xlabel("")
    axes[1].set_ylabel("Distance (miles)")
    fig.suptitle("EDA-05 | Flight Distance vs Delay", fontsize=13, fontweight="bold")
    plt.sca(axes[1])
    plt.title("")
    fig.tight_layout()
    save_fig(fig, out, "eda_05_distance_distribution")


def eda_06_taxi_out_analysis(df: pd.DataFrame, out: Path) -> None:
    """EDA-06: Taxi-out time analysis — strong delay predictor."""
    if "TAXI_OUT" not in df.columns:
        return

    df2 = df[df["TAXI_OUT"].between(0, 120)].copy()
    df2["CLASS"] = df2[TARGET].map({0: "On-Time", 1: "Delayed"})

    fig, axes = plt.subplots(1, 2, figsize=(14, 5))
    for label, grp in df2.groupby(TARGET):
        name = "Delayed" if label == 1 else "On-Time"
        color = PALETTE[3] if label == 1 else PALETTE[1]
        axes[0].hist(grp["TAXI_OUT"], bins=40, alpha=0.6, color=color, label=name, density=True)
    axes[0].set_title("Taxi-Out Distribution by Class", fontweight="bold")
    axes[0].set_xlabel("Taxi-Out (min)")
    axes[0].set_ylabel("Density")
    axes[0].legend()

    # Mean taxi-out by decile
    df2["TAXI_DECILE"] = pd.qcut(df2["TAXI_OUT"], q=10, labels=False, duplicates="drop")
    decile_delay = df2.groupby("TAXI_DECILE")[TARGET].mean() * 100
    axes[1].plot(decile_delay.index, decile_delay.values, "o-", color=PALETTE[2], linewidth=2)
    axes[1].set_title("Delay Rate vs Taxi-Out Decile", fontweight="bold")
    axes[1].set_xlabel("Taxi-Out Decile (0=shortest)")
    axes[1].set_ylabel("Delay Rate (%)")

    fig.suptitle("EDA-06 | Taxi-Out Time Analysis", fontsize=13, fontweight="bold")
    fig.tight_layout()
    save_fig(fig, out, "eda_06_taxi_out_analysis")


def eda_07_correlation_heatmap(df: pd.DataFrame, out: Path) -> None:
    """EDA-07: Pearson correlation heatmap of numeric features."""
    df2 = engineer_features(df)
    num_cols = [c for c in NUMERIC_COLS + ENGINEERED_COLS if c in df2.columns]
    num_cols = [c for c in num_cols if df2[c].dtype in [np.float64, np.int64, float, int]]

    corr = df2[num_cols + [TARGET]].corr()

    fig, ax = plt.subplots(figsize=(16, 12))
    mask = np.triu(np.ones_like(corr, dtype=bool))
    sns.heatmap(
        corr, mask=mask, annot=True, fmt=".2f", cmap="RdBu_r",
        center=0, linewidths=0.3, ax=ax, annot_kws={"size": 7},
        vmin=-1, vmax=1,
    )
    ax.set_title("EDA-07 | Pearson Correlation Heatmap", fontweight="bold", fontsize=13)
    fig.tight_layout()
    save_fig(fig, out, "eda_07_correlation_heatmap")


def eda_08_missing_values(df: pd.DataFrame, out: Path) -> None:
    """EDA-08: Missing-value audit."""
    missing = df.isnull().mean() * 100
    missing = missing[missing > 0].sort_values(ascending=False)

    if missing.empty:
        log.info("EDA-08: No missing values found — skipping plot.")
        return

    fig, ax = plt.subplots(figsize=(12, max(4, len(missing) * 0.4)))
    colors = ["red" if v > 30 else "orange" if v > 10 else "steelblue" for v in missing.values]
    ax.barh(missing.index, missing.values, color=colors)
    ax.axvline(5, color="red", linestyle="--", linewidth=1, label="5% threshold")
    ax.set_xlabel("Missing (%)")
    ax.set_title("EDA-08 | Missing Values Audit", fontweight="bold")
    ax.legend()
    fig.tight_layout()
    save_fig(fig, out, "eda_08_missing_values")


def eda_09_outlier_analysis(df: pd.DataFrame, out: Path) -> None:
    """EDA-09: Outlier detection via Z-score and IQR."""
    df2 = engineer_features(df)
    num_cols = [c for c in ["DISTANCE", "TAXI_OUT", "CRS_ELAPSED_TIME", "SPEED_KPH"] if c in df2.columns]

    if not num_cols:
        return

    fig, axes = plt.subplots(2, len(num_cols), figsize=(5 * len(num_cols), 8))
    if len(num_cols) == 1:
        axes = [[axes[0]], [axes[1]]]

    for i, col in enumerate(num_cols):
        series = df2[col].dropna()
        # Z-score
        zscores = np.abs(stats.zscore(series))
        pct_outliers = (zscores > 3).mean() * 100
        axes[0][i].hist(series.clip(series.quantile(0.01), series.quantile(0.99)), bins=50, color=PALETTE[i % 8])
        axes[0][i].set_title(f"{col}\nOutliers (|Z|>3): {pct_outliers:.1f}%", fontsize=9, fontweight="bold")
        axes[0][i].set_ylabel("Count")

        # Boxplot
        axes[1][i].boxplot(series.clip(series.quantile(0.01), series.quantile(0.99)),
                           patch_artist=True,
                           boxprops=dict(facecolor=PALETTE[i % 8], alpha=0.7))
        axes[1][i].set_title(f"{col} — IQR", fontsize=9)

    fig.suptitle("EDA-09 | Outlier Analysis (Z-Score + IQR)", fontsize=13, fontweight="bold")
    fig.tight_layout()
    save_fig(fig, out, "eda_09_outlier_analysis")


def eda_10_origin_delay_map(df: pd.DataFrame, out: Path) -> None:
    """EDA-10: Top airport delay rates (bar + comparison)."""
    if "ORIGIN" not in df.columns:
        return

    airport_stats = (
        df.groupby("ORIGIN")[TARGET]
        .agg(["mean", "count"])
        .rename(columns={"mean": "delay_rate", "count": "n_flights"})
        .query("n_flights >= 50")
        .sort_values("delay_rate", ascending=False)
        .head(20)
    )

    fig, ax = plt.subplots(figsize=(14, 6))
    colors = sns.color_palette("RdYlGn_r", len(airport_stats))
    ax.bar(airport_stats.index, airport_stats["delay_rate"] * 100, color=colors, edgecolor="k", linewidth=0.5)
    ax.axhline(df[TARGET].mean() * 100, color="navy", linestyle="--", linewidth=1.5, label="Overall mean")
    ax.set_title("EDA-10 | Delay Rate by Origin Airport (Top 20)", fontweight="bold")
    ax.set_xlabel("Origin Airport")
    ax.set_ylabel("Delay Rate (%)")
    ax.legend()
    plt.xticks(rotation=45)
    fig.tight_layout()
    save_fig(fig, out, "eda_10_origin_delay_rate")


def eda_11_cyclical_feature_viz(df: pd.DataFrame, out: Path) -> None:
    """EDA-11: Cyclical feature encoding validation (polar plots)."""
    df2 = engineer_features(df)

    fig, axes = plt.subplots(1, 3, figsize=(15, 5), subplot_kw={"projection": "polar"})

    for ax, (sin_col, cos_col, label, n_periods) in zip(axes, [
        ("DEP_HOUR_SIN", "DEP_HOUR_COS", "Hour of Day", 24),
        ("DOW_SIN", "DOW_COS", "Day of Week", 7),
        ("MONTH_SIN", "MONTH_COS", "Month", 12),
    ]):
        if sin_col not in df2.columns:
            continue
        angles = np.arctan2(df2[sin_col], df2[cos_col])
        delayed = angles[df2[TARGET] == 1]
        on_time = angles[df2[TARGET] == 0]

        ax.hist(on_time, bins=n_periods, alpha=0.5, color=PALETTE[1], label="On-Time", density=True)
        ax.hist(delayed, bins=n_periods, alpha=0.5, color=PALETTE[3], label="Delayed", density=True)
        ax.set_title(label, pad=15, fontweight="bold")

    axes[0].legend(loc="upper right", bbox_to_anchor=(1.3, 1.1))
    fig.suptitle("EDA-11 | Cyclical Feature Distribution (Polar)", fontsize=13, fontweight="bold")
    fig.tight_layout()
    save_fig(fig, out, "eda_11_cyclical_features_polar")


def eda_12_feature_importance_rf(df: pd.DataFrame, out: Path) -> None:
    """EDA-12: Quick RF feature importance for EDA insight."""
    X, y = build_feature_matrix(df)
    if len(X) > 30_000:
        X = X.iloc[:30_000]
        y = y.iloc[:30_000]

    rf = RandomForestClassifier(n_estimators=50, max_depth=8, n_jobs=-1, random_state=42)
    rf.fit(X, y)

    importance = pd.Series(rf.feature_importances_, index=X.columns).sort_values(ascending=False).head(20)

    fig, ax = plt.subplots(figsize=(12, 7))
    importance.plot(kind="barh", color=sns.color_palette("viridis", len(importance)), ax=ax)
    ax.set_title("EDA-12 | Random Forest Feature Importance (Top 20)", fontweight="bold")
    ax.set_xlabel("Importance Score")
    ax.invert_yaxis()
    fig.tight_layout()
    save_fig(fig, out, "eda_12_rf_feature_importance")


def eda_13_class_weight_analysis(df: pd.DataFrame, out: Path) -> None:
    """EDA-13: Class imbalance — effect on decision threshold."""
    pos_rate = df[TARGET].mean()
    neg_rate = 1 - pos_rate
    weight_pos = neg_rate / pos_rate if pos_rate > 0 else 1.0

    fig, axes = plt.subplots(1, 2, figsize=(12, 5))

    # Stacked bar
    categories = ["Training data", "Optimal weight (pos)"]
    values_on_time = [neg_rate * 100, 50]
    values_delayed = [pos_rate * 100, 50]
    x = np.arange(len(categories))
    axes[0].bar(x, values_on_time, label="On-Time", color=PALETTE[1], width=0.4)
    axes[0].bar(x, values_delayed, bottom=values_on_time, label="Delayed", color=PALETTE[3], width=0.4)
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(categories)
    axes[0].set_ylabel("%")
    axes[0].set_title("Class Imbalance vs Balanced Weights", fontweight="bold")
    axes[0].legend()
    axes[0].set_ylim(0, 110)

    # Threshold effect annotation
    info = (
        f"Positive rate: {pos_rate:.1%}\n"
        f"Negative rate: {neg_rate:.1%}\n"
        f"Imbalance ratio: {weight_pos:.2f}:1\n"
        f"→ class_weight='balanced'\n"
        f"→ Or scale_pos_weight={weight_pos:.2f} (XGBoost)"
    )
    axes[1].text(0.1, 0.5, info, transform=axes[1].transAxes,
                 fontsize=12, verticalalignment="center",
                 bbox=dict(boxstyle="round", facecolor="lightyellow", alpha=0.8))
    axes[1].set_axis_off()
    axes[1].set_title("Strategy Summary", fontweight="bold")

    fig.suptitle("EDA-13 | Class Imbalance Analysis", fontsize=13, fontweight="bold")
    fig.tight_layout()
    save_fig(fig, out, "eda_13_class_imbalance")


def eda_14_temporal_split_viz(df: pd.DataFrame, out: Path, split_day: int = 24) -> None:
    """EDA-14: Temporal split quality — daily flight count + delay rate."""
    if "DAY_OF_MONTH" not in df.columns:
        return

    daily = df.groupby("DAY_OF_MONTH").agg(
        n_flights=(TARGET, "count"),
        delay_rate=(TARGET, "mean"),
    )

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(14, 8), sharex=True)

    # Flight count
    train_days = daily[daily.index <= split_day]
    test_days = daily[daily.index > split_day]
    ax1.bar(train_days.index, train_days["n_flights"], color=PALETTE[1], alpha=0.8, label="Train")
    ax1.bar(test_days.index, test_days["n_flights"], color=PALETTE[3], alpha=0.8, label="Test")
    ax1.axvline(split_day + 0.5, color="black", linestyle="--", linewidth=2, label=f"Split at day {split_day}")
    ax1.set_ylabel("Flight Count")
    ax1.set_title("Daily Flight Count (Train vs Test Split)", fontweight="bold")
    ax1.legend()

    # Delay rate
    ax2.plot(train_days.index, train_days["delay_rate"] * 100, "o-", color=PALETTE[1], label="Train")
    ax2.plot(test_days.index, test_days["delay_rate"] * 100, "s-", color=PALETTE[3], label="Test")
    ax2.axvline(split_day + 0.5, color="black", linestyle="--", linewidth=2)
    ax2.axhline(df[TARGET].mean() * 100, color="grey", linestyle=":", linewidth=1, label="Overall mean")
    ax2.set_ylabel("Delay Rate (%)")
    ax2.set_xlabel("Day of Month")
    ax2.set_title("Daily Delay Rate (Temporal Stability Check)", fontweight="bold")
    ax2.legend()

    fig.suptitle(
        f"EDA-14 | Temporal Split Validation (split_day={split_day}) — "
        f"Train={len(df[df['DAY_OF_MONTH']<=split_day]):,} | "
        f"Test={len(df[df['DAY_OF_MONTH']>split_day]):,}",
        fontsize=12, fontweight="bold",
    )
    fig.tight_layout()
    save_fig(fig, out, "eda_14_temporal_split")


def run_all_eda(df: pd.DataFrame, out: Path) -> None:
    """Execute all 14 EDA visualizations."""
    log.info("=" * 60)
    log.info("RUNNING 14 EDA VISUALIZATIONS")
    log.info("=" * 60)
    eda_01_target_distribution(df, out)
    eda_02_delay_by_carrier(df, out)
    eda_03_delay_by_hour(df, out)
    eda_04_delay_by_month(df, out)
    eda_05_distance_distribution(df, out)
    eda_06_taxi_out_analysis(df, out)
    eda_07_correlation_heatmap(df, out)
    eda_08_missing_values(df, out)
    eda_09_outlier_analysis(df, out)
    eda_10_origin_delay_map(df, out)
    eda_11_cyclical_feature_viz(df, out)
    eda_12_feature_importance_rf(df, out)
    eda_13_class_weight_analysis(df, out)
    eda_14_temporal_split_viz(df, out)
    log.info("EDA complete — %d figures saved to %s", 14, out)


# =============================================================================
# 4. ML BENCHMARK
# =============================================================================

def build_models(pos_rate: float) -> Dict[str, Pipeline]:
    """
    Build 5-model benchmark dict.
    All models wrapped in sklearn Pipeline with StandardScaler.
    class_weight='balanced' or scale_pos_weight for imbalance.
    """
    neg_rate = 1 - pos_rate
    scale_pos = neg_rate / pos_rate if pos_rate > 0 else 1.0

    models: Dict[str, Pipeline] = {}

    # 1. Logistic Regression — strong baseline
    models["LogisticRegression"] = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", LogisticRegression(
            C=1.0, max_iter=1000, class_weight="balanced",
            solver="lbfgs", n_jobs=-1, random_state=42,
        )),
    ])

    # 2. Random Forest
    models["RandomForest"] = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", RandomForestClassifier(
            n_estimators=200, max_depth=12, min_samples_leaf=20,
            class_weight="balanced", n_jobs=-1, random_state=42,
        )),
    ])

    # 3. Gradient Boosting (sklearn)
    models["GradientBoosting"] = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", GradientBoostingClassifier(
            n_estimators=200, max_depth=5, learning_rate=0.05,
            subsample=0.8, min_samples_leaf=20, random_state=42,
        )),
    ])

    # 4. XGBoost (optional)
    if HAS_XGB:
        models["XGBoost"] = Pipeline([
            ("scaler", StandardScaler()),
            ("clf", XGBClassifier(
                n_estimators=300, max_depth=6, learning_rate=0.05,
                subsample=0.8, colsample_bytree=0.8,
                scale_pos_weight=scale_pos,
                use_label_encoder=False, eval_metric="logloss",
                random_state=42, n_jobs=-1, verbosity=0,
            )),
        ])

    # 5. LightGBM (optional)
    if HAS_LGB:
        models["LightGBM"] = Pipeline([
            ("scaler", StandardScaler()),
            ("clf", LGBMClassifier(
                n_estimators=300, max_depth=6, learning_rate=0.05,
                subsample=0.8, colsample_bytree=0.8,
                is_unbalance=True, random_state=42, n_jobs=-1,
                verbose=-1,
            )),
        ])

    return models


def evaluate_model(
    name: str,
    model: Pipeline,
    X_train: pd.DataFrame,
    y_train: pd.Series,
    X_test: pd.DataFrame,
    y_test: pd.Series,
) -> Dict:
    """
    Fit + evaluate a model. Returns full metric dict.
    Uses optimal F1 threshold (not fixed 0.5).
    """
    log.info("  Training %s …", name)
    model.fit(X_train, y_train)

    y_prob = model.predict_proba(X_test)[:, 1]
    y_pred_05 = (y_prob >= 0.5).astype(int)

    # Optimal threshold by F1
    thresholds = np.linspace(0.1, 0.9, 81)
    f1_scores = [f1_score(y_test, (y_prob >= t).astype(int), zero_division=0) for t in thresholds]
    opt_thr = thresholds[np.argmax(f1_scores)]
    y_pred_opt = (y_prob >= opt_thr).astype(int)

    roc_auc = roc_auc_score(y_test, y_prob)
    pr_auc = average_precision_score(y_test, y_prob)
    brier = brier_score_loss(y_test, y_prob)

    cm = confusion_matrix(y_test, y_pred_opt)
    tn, fp, fn, tp = cm.ravel() if cm.size == 4 else (0, 0, 0, 0)

    return {
        "model": name,
        "roc_auc": round(roc_auc, 4),
        "pr_auc": round(pr_auc, 4),
        "f1_opt": round(f1_score(y_test, y_pred_opt, zero_division=0), 4),
        "precision_opt": round(precision_score(y_test, y_pred_opt, zero_division=0), 4),
        "recall_opt": round(recall_score(y_test, y_pred_opt, zero_division=0), 4),
        "f1_050": round(f1_score(y_test, y_pred_05, zero_division=0), 4),
        "brier": round(brier, 4),
        "opt_threshold": round(opt_thr, 2),
        "tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn),
        "_y_prob": y_prob,
        "_y_test": y_test,
        "_model_obj": model,
        "_X_test": X_test,
        "_X_train": X_train,
    }


def run_benchmark(
    X_train: pd.DataFrame, y_train: pd.Series,
    X_test: pd.DataFrame, y_test: pd.Series,
) -> List[Dict]:
    """Train and evaluate all models. Return list of result dicts."""
    pos_rate = y_train.mean()
    models = build_models(pos_rate)

    results = []
    for name, model in models.items():
        try:
            res = evaluate_model(name, model, X_train, y_train, X_test, y_test)
            results.append(res)
            log.info(
                "    ✓ %s | ROC-AUC=%.4f | PR-AUC=%.4f | F1*=%.4f | Thr=%.2f",
                name, res["roc_auc"], res["pr_auc"], res["f1_opt"], res["opt_threshold"],
            )
        except Exception as exc:
            log.error("    ✗ %s failed: %s", name, exc)

    return sorted(results, key=lambda r: r["roc_auc"], reverse=True)


def print_benchmark_table(results: List[Dict]) -> None:
    """Pretty-print benchmark table to console."""
    cols = ["model", "roc_auc", "pr_auc", "f1_opt", "precision_opt", "recall_opt", "brier", "opt_threshold"]
    public = [{k: r[k] for k in cols} for r in results]
    df = pd.DataFrame(public)
    print("\n" + "=" * 80)
    print("BENCHMARK RESULTS (sorted by ROC-AUC)")
    print("=" * 80)
    print(df.to_string(index=False))
    print("=" * 80)


# =============================================================================
# 5. ML VISUALIZATIONS
# =============================================================================

def ml_01_roc_curves(results: List[Dict], out: Path) -> None:
    """ML-01: ROC curves for all models."""
    fig, ax = plt.subplots(figsize=(9, 7))
    ax.plot([0, 1], [0, 1], "k--", linewidth=1, label="Random (AUC=0.50)")

    for i, res in enumerate(results):
        fpr, tpr, _ = roc_curve(res["_y_test"], res["_y_prob"])
        ax.plot(fpr, tpr, linewidth=2, color=PALETTE[i % 8],
                label=f"{res['model']} (AUC={res['roc_auc']:.4f})")

    ax.set_title("ML-01 | ROC Curves — All Models", fontweight="bold")
    ax.set_xlabel("False Positive Rate")
    ax.set_ylabel("True Positive Rate")
    ax.legend(loc="lower right")
    fig.tight_layout()
    save_fig(fig, out, "ml_01_roc_curves")


def ml_02_pr_curves(results: List[Dict], out: Path) -> None:
    """ML-02: Precision-Recall curves (better metric for imbalanced data)."""
    fig, ax = plt.subplots(figsize=(9, 7))

    for i, res in enumerate(results):
        prec, rec, _ = precision_recall_curve(res["_y_test"], res["_y_prob"])
        ap = res["pr_auc"]
        ax.plot(rec, prec, linewidth=2, color=PALETTE[i % 8],
                label=f"{res['model']} (AP={ap:.4f})")

    # Baseline: random classifier
    baseline = results[0]["_y_test"].mean()
    ax.axhline(baseline, color="k", linestyle="--", linewidth=1, label=f"Random (AP={baseline:.4f})")
    ax.set_title("ML-02 | Precision-Recall Curves — All Models", fontweight="bold")
    ax.set_xlabel("Recall")
    ax.set_ylabel("Precision")
    ax.legend(loc="upper right")
    fig.tight_layout()
    save_fig(fig, out, "ml_02_pr_curves")


def ml_03_confusion_matrices(results: List[Dict], out: Path) -> None:
    """ML-03: Confusion matrices at optimal threshold."""
    n = len(results)
    ncols = min(n, 3)
    nrows = (n + ncols - 1) // ncols

    fig, axes = plt.subplots(nrows, ncols, figsize=(6 * ncols, 5 * nrows))
    if n == 1:
        axes = [[axes]]
    elif nrows == 1:
        axes = [axes]

    for idx, res in enumerate(results):
        row, col = divmod(idx, ncols)
        ax = axes[row][col]
        cm = np.array([[res["tn"], res["fp"]], [res["fn"], res["tp"]]])
        sns.heatmap(
            cm, annot=True, fmt=",d", cmap="Blues",
            xticklabels=["Pred: On-Time", "Pred: Delayed"],
            yticklabels=["True: On-Time", "True: Delayed"],
            ax=ax, cbar=False,
        )
        ax.set_title(
            f"{res['model']}\nF1={res['f1_opt']:.3f} @ thr={res['opt_threshold']:.2f}",
            fontweight="bold",
        )

    # Hide unused subplots
    for idx in range(n, nrows * ncols):
        row, col = divmod(idx, ncols)
        axes[row][col].set_visible(False)

    fig.suptitle("ML-03 | Confusion Matrices at Optimal Threshold", fontsize=13, fontweight="bold")
    fig.tight_layout()
    save_fig(fig, out, "ml_03_confusion_matrices")


def ml_04_threshold_analysis(results: List[Dict], out: Path) -> None:
    """ML-04: Precision/Recall/F1 vs threshold for best model."""
    best = results[0]  # sorted by ROC-AUC
    y_test = best["_y_test"]
    y_prob = best["_y_prob"]

    thresholds = np.linspace(0.05, 0.95, 91)
    precisions, recalls, f1s = [], [], []
    for t in thresholds:
        y_pred = (y_prob >= t).astype(int)
        precisions.append(precision_score(y_test, y_pred, zero_division=0))
        recalls.append(recall_score(y_test, y_pred, zero_division=0))
        f1s.append(f1_score(y_test, y_pred, zero_division=0))

    opt_idx = np.argmax(f1s)

    fig, ax = plt.subplots(figsize=(12, 6))
    ax.plot(thresholds, precisions, linewidth=2, color=PALETTE[0], label="Precision")
    ax.plot(thresholds, recalls, linewidth=2, color=PALETTE[1], label="Recall")
    ax.plot(thresholds, f1s, linewidth=2.5, color=PALETTE[3], label="F1-Score", linestyle="--")
    ax.axvline(thresholds[opt_idx], color="red", linestyle=":", linewidth=2,
               label=f"Optimal thr={thresholds[opt_idx]:.2f} (F1={f1s[opt_idx]:.3f})")
    ax.set_title(f"ML-04 | Threshold Analysis — {best['model']}", fontweight="bold")
    ax.set_xlabel("Decision Threshold")
    ax.set_ylabel("Score")
    ax.legend()
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    fig.tight_layout()
    save_fig(fig, out, "ml_04_threshold_analysis")


def ml_05_calibration_curves(results: List[Dict], out: Path) -> None:
    """ML-05: Calibration curves — reliability diagrams."""
    fig, ax = plt.subplots(figsize=(9, 7))
    ax.plot([0, 1], [0, 1], "k--", linewidth=1, label="Perfectly calibrated")

    for i, res in enumerate(results):
        try:
            fraction_of_positives, mean_predicted_value = calibration_curve(
                res["_y_test"], res["_y_prob"], n_bins=10, strategy="uniform",
            )
            ax.plot(
                mean_predicted_value, fraction_of_positives,
                "o-", linewidth=2, color=PALETTE[i % 8],
                label=f"{res['model']} (Brier={res['brier']:.4f})",
            )
        except Exception:
            pass

    ax.set_title("ML-05 | Calibration Curves (Reliability Diagrams)", fontweight="bold")
    ax.set_xlabel("Mean Predicted Probability")
    ax.set_ylabel("Fraction of Positives")
    ax.legend(loc="upper left")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    fig.tight_layout()
    save_fig(fig, out, "ml_05_calibration_curves")


def ml_06_benchmark_heatmap(results: List[Dict], out: Path) -> None:
    """ML-06: Metric heatmap comparing all models."""
    metrics = ["roc_auc", "pr_auc", "f1_opt", "precision_opt", "recall_opt", "brier"]
    metric_labels = ["ROC-AUC", "PR-AUC", "F1*", "Precision*", "Recall*", "Brier↓"]

    data = []
    model_names = []
    for res in results:
        # Invert Brier (lower is better → scale as 1-brier for display)
        row = [res[m] if m != "brier" else 1 - res[m] for m in metrics]
        data.append(row)
        model_names.append(res["model"])

    df_heat = pd.DataFrame(data, index=model_names, columns=metric_labels)

    fig, ax = plt.subplots(figsize=(12, max(4, len(model_names) * 1.2)))
    sns.heatmap(
        df_heat, annot=True, fmt=".3f", cmap="RdYlGn",
        linewidths=0.5, ax=ax, vmin=0, vmax=1,
    )
    ax.set_title(
        "ML-06 | Model Benchmark Heatmap\n"
        "(Brier displayed as 1−Brier, higher=better for all metrics)",
        fontweight="bold",
    )
    fig.tight_layout()
    save_fig(fig, out, "ml_06_benchmark_heatmap")


def ml_07_cost_optimization(
    results: List[Dict],
    out: Path,
    cost_fp: float = 150.0,
    cost_fn: float = 2500.0,
) -> None:
    """
    ML-07: Financial cost curve vs decision threshold (Airport Business Loss Matrix).
    Section 4 & 8 de la Fiche Projet : Interprétation économique des Faux Positifs vs Faux Négatifs.
    - Faux Positif (FP) = Fausse alerte opérationnelle (~$150 : personnel mobilisé, passerelle tampon).
    - Faux Négatif (FN) = Retard critique non anticipé (~$2,500 : indemnisation passagers, correspondances manquées, effet domino).
    """
    fig, ax = plt.subplots(figsize=(11, 6))
    thresholds = np.linspace(0.05, 0.95, 91)

    for i, res in enumerate(results):
        y_test = res.get("_y_test")
        y_prob = res.get("_y_prob")
        if y_test is None or y_prob is None:
            continue

        costs = []
        n_samples = len(y_test)
        y_test_arr = np.array(y_test)

        for t in thresholds:
            pred = (y_prob >= t).astype(int)
            fp = np.sum((pred == 1) & (y_test_arr == 0))
            fn = np.sum((pred == 0) & (y_test_arr == 1))
            total_cost_per_flight = (fp * cost_fp + fn * cost_fn) / n_samples
            costs.append(total_cost_per_flight)

        costs = np.array(costs)
        min_idx = np.argmin(costs)
        best_t = thresholds[min_idx]
        min_cost = costs[min_idx]
        cost_05 = costs[np.argmin(np.abs(thresholds - 0.5))]
        savings_pct = ((cost_05 - min_cost) / cost_05 * 100.0) if cost_05 > 0 else 0.0

        res["min_cost_threshold"] = round(float(best_t), 2)
        res["cost_per_flight_min"] = round(float(min_cost), 2)
        res["cost_savings_pct"] = round(float(savings_pct), 1)

        color = PALETTE[i % len(PALETTE)]
        ax.plot(
            thresholds, costs,
            linewidth=2.2, color=color,
            label=f"{res['model']} (Min: ${min_cost:.1f}/vol à t*={best_t:.2f}, -{savings_pct:.1f}%)"
        )
        ax.scatter([best_t], [min_cost], color=color, s=70, zorder=5)

    ax.axvline(x=0.5, color="gray", linestyle="--", linewidth=1.5, alpha=0.8, label="Seuil Standard (t = 0.50)")
    ax.set_title(
        f"ML-07 | Matrice de Coûts Financiers Aériens & Optimisation du Seuil Décisionnel\n"
        f"(Coût FP = ${cost_fp:.0f} | Coût FN = ${cost_fn:.0f} — Section 4 & 8 Fiche Projet)",
        fontweight="bold",
    )
    ax.set_xlabel("Seuil de Décision de Classification (τ)")
    ax.set_ylabel("Coût Moyen par Vol ($ / vol)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2, frameon=True)
    ax.grid(True, linestyle=":", alpha=0.6)
    fig.tight_layout()
    save_fig(fig, out, "ml_07_cost_optimization")


# =============================================================================
# 6. XAI — SHAP INTERPRETABILITY
# =============================================================================

def xai_shap(results: List[Dict], out: Path, max_shap_samples: int = 2000) -> None:
    """
    XAI: SHAP TreeExplainer for the best tree-based model.
    Produces: Beeswarm (summary), Waterfall (single prediction), Dependence plots.
    Falls back to LinearExplainer for LR if no tree model available.
    """
    if not HAS_SHAP:
        log.warning("SHAP not installed — skipping XAI section.")
        return

    log.info("=" * 60)
    log.info("XAI — SHAP INTERPRETABILITY")
    log.info("=" * 60)

    # Find best tree-based model
    best_res = None
    for res in results:
        clf = res["_model_obj"].named_steps.get("clf")
        if isinstance(clf, (RandomForestClassifier, GradientBoostingClassifier)):
            best_res = res
            break

    # Try XGBoost
    if best_res is None and HAS_XGB:
        from xgboost import XGBClassifier
        for res in results:
            clf = res["_model_obj"].named_steps.get("clf")
            if isinstance(clf, XGBClassifier):
                best_res = res
                break

    # Try LightGBM
    if best_res is None and HAS_LGB:
        from lightgbm import LGBMClassifier
        for res in results:
            clf = res["_model_obj"].named_steps.get("clf")
            if isinstance(clf, LGBMClassifier):
                best_res = res
                break

    # Fallback to best model available
    if best_res is None:
        best_res = results[0]

    model_name = best_res["model"]
    pipeline = best_res["_model_obj"]
    X_test = best_res["_X_test"]
    X_train = best_res["_X_train"]

    # Apply pipeline preprocessing (all steps except last)
    prep_steps = list(pipeline.steps[:-1])
    if prep_steps:
        from sklearn.pipeline import Pipeline as SKPipeline
        prep = SKPipeline(prep_steps)
        prep.fit(X_train)
        X_test_transformed = prep.transform(X_test)
        X_train_transformed = prep.transform(X_train)
        X_test_df = pd.DataFrame(X_test_transformed, columns=X_test.columns)
        X_train_df = pd.DataFrame(X_train_transformed, columns=X_train.columns)
    else:
        X_test_df = X_test.copy()
        X_train_df = X_train.copy()

    # Sample for SHAP
    n_shap = min(max_shap_samples, len(X_test_df))
    X_shap = X_test_df.sample(n=n_shap, random_state=42).reset_index(drop=True)

    clf = pipeline.named_steps["clf"]

    log.info("Computing SHAP values for %s on %d samples …", model_name, n_shap)
    try:
        explainer = shap.TreeExplainer(clf)
        shap_values = explainer.shap_values(X_shap)

        # For binary classification, shap_values may be a list [class0, class1]
        if isinstance(shap_values, list) and len(shap_values) == 2:
            sv = shap_values[1]  # positive class
        else:
            sv = shap_values

        # ── Beeswarm (SHAP Summary Plot) ─────────────────────────────────────
        log.info("  Generating SHAP Beeswarm …")
        fig, ax = plt.subplots(figsize=(12, 8))
        shap.summary_plot(sv, X_shap, show=False, plot_type="dot",
                          max_display=20, color_bar=True)
        plt.title(f"XAI-01 | SHAP Beeswarm — {model_name}\n(Top 20 features)", fontweight="bold")
        plt.tight_layout()
        plt.savefig(out / "xai_01_shap_beeswarm.png", dpi=130, bbox_inches="tight")
        plt.close()
        log.info("  Saved → xai_01_shap_beeswarm.png")

        # ── Bar plot (mean |SHAP|) ────────────────────────────────────────────
        log.info("  Generating SHAP Bar plot …")
        fig, ax = plt.subplots(figsize=(12, 8))
        shap.summary_plot(sv, X_shap, show=False, plot_type="bar", max_display=20)
        plt.title(f"XAI-02 | SHAP Feature Importance — {model_name}", fontweight="bold")
        plt.tight_layout()
        plt.savefig(out / "xai_02_shap_bar.png", dpi=130, bbox_inches="tight")
        plt.close()
        log.info("  Saved → xai_02_shap_bar.png")

        # ── Waterfall (single prediction explanation) ─────────────────────────
        log.info("  Generating SHAP Waterfall …")
        try:
            exp = shap.Explanation(
                values=sv[0],
                base_values=explainer.expected_value[1] if isinstance(explainer.expected_value, list)
                            else explainer.expected_value,
                data=X_shap.iloc[0].values,
                feature_names=list(X_shap.columns),
            )
            fig, ax = plt.subplots(figsize=(12, 8))
            shap.waterfall_plot(exp, show=False, max_display=15)
            plt.title(f"XAI-03 | SHAP Waterfall — {model_name} (sample #0)", fontweight="bold")
            plt.tight_layout()
            plt.savefig(out / "xai_03_shap_waterfall.png", dpi=130, bbox_inches="tight")
            plt.close()
            log.info("  Saved → xai_03_shap_waterfall.png")
        except Exception as exc:
            log.warning("Waterfall plot skipped: %s", exc)

        # ── Dependence plots (top 2 features) ────────────────────────────────
        mean_abs_shap = np.abs(sv).mean(axis=0)
        top_features = X_shap.columns[np.argsort(mean_abs_shap)[::-1][:2]].tolist()

        for k, feat in enumerate(top_features):
            log.info("  Generating SHAP Dependence for '%s' …", feat)
            try:
                fig, ax = plt.subplots(figsize=(10, 6))
                shap.dependence_plot(
                    feat, sv, X_shap,
                    interaction_index="auto",
                    show=False, ax=ax,
                )
                ax.set_title(
                    f"XAI-0{4+k} | SHAP Dependence — {feat} ({model_name})",
                    fontweight="bold",
                )
                plt.tight_layout()
                plt.savefig(out / f"xai_0{4+k}_shap_dependence_{feat}.png", dpi=130, bbox_inches="tight")
                plt.close()
                log.info("  Saved → xai_0%d_shap_dependence_%s.png", 4+k, feat)
            except Exception as exc:
                log.warning("Dependence plot for %s skipped: %s", feat, exc)

    except Exception as exc:
        log.error("SHAP TreeExplainer failed (%s) — trying KernelExplainer fallback.", exc)
        try:
            background = shap.sample(X_shap, 100)
            explainer = shap.KernelExplainer(clf.predict_proba, background)
            sv = explainer.shap_values(X_shap[:200], nsamples=100)
            if isinstance(sv, list):
                sv = sv[1]
            fig, ax = plt.subplots(figsize=(12, 8))
            shap.summary_plot(sv, X_shap[:200], show=False, max_display=15)
            plt.title(f"XAI-01 | SHAP Summary (KernelExplainer) — {model_name}", fontweight="bold")
            plt.tight_layout()
            plt.savefig(out / "xai_01_shap_beeswarm.png", dpi=130, bbox_inches="tight")
            plt.close()
            log.info("  SHAP KernelExplainer fallback saved.")
        except Exception as exc2:
            log.error("SHAP fallback also failed: %s", exc2)


# =============================================================================
# 7. REPORT WRITER
# =============================================================================

def write_report(
    df: pd.DataFrame,
    results: List[Dict],
    out_dir: Path,
    split_day: int,
    sample_size: int,
) -> None:
    """Write text summary report."""
    report_path = out_dir / "eda_report.txt"
    best = results[0] if results else {}

    with open(report_path, "w", encoding="utf-8") as f:
        f.write("=" * 70 + "\n")
        f.write("FLIGHTFLOW INTELLIGENCE — WEEK 3 EDA + ML REPORT\n")
        f.write("=" * 70 + "\n\n")

        f.write(f"Dataset: {len(df):,} rows × {len(df.columns)} columns\n")
        f.write(f"Sample size cap: {sample_size:,}\n")
        f.write(f"Temporal split: days ≤ {split_day} → TRAIN | days > {split_day} → TEST\n\n")

        f.write("TARGET DISTRIBUTION\n")
        f.write("-" * 40 + "\n")
        counts = df[TARGET].value_counts()
        for label, cnt in counts.items():
            f.write(f"  {'Delayed' if label==1 else 'On-Time'}: {cnt:,} ({cnt/len(df)*100:.1f}%)\n")
        f.write(f"  Imbalance ratio: {counts.iloc[0]/counts.iloc[1]:.1f}:1\n\n")

        f.write("FEATURE ENGINEERING\n")
        f.write("-" * 40 + "\n")
        f.write("  Leakage columns EXCLUDED: " + ", ".join(LEAKAGE_COLS) + "\n")
        f.write(f"  Engineered features: {len(ENGINEERED_COLS)}\n")
        f.write("  Cyclical encoding: DEP_HOUR, DAY_OF_WEEK, MONTH\n")
        f.write("  Frequency encoding: UNIQUE_CARRIER, ORIGIN, DEST\n\n")

        f.write("ML BENCHMARK RESULTS\n")
        f.write("-" * 40 + "\n")
        for res in results:
            f.write(
                f"  {res['model']:25s} | ROC-AUC={res['roc_auc']:.4f}"
                f" | PR-AUC={res['pr_auc']:.4f}"
                f" | F1*={res['f1_opt']:.4f}"
                f" | Thr={res['opt_threshold']:.2f}\n"
            )

        if best:
            f.write(f"\nBEST MODEL: {best.get('model', 'N/A')}\n")
            f.write(f"  ROC-AUC={best.get('roc_auc', 0):.4f}\n")
            f.write(f"  PR-AUC={best.get('pr_auc', 0):.4f}\n")
            f.write(f"  F1 at optimal threshold={best.get('f1_opt', 0):.4f}\n")
            f.write(f"  Optimal threshold={best.get('opt_threshold', 0.5):.2f}\n")
            f.write(f"  Brier score={best.get('brier', 0):.4f}\n")
            f.write(f"  TP={best.get('tp',0):,} | FP={best.get('fp',0):,} | "
                    f"FN={best.get('fn',0):,} | TN={best.get('tn',0):,}\n")

    log.info("Report saved → %s", report_path)


def save_benchmark_csv(results: List[Dict], out_dir: Path) -> None:
    """Save benchmark metrics to CSV."""
    public_keys = [
        "model", "roc_auc", "pr_auc", "f1_opt", "precision_opt", "recall_opt",
        "f1_050", "brier", "opt_threshold", "tp", "fp", "fn", "tn",
    ]
    rows = [{k: r.get(k) for k in public_keys} for r in results]
    df_out = pd.DataFrame(rows)
    csv_path = out_dir / "benchmark_results.csv"
    df_out.to_csv(csv_path, index=False)
    log.info("Benchmark CSV saved → %s", csv_path)


# =============================================================================
# 8. MAIN
# =============================================================================

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="FlightFlow Intelligence — Week 3 EDA + ML + XAI Analysis",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--data-dir", default="data", help="Root directory containing Parquet/CSV files")
    p.add_argument("--output-dir", default="docs", help="Root output directory (figures go to <output-dir>/figures/)")
    p.add_argument("--sample-size", type=int, default=100_000, help="Max rows to load (default: 100 000)")
    p.add_argument("--split-day", type=int, default=24, help="Temporal split day (default: 24)")
    p.add_argument("--skip-eda", action="store_true", help="Skip EDA visualizations")
    p.add_argument("--skip-ml", action="store_true", help="Skip ML benchmark")
    p.add_argument("--skip-shap", action="store_true", help="Skip SHAP XAI")
    p.add_argument("--shap-samples", type=int, default=2000, help="SHAP sample size (default: 2000)")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    data_dir = Path(args.data_dir)
    out_root = Path(args.output_dir)
    fig_dir = out_root / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    out_root.mkdir(parents=True, exist_ok=True)

    log.info("=" * 60)
    log.info("FlightFlow Intelligence — Week 3 | EDA + ML + XAI")
    log.info("=" * 60)
    log.info("Data dir   : %s", data_dir.resolve())
    log.info("Output dir : %s", out_root.resolve())
    log.info("Sample size: %d", args.sample_size)
    log.info("Split day  : %d", args.split_day)

    # ── Load Data ─────────────────────────────────────────────────────────────
    df = load_data(data_dir, args.sample_size)

    # ── EDA ───────────────────────────────────────────────────────────────────
    if not args.skip_eda:
        run_all_eda(df, fig_dir)

    # ── ML Benchmark ──────────────────────────────────────────────────────────
    if not args.skip_ml:
        log.info("=" * 60)
        log.info("ML BENCHMARK — 5 MODELS")
        log.info("=" * 60)

        df_eng = engineer_features(df)
        train_df, test_df = temporal_split(df_eng, split_day=args.split_day)

        if len(test_df) < 100:
            log.error("Test set too small (%d rows). Adjust --split-day.", len(test_df))
            sys.exit(1)

        X_train, y_train = build_feature_matrix(train_df)
        X_test, y_test = build_feature_matrix(test_df)
        log.info("Train: %d rows | Test: %d rows", len(X_train), len(X_test))
        log.info("Features: %d", len(X_train.columns))
        log.info("Positive rate — train=%.3f | test=%.3f", y_train.mean(), y_test.mean())

        results = run_benchmark(X_train, y_train, X_test, y_test)

        if results:
            print_benchmark_table(results)
            save_benchmark_csv(results, out_root)
            write_report(df, results, out_root, args.split_day, args.sample_size)

            # ── ML plots ──────────────────────────────────────────────────────
            log.info("=" * 60)
            log.info("GENERATING ML VISUALIZATIONS")
            log.info("=" * 60)
            ml_01_roc_curves(results, fig_dir)
            ml_02_pr_curves(results, fig_dir)
            ml_03_confusion_matrices(results, fig_dir)
            ml_04_threshold_analysis(results, fig_dir)
            ml_05_calibration_curves(results, fig_dir)
            ml_06_benchmark_heatmap(results, fig_dir)
            ml_07_cost_optimization(results, fig_dir)

            # ── SHAP XAI ──────────────────────────────────────────────────────
            if not args.skip_shap:
                xai_shap(results, fig_dir, max_shap_samples=args.shap_samples)

    log.info("=" * 60)
    log.info("Week 3 Analysis COMPLETE")
    log.info("Figures → %s", fig_dir.resolve())
    log.info("Results → %s", out_root.resolve())
    log.info("=" * 60)


if __name__ == "__main__":
    main()
