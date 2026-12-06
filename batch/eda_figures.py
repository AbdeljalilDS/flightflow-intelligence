#!/usr/bin/env python3
"""
FlightFlow Intelligence — Figures de l'analyse exploratoire (EDA).

Lit les agrégats produits par batch/eda_spark.py (docs/eda/eda_stats.json) et
trace les figures utilisées dans le rapport (docs/figures/eda_spark_*.png).
Ce script ne fait que du dessin : tous les calculs ont été faits par Spark SQL.

  python batch/eda_figures.py --stats docs/eda/eda_stats.json --out docs/figures
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

# Palette (bleu = série principale ; orange / vert d'eau = périodes)
BLUE = "#257de0"
ORANGE = "#f47230"
AQUA = "#00b894"
GREY = "#8a8a8a"
TEXT = "#191919"
SPLIT_COLORS = {"train": BLUE, "validation": ORANGE, "test": AQUA}
SPLIT_LABELS = {"train": "entraînement", "validation": "validation", "test": "test"}
DOW = ["lun", "mar", "mer", "jeu", "ven", "sam", "dim"]


def _style() -> None:
    plt.rcParams.update({
        "font.size": 9, "axes.titlesize": 10, "axes.titleweight": "bold",
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.edgecolor": "#bbbbbb", "axes.labelcolor": TEXT,
        "xtick.color": TEXT, "ytick.color": TEXT,
        "axes.grid": True, "grid.color": "#e6e6e6", "grid.linewidth": 0.6,
        "axes.axisbelow": True, "savefig.dpi": 200, "savefig.bbox": "tight",
    })


def _global_rate(stats: dict) -> float:
    return next(t["pct"] for t in stats["target"] if t["is_delayed"] == 1)


def _ref_line(ax, rate: float, horizontal: bool = True) -> None:
    kw = dict(color=GREY, linestyle="--", linewidth=1)
    (ax.axhline if horizontal else ax.axvline)(rate, **kw)


def fig_target(stats: dict, out: Path) -> Path:
    """Répartition de la cible et histogramme du retard à l'arrivée."""
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 2.9), gridspec_kw={"width_ratios": [1, 2.4]})
    t = stats["target"]
    labels = ["à l'heure\n(< 15 min)", "en retard\n(≥ 15 min)"]
    vals = [r["flights"] for r in t]
    bars = a1.bar(labels, vals, color=[GREY, BLUE], width=0.6)
    for b, r in zip(bars, t):
        a1.text(b.get_x() + b.get_width() / 2, b.get_height(),
                f"{r['flights']:,}\n{r['pct']:.1f} %".replace(",", " "),
                ha="center", va="bottom", fontsize=8)
    a1.set_title("Cible is_delayed")
    a1.set_ylabel("vols")
    a1.set_ylim(0, max(vals) * 1.25)
    a1.grid(axis="x", visible=False)

    h = stats["arrival_delay_histogram"]
    x = [r["bin_start"] for r in h]
    y = [r["flights"] for r in h]
    cols = [BLUE if v >= 15 else GREY for v in x]
    a2.bar([v + 2.5 for v in x], y, width=4.4, color=cols)
    a2.axvline(15, color=ORANGE, linewidth=1.5)
    a2.text(17, max(y) * 0.92, "seuil 15 min", color=TEXT, fontsize=8)
    a2.set_title("Retard à l'arrivée (classes de 5 min, bornées à −60 et 180)")
    a2.set_xlabel("minutes (négatif = arrivée en avance)")
    a2.set_ylabel("vols")
    a2.grid(axis="x", visible=False)
    p = out / "eda_spark_01_cible_retard.png"
    fig.savefig(p)
    plt.close(fig)
    return p


def fig_daily(stats: dict, out: Path) -> Path:
    """Taux de retard par jour de janvier, coloré par période du découpage."""
    fig, ax = plt.subplots(figsize=(9, 2.8))
    splits = stats["splits"]

    def split_of(day: int) -> str:
        return next(s["split"] for s in splits if s["first_day"] <= day <= s["last_day"])

    days = stats["by_day"]
    for s in splits:
        sub = [d for d in days if split_of(d["day"]) == s["split"]]
        ax.bar([d["day"] for d in sub], [d["delay_rate_pct"] for d in sub], width=0.75,
               color=SPLIT_COLORS[s["split"]],
               label=f"{SPLIT_LABELS[s['split']]} (j. {s['first_day']}-{s['last_day']}) : "
                     f"{s['delay_rate_pct']:.1f} %")
        ax.hlines(s["delay_rate_pct"], s["first_day"] - 0.4, s["last_day"] + 0.4,
                  colors=TEXT, linewidth=1)
    ax.set_xticks(range(1, 32, 2))
    ax.set_xlabel("jour de janvier 2022")
    ax.set_ylabel("vols en retard (%)")
    ax.set_title("Taux de retard par jour et découpage chronologique (trait noir = moyenne de la période)")
    ax.legend(frameon=False, fontsize=8, loc="upper right")
    ax.grid(axis="x", visible=False)
    p = out / "eda_spark_02_retard_par_jour.png"
    fig.savefig(p)
    plt.close(fig)
    return p


def fig_hour_dow(stats: dict, out: Path, min_flights: int = 500) -> Path:
    """Taux de retard par heure de départ prévue et par jour de la semaine."""
    g = _global_rate(stats)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 2.8), gridspec_kw={"width_ratios": [2.3, 1]})
    hours = [r for r in stats["by_dep_hour"] if r["flights"] >= min_flights]
    a1.bar([r["dep_hour"] for r in hours], [r["delay_rate_pct"] for r in hours], color=BLUE, width=0.75)
    _ref_line(a1, g)
    a1.set_xticks([r["dep_hour"] for r in hours])
    a1.set_xlabel(f"heure de départ prévue (heures avec ≥ {min_flights} vols)")
    a1.set_ylabel("vols en retard (%)")
    a1.set_title("Par heure de départ prévue")
    a1.grid(axis="x", visible=False)

    dow = stats["by_day_of_week"]
    a2.bar([DOW[r["day_of_week"] - 1] for r in dow], [r["delay_rate_pct"] for r in dow], color=BLUE, width=0.65)
    _ref_line(a2, g)
    a2.set_title("Par jour de la semaine")
    a2.grid(axis="x", visible=False)
    fig.text(0.99, -0.02, f"tirets : taux global {g:.2f} %", ha="right", fontsize=8, color=GREY)
    p = out / "eda_spark_03_heure_semaine.png"
    fig.savefig(p)
    plt.close(fig)
    return p


def fig_categories(stats: dict, out: Path) -> Path:
    """Taux de retard par compagnie et par aéroport d'origine (15 plus fréquentés)."""
    g = _global_rate(stats)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 3.3), gridspec_kw={"width_ratios": [1, 2.4]})
    al = stats["by_airline"]
    a1.bar([r["airline"] for r in al], [r["delay_rate_pct"] for r in al], color=BLUE, width=0.6)
    for r in al:
        a1.text(r["airline"], r["delay_rate_pct"] / 2, f"{r['flights']:,}\nvols".replace(",", " "),
                ha="center", va="center", fontsize=7.5, color="white")
    _ref_line(a1, g)
    a1.set_ylim(0, 27)
    a1.set_ylabel("vols en retard (%)")
    a1.set_title("Par compagnie")
    a1.grid(axis="x", visible=False)

    org = sorted(stats["by_origin_top15"], key=lambda r: r["delay_rate_pct"])
    a2.barh([f"{r['origin_airport']} ({r['flights']:,})".replace(",", " ") for r in org],
            [r["delay_rate_pct"] for r in org], color=BLUE, height=0.7)
    _ref_line(a2, g, horizontal=False)
    a2.set_xlabel("vols en retard (%)")
    a2.set_title("15 aéroports d'origine les plus fréquentés (nb de vols)")
    a2.grid(axis="y", visible=False)
    a2.tick_params(axis="y", labelsize=7.5)
    p = out / "eda_spark_04_compagnies_aeroports.png"
    fig.savefig(p)
    plt.close(fig)
    return p


def fig_numeric(stats: dict, out: Path) -> Path:
    """Taux de retard par tranche de distance et matrice de corrélation (Pearson)."""
    g = _global_rate(stats)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 3.2), gridspec_kw={"width_ratios": [1.3, 1]})
    db = stats["by_distance_bin"]
    a1.bar([r["distance_bin"] for r in db], [r["delay_rate_pct"] for r in db], color=BLUE, width=0.65)
    _ref_line(a1, g)
    a1.tick_params(axis="x", labelsize=7.5)
    a1.set_xlabel("distance (miles)")
    a1.set_ylabel("vols en retard (%)")
    a1.set_title("Par tranche de distance")
    a1.grid(axis="x", visible=False)

    c = stats["correlations"]
    names = {"distance": "distance", "scheduled_time": "durée prévue", "dep_hour": "heure dép.",
             "day_of_week": "jour sem.", "day": "jour du mois", "is_delayed": "is_delayed"}
    m = c["matrix"]
    im = a2.imshow(m, cmap="RdBu_r", vmin=-1, vmax=1)
    lbl = [names[x] for x in c["columns"]]
    a2.set_xticks(range(len(lbl)), lbl, rotation=45, ha="right", fontsize=7.5)
    a2.set_yticks(range(len(lbl)), lbl, fontsize=7.5)
    for i in range(len(m)):
        for j in range(len(m)):
            a2.text(j, i, f"{m[i][j] + 0.0:.2f}".replace("-0.00", "0.00"), ha="center", va="center", fontsize=6.5,
                    color="white" if abs(m[i][j]) > 0.6 else TEXT)
    a2.grid(False)
    a2.set_title("Corrélations (Pearson)")
    fig.colorbar(im, ax=a2, fraction=0.046, pad=0.04)
    p = out / "eda_spark_05_distance_correlations.png"
    fig.savefig(p)
    plt.close(fig)
    return p


def make_all(stats_path: Path, out_dir: Path) -> list[Path]:
    stats = json.loads(stats_path.read_text(encoding="utf-8"))
    out_dir.mkdir(parents=True, exist_ok=True)
    _style()
    return [f(stats, out_dir) for f in (fig_target, fig_daily, fig_hour_dow, fig_categories, fig_numeric)]


def main() -> None:
    parser = argparse.ArgumentParser(description="Figures EDA à partir des agrégats Spark SQL")
    parser.add_argument("--stats", default="docs/eda/eda_stats.json")
    parser.add_argument("--out", default="docs/figures")
    args = parser.parse_args()
    for p in make_all(Path(args.stats), Path(args.out)):
        print(f"[OK] {p}")


if __name__ == "__main__":
    main()
