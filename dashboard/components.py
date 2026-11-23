"""
dashboard/components.py
=======================
Composants visuels et graphiques Plotly pour le Dashboard Streamlit FlightFlow.
Design Command-Center aéroportuaire avec palette haute visibilité.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go


# Palette de couleurs du dashboard
COLOR_HIGH_RISK   = "#ef4444"   # Rouge alerte
COLOR_MEDIUM_RISK = "#f59e0b"   # Ambre attention
COLOR_LOW_RISK    = "#10b981"   # Vert ponctuel
COLOR_PRIMARY     = "#0284c7"   # Bleu aviation
COLOR_SECONDARY   = "#38bdf8"
COLOR_BG_CARD     = "#1c2541"
COLOR_TEXT        = "#f1f5f9"
COLOR_MUTED       = "#94a3b8"

# Coordonnées des principaux hubs aéroportuaires américains (IATA)
AIRPORT_COORDS = {
    "ATL": {"name": "Atlanta Hartsfield", "lat": 33.6407, "lon": -84.4277},
    "ORD": {"name": "Chicago O'Hare", "lat": 41.9742, "lon": -87.9073},
    "DFW": {"name": "Dallas/Fort Worth", "lat": 32.8998, "lon": -97.0403},
    "DEN": {"name": "Denver International", "lat": 39.8561, "lon": -104.6737},
    "CLT": {"name": "Charlotte Douglas", "lat": 35.2140, "lon": -80.9431},
    "LAX": {"name": "Los Angeles International", "lat": 33.9416, "lon": -118.4085},
    "IAH": {"name": "Houston George Bush", "lat": 29.9902, "lon": -95.3368},
    "PHX": {"name": "Phoenix Sky Harbor", "lat": 33.4373, "lon": -112.0078},
    "MCO": {"name": "Orlando International", "lat": 28.4312, "lon": -81.3081},
    "SEA": {"name": "Seattle-Tacoma", "lat": 47.4502, "lon": -122.3088},
    "SFO": {"name": "San Francisco International", "lat": 37.6213, "lon": -122.3790},
    "JFK": {"name": "New York JFK", "lat": 40.6413, "lon": -73.7781},
    "EWR": {"name": "Newark Liberty", "lat": 40.6895, "lon": -74.1745},
    "LAS": {"name": "Las Vegas Harry Reid", "lat": 36.0840, "lon": -115.1537},
    "MSP": {"name": "Minneapolis-St Paul", "lat": 44.8848, "lon": -93.2223},
    "DTW": {"name": "Detroit Metropolitan", "lat": 42.2162, "lon": -83.3554},
    "BOS": {"name": "Boston Logan", "lat": 42.3656, "lon": -71.0096},
    "SLC": {"name": "Salt Lake City", "lat": 40.7899, "lon": -111.9791},
    "PHL": {"name": "Philadelphia International", "lat": 39.8729, "lon": -75.2437},
    "BWI": {"name": "Baltimore/Washington", "lat": 39.1774, "lon": -76.6684},
}


def get_custom_css() -> str:
    """Injecte des styles CSS avancés pour le thème aéroportuaire."""
    return """
    <style>
    /* Cartes métriques personnalisées */
    .metric-card {
        background: linear-gradient(135deg, #1c2541 0%, #111827 100%);
        border: 1px solid #334155;
        border-radius: 12px;
        padding: 18px;
        text-align: center;
        box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.4);
        transition: transform 0.2s ease, border-color 0.2s ease;
    }
    .metric-card:hover {
        transform: translateY(-2px);
        border-color: #0284c7;
    }
    .metric-label {
        color: #94a3b8;
        font-size: 0.85rem;
        text-transform: uppercase;
        letter-spacing: 0.05em;
        margin-bottom: 6px;
    }
    .metric-value {
        color: #f1f5f9;
        font-size: 2.2rem;
        font-weight: 700;
        line-height: 1.1;
    }
    .metric-sub {
        font-size: 0.8rem;
        margin-top: 6px;
    }

    /* Badges de risque */
    .badge-high {
        background-color: rgba(239, 68, 68, 0.2);
        color: #ef4444;
        border: 1px solid #ef4444;
        padding: 2px 8px;
        border-radius: 6px;
        font-weight: 600;
        font-size: 0.75rem;
    }
    .badge-med {
        background-color: rgba(245, 158, 11, 0.2);
        color: #f59e0b;
        border: 1px solid #f59e0b;
        padding: 2px 8px;
        border-radius: 6px;
        font-weight: 600;
        font-size: 0.75rem;
    }
    .badge-low {
        background-color: rgba(16, 185, 129, 0.2);
        color: #10b981;
        border: 1px solid #10b981;
        padding: 2px 8px;
        border-radius: 6px;
        font-weight: 600;
        font-size: 0.75rem;
    }

    /* Bannière Live Radar */
    .live-pulse {
        display: inline-block;
        width: 10px;
        height: 10px;
        background-color: #10b981;
        border-radius: 50%;
        margin-right: 8px;
        box-shadow: 0 0 8px #10b981;
        animation: pulse 1.5s infinite;
    }
    @keyframes pulse {
        0% { transform: scale(0.95); box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7); }
        70% { transform: scale(1); box-shadow: 0 0 0 10px rgba(16, 185, 129, 0); }
        100% { transform: scale(0.95); box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
    }
    </style>
    """


def render_risk_badge(level: str) -> str:
    """Génère le HTML d'un badge de risque."""
    level_upper = str(level).upper()
    if level_upper == "HIGH":
        return '<span class="badge-high">🔴 ÉLEVÉ (HIGH)</span>'
    elif level_upper == "MEDIUM":
        return '<span class="badge-med">🟡 MOYEN (MED)</span>'
    return '<span class="badge-low">🟢 FAIBLE (LOW)</span>'


# ===========================================================================
# Graphiques Plotly
# ===========================================================================

def plot_risk_donut(high: int, medium: int, low: int) -> go.Figure:
    """Donut chart de répartition des prédictions de risque."""
    labels = ["Faible (Low)", "Moyen (Medium)", "Élevé (High)"]
    values = [low, medium, high]
    colors = [COLOR_LOW_RISK, COLOR_MEDIUM_RISK, COLOR_HIGH_RISK]

    fig = go.Figure(
        data=[
            go.Pie(
                labels=labels,
                values=values,
                hole=0.6,
                marker=dict(colors=colors, line=dict(color="#0f172a", width=2)),
                textinfo="percent+label",
                hoverinfo="label+value+percent",
            )
        ]
    )
    fig.update_layout(
        title=dict(text="Distribution des Niveaux de Risque", font=dict(color=COLOR_TEXT, size=15)),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT),
        margin=dict(l=20, r=20, t=40, b=20),
        showlegend=False,
        height=280,
    )
    return fig


def plot_airline_bar(df: pd.DataFrame) -> go.Figure:
    """Histogramme empilé du risque par compagnie aérienne."""
    if df.empty:
        return go.Figure()

    fig = go.Figure()
    fig.add_trace(go.Bar(
        name="Faible",
        x=df["airline"],
        y=df["low_risk"],
        marker_color=COLOR_LOW_RISK,
    ))
    fig.add_trace(go.Bar(
        name="Moyen",
        x=df["airline"],
        y=df["medium_risk"],
        marker_color=COLOR_MEDIUM_RISK,
    ))
    fig.add_trace(go.Bar(
        name="Élevé (High)",
        x=df["airline"],
        y=df["high_risk"],
        marker_color=COLOR_HIGH_RISK,
    ))

    fig.update_layout(
        barmode="stack",
        title=dict(text="Volume & Niveaux de Risque par Compagnie", font=dict(color=COLOR_TEXT, size=15)),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT),
        xaxis=dict(title="Compagnie", gridcolor="#334155"),
        yaxis=dict(title="Nombre de Vols", gridcolor="#334155"),
        margin=dict(l=20, r=20, t=40, b=20),
        height=320,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    return fig


def plot_origin_bar(df: pd.DataFrame) -> go.Figure:
    """Taux de retard par aéroport d'origine."""
    if df.empty:
        return go.Figure()

    df_sorted = df.sort_values("delay_rate_pct", ascending=True).tail(12)

    fig = px.bar(
        df_sorted,
        x="delay_rate_pct",
        y="origin_airport",
        orientation="h",
        color="delay_rate_pct",
        color_continuous_scale=["#10b981", "#f59e0b", "#ef4444"],
        labels={"delay_rate_pct": "Taux de Retard (%)", "origin_airport": "Aéroport"},
        title="Top Aéroports par Risque de Retard (%)",
    )
    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT),
        coloraxis_showscale=False,
        margin=dict(l=20, r=20, t=40, b=20),
        xaxis=dict(gridcolor="#334155"),
        yaxis=dict(gridcolor="#334155"),
        height=320,
    )
    return fig


def plot_latency_chart(df: pd.DataFrame) -> go.Figure:
    """Évolution temporelle de la latence observée (délai bout-en-bout)."""
    if df.empty:
        return go.Figure()

    fig = go.Figure()

    # Série de latence réelle
    fig.add_trace(go.Scatter(
        x=df["predicted_at"],
        y=df["latency_ms"],
        mode="lines+markers",
        name="Latence réelle (ms)",
        line=dict(color=COLOR_SECONDARY, width=2.5),
        marker=dict(size=5, color=COLOR_PRIMARY),
    ))

    # Ligne seuil SLA (ex: 500ms max cible)
    fig.add_hline(
        y=500.0,
        line_dash="dash",
        line_color=COLOR_HIGH_RISK,
        annotation_text="SLA Max (500 ms)",
        annotation_position="top right",
    )

    # Ligne moyenne
    avg_lat = df["latency_ms"].mean()
    fig.add_hline(
        y=avg_lat,
        line_dash="dot",
        line_color=COLOR_LOW_RISK,
        annotation_text=f"Moyenne ({avg_lat:.1f} ms)",
        annotation_position="bottom right",
    )

    fig.update_layout(
        title=dict(text="Délai Observé Bout-en-Bout (Streaming Ingestion → Sink)", font=dict(color=COLOR_TEXT, size=15)),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT),
        xaxis=dict(title="Horodatage", gridcolor="#334155"),
        yaxis=dict(title="Délai (ms)", gridcolor="#334155"),
        margin=dict(l=20, r=20, t=40, b=20),
        height=280,
        showlegend=False,
    )
    return fig


def plot_lambda_comparison(df_stream: pd.DataFrame, df_batch: pd.DataFrame) -> go.Figure:
    """Compare le taux de retard Streaming (Voie Chaude) vs Historique Batch (Voie Froide)."""
    if df_stream.empty or df_batch.empty:
        return go.Figure()

    merged = pd.merge(
        df_stream[["airline", "delay_rate_pct"]].rename(columns={"delay_rate_pct": "streaming_rate"}),
        df_batch[["dimension_key", "hist_delay_rate_pct"]].rename(columns={"dimension_key": "airline", "hist_delay_rate_pct": "batch_rate"}),
        on="airline",
        how="inner",
    ).sort_values("batch_rate", ascending=False).head(10)

    fig = go.Figure()
    fig.add_trace(go.Bar(
        name="Voie Froide (Batch Spark SQL)",
        x=merged["airline"],
        y=merged["batch_rate"],
        marker_color="#64748b",
    ))
    fig.add_trace(go.Bar(
        name="Voie Chaude (Streaming Inférence)",
        x=merged["airline"],
        y=merged["streaming_rate"],
        marker_color=COLOR_PRIMARY,
    ))

    fig.update_layout(
        barmode="group",
        title=dict(text="Comparaison Lambda : Voie Chaude (Streaming) vs Voie Froide (Batch HDFS)", font=dict(color=COLOR_TEXT, size=15)),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT),
        xaxis=dict(title="Compagnie", gridcolor="#334155"),
        yaxis=dict(title="Taux de Retard (%)", gridcolor="#334155"),
        margin=dict(l=20, r=20, t=40, b=20),
        height=320,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    return fig


def plot_airport_network_map(df_predictions: pd.DataFrame) -> go.Figure:
    """Carte géographique des routes et des hubs aéroportuaires."""
    fig = go.Figure()

    # 1. Ajout des hubs aéroportuaires
    hub_lats = []
    hub_lons = []
    hub_texts = []
    for code, info in AIRPORT_COORDS.items():
        hub_lats.append(info["lat"])
        hub_lons.append(info["lon"])
        hub_texts.append(f"Hub: {code} ({info['name']})")

    fig.add_trace(go.Scattergeo(
        lon=hub_lons,
        lat=hub_lats,
        text=hub_texts,
        mode="markers+text",
        textposition="top center",
        marker=dict(size=8, color=COLOR_SECONDARY, symbol="circle"),
        name="Hubs Aéroportuaires",
    ))

    # 2. Ajout des lignes de vols récents (top 20)
    if not df_predictions.empty:
        sample = df_predictions.head(25)
        for _, row in sample.iterrows():
            o = row["origin_airport"]
            d = row["destination_airport"]
            r = row["risk_level"]
            color = COLOR_HIGH_RISK if r == "HIGH" else (COLOR_MEDIUM_RISK if r == "MEDIUM" else COLOR_LOW_RISK)

            if o in AIRPORT_COORDS and d in AIRPORT_COORDS:
                fig.add_trace(go.Scattergeo(
                    lon=[AIRPORT_COORDS[o]["lon"], AIRPORT_COORDS[d]["lon"]],
                    lat=[AIRPORT_COORDS[o]["lat"], AIRPORT_COORDS[d]["lat"]],
                    mode="lines",
                    line=dict(width=1.5, color=color),
                    opacity=0.6,
                    hoverinfo="text",
                    text=f"Vol {row['flight_id']} ({row['airline']}) : {o} → {d} | Risque : {r} ({row['delay_probability']:.2f})",
                    showlegend=False,
                ))

    fig.update_layout(
        title=dict(text="Réseau Aérien en Direct — Routes & Risques de Retard", font=dict(color=COLOR_TEXT, size=15)),
        geo=dict(
            scope="usa",
            projection_type="albers usa",
            showland=True,
            landcolor="#111827",
            subunitcolor="#334155",
            countrycolor="#475569",
            lakecolor="#0b132b",
            bgcolor="rgba(0,0,0,0)",
        ),
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=0, r=0, t=40, b=0),
        height=380,
    )
    return fig
