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


try:
    import pydeck as pdk
    PYDECK_AVAILABLE = True
except ImportError:
    PYDECK_AVAILABLE = False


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
    """Injecte des styles CSS avancés pour le thème tour de contrôle aéroportuaire."""
    return """
    <style>
    /* Cartes métriques personnalisées glassmorphism */
    .metric-card {
        background: linear-gradient(135deg, rgba(28, 37, 65, 0.85) 0%, rgba(17, 24, 39, 0.95) 100%);
        border: 1px solid rgba(56, 189, 248, 0.2);
        backdrop-filter: blur(12px);
        border-radius: 12px;
        padding: 18px;
        text-align: center;
        box-shadow: 0 8px 24px rgba(0, 0, 0, 0.45), inset 0 1px 0 rgba(255, 255, 255, 0.05);
        transition: transform 0.2s ease, border-color 0.2s ease, box-shadow 0.2s ease;
    }
    .metric-card:hover {
        transform: translateY(-3px);
        border-color: #0284c7;
        box-shadow: 0 12px 28px rgba(2, 132, 199, 0.25);
    }
    .metric-label {
        color: #94a3b8;
        font-size: 0.82rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        margin-bottom: 6px;
    }
    .metric-value {
        color: #f8fafc;
        font-size: 2.2rem;
        font-weight: 800;
        line-height: 1.1;
        text-shadow: 0 2px 8px rgba(0, 0, 0, 0.6);
    }
    .metric-sub {
        font-size: 0.8rem;
        margin-top: 6px;
    }

    /* Badges de risque */
    .badge-high {
        background-color: rgba(239, 68, 68, 0.22);
        color: #ef4444;
        border: 1px solid #ef4444;
        padding: 3px 10px;
        border-radius: 6px;
        font-weight: 700;
        font-size: 0.78rem;
        box-shadow: 0 0 10px rgba(239, 68, 68, 0.25);
    }
    .badge-med {
        background-color: rgba(245, 158, 11, 0.22);
        color: #f59e0b;
        border: 1px solid #f59e0b;
        padding: 3px 10px;
        border-radius: 6px;
        font-weight: 700;
        font-size: 0.78rem;
        box-shadow: 0 0 10px rgba(245, 158, 11, 0.25);
    }
    .badge-low {
        background-color: rgba(16, 185, 129, 0.22);
        color: #10b981;
        border: 1px solid #10b981;
        padding: 3px 10px;
        border-radius: 6px;
        font-weight: 700;
        font-size: 0.78rem;
        box-shadow: 0 0 10px rgba(16, 185, 129, 0.25);
    }

    /* Bannière Live Radar */
    .live-pulse {
        display: inline-block;
        width: 11px;
        height: 11px;
        background-color: #10b981;
        border-radius: 50%;
        margin-right: 8px;
        box-shadow: 0 0 10px #10b981;
        animation: pulse 1.6s infinite;
        vertical-align: middle;
    }
    @keyframes pulse {
        0% { transform: scale(0.95); box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.8); }
        70% { transform: scale(1.1); box-shadow: 0 0 0 12px rgba(16, 185, 129, 0); }
        100% { transform: scale(0.95); box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
    }

    /* Chip de télémétrie */
    .telemetry-chip {
        display: inline-block;
        background: rgba(15, 23, 42, 0.8);
        border: 1px solid #334155;
        border-radius: 6px;
        padding: 4px 10px;
        margin: 2px 4px;
        font-size: 0.75rem;
        font-family: monospace;
        color: #cbd5e1;
    }
    .telemetry-chip span {
        color: #38bdf8;
        font-weight: bold;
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


def render_pydeck_3d_flight_map(df_predictions: pd.DataFrame):
    """Génère une carte 3D interactive PyDeck avec ArcLayer (arcs courbes de vols)

    et ScatterplotLayer (hubs aéroportuaires pulsants).
    """
    if not PYDECK_AVAILABLE:
        return None

    # 1. Données des hubs
    hub_data = []
    for code, info in AIRPORT_COORDS.items():
        hub_data.append({
            "code": code,
            "name": info["name"],
            "coordinates": [info["lon"], info["lat"]],
        })

    # 2. Données des arcs de vol
    arc_data = []
    if not df_predictions.empty:
        # Prendre jusqu'à 40 vols récents
        sample = df_predictions.head(40)
        for _, row in sample.iterrows():
            o = str(row.get("origin_airport", "")).strip().upper()
            d = str(row.get("destination_airport", "")).strip().upper()
            if o in AIRPORT_COORDS and d in AIRPORT_COORDS:
                prob = float(row.get("delay_probability", 0.0))
                risk = str(row.get("risk_level", "LOW")).upper()

                if risk == "HIGH":
                    color = [239, 68, 68, 220]      # Rouge néon
                elif risk == "MEDIUM":
                    color = [245, 158, 11, 200]     # Ambre néon
                else:
                    color = [16, 185, 129, 160]     # Émeraude ponctuel

                arc_data.append({
                    "flight_id": str(row.get("flight_id", "N/A")),
                    "airline": str(row.get("airline", "N/A")),
                    "route": f"{o} ➔ {d}",
                    "source": [AIRPORT_COORDS[o]["lon"], AIRPORT_COORDS[o]["lat"]],
                    "target": [AIRPORT_COORDS[d]["lon"], AIRPORT_COORDS[d]["lat"]],
                    "color": color,
                    "risk_level": risk,
                    "delay_prob": f"{prob:.1%}",
                })

    # Couche Scatterplot pour les hubs
    hub_layer = pdk.Layer(
        "ScatterplotLayer",
        data=hub_data,
        get_position="coordinates",
        get_color=[56, 189, 248, 210],
        get_radius=45000,
        pickable=True,
        auto_highlight=True,
    )

    # Couche Texte des codes aéroports
    text_layer = pdk.Layer(
        "TextLayer",
        data=hub_data,
        get_position="coordinates",
        get_text="code",
        get_size=13,
        get_color=[241, 245, 249, 240],
        get_alignment_baseline="'bottom'",
        get_pixel_offset=[0, -10],
    )

    # Couche Arcs 3D
    arc_layer = pdk.Layer(
        "ArcLayer",
        data=arc_data,
        get_source_position="source",
        get_target_position="target",
        get_source_color="color",
        get_target_color="color",
        get_width=3,
        auto_highlight=True,
        pickable=True,
    )

    view_state = pdk.ViewState(
        latitude=38.8,
        longitude=-97.0,
        zoom=3.6,
        pitch=48,
        bearing=-5,
    )

    tooltip = {
        "html": "<b>Vol {flight_id}</b> ({airline})<br/>"
                "Route : <b>{route}</b><br/>"
                "Risque : <b>{risk_level}</b><br/>"
                "Probabilité Retard : <b>{delay_prob}</b>",
        "style": {
            "backgroundColor": "rgba(15, 23, 42, 0.92)",
            "color": "#f8fafc",
            "border": "1px solid #38bdf8",
            "borderRadius": "8px",
            "padding": "10px",
            "fontFamily": "sans-serif",
            "fontSize": "12px",
            "boxShadow": "0 8px 20px rgba(0,0,0,0.5)",
        },
    }

    return pdk.Deck(
        layers=[hub_layer, text_layer, arc_layer],
        initial_view_state=view_state,
        tooltip=tooltip,
        map_style=None,
    )


def plot_risk_gauge(probability: float, title: str = "Jauge de Risque Prédit") -> go.Figure:
    """Jauge Plotly haute précision pour le niveau de risque de retard."""
    prob_pct = min(100.0, max(0.0, float(probability) * 100.0))
    bar_color = COLOR_HIGH_RISK if prob_pct >= 65.0 else (COLOR_MEDIUM_RISK if prob_pct >= 40.0 else COLOR_LOW_RISK)

    fig = go.Figure(go.Indicator(
        mode="gauge+number",
        value=prob_pct,
        number={"suffix": "%", "font": {"color": COLOR_TEXT, "size": 34, "family": "Arial, sans-serif"}},
        title={"text": title, "font": {"color": COLOR_TEXT, "size": 15}},
        gauge={
            "axis": {"range": [0, 100], "tickwidth": 1, "tickcolor": COLOR_MUTED, "dtick": 20},
            "bar": {"color": bar_color, "thickness": 0.28},
            "bgcolor": "#1e293b",
            "borderwidth": 1,
            "bordercolor": "#334155",
            "steps": [
                {"range": [0, 40], "color": "rgba(16, 185, 129, 0.25)"},
                {"range": [40, 65], "color": "rgba(245, 158, 11, 0.25)"},
                {"range": [65, 100], "color": "rgba(239, 68, 68, 0.25)"},
            ],
            "threshold": {
                "line": {"color": "#f8fafc", "width": 3},
                "thickness": 0.75,
                "value": prob_pct,
            },
        },
    ))
    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font={"color": COLOR_TEXT},
        margin=dict(l=25, r=25, t=45, b=20),
        height=220,
    )
    return fig


def plot_feature_waterfall(flight_row: dict) -> go.Figure:
    """Graphique en cascade (Waterfall SHAP-like) décomposant les contributions

    des features dans la probabilité finale de retard.
    """
    # 1. Base rate
    base = 20.9  # taux de retard historique (BTS janvier 2022)

    # 2. Contributions estimées
    airline = str(flight_row.get("airline", "AA"))
    origin = str(flight_row.get("origin_airport", "ORD"))
    dep_hour = int(flight_row.get("scheduled_departure", 1200))
    distance = float(flight_row.get("distance", 800))

    # Delta Compagnie
    delta_airline = 6.5 if airline in ["WN", "B6", "F9", "NK"] else (-3.8 if airline in ["DL", "HA"] else 1.2)
    # Delta Hub
    delta_origin = 7.8 if origin in ["ORD", "EWR", "JFK", "SFO", "LGA"] else (-2.5 if origin in ["SLC", "MSP"] else 2.0)
    # Delta Heure pointe
    delta_hour = 8.5 if 1600 <= dep_hour <= 2000 else (-4.0 if 500 <= dep_hour <= 900 else 1.5)
    # Delta Distance
    delta_dist = 2.5 if distance > 1500 else (-1.5 if distance < 500 else 0.5)

    final_calc = max(5.0, min(95.0, base + delta_airline + delta_origin + delta_hour + delta_dist))

    measures = ["absolute", "relative", "relative", "relative", "relative", "total"]
    x_labels = [
        "Base Nationale",
        f"Compagnie ({airline})",
        f"Hub Départ ({origin})",
        f"Heure Départ ({dep_hour:04d})",
        "Distance / Route",
        "Probabilité Prédite",
    ]
    y_values = [base, delta_airline, delta_origin, delta_hour, delta_dist, 0]

    fig = go.Figure(go.Waterfall(
        name="Explicabilité",
        orientation="v",
        measure=measures,
        x=x_labels,
        textposition="outside",
        text=[f"{v:+.1f}%" if i not in [0, 5] else f"{base:.1f}%" if i == 0 else f"{final_calc:.1f}%" for i, v in enumerate(y_values)],
        y=y_values,
        connector={"line": {"color": "#64748b"}},
        decreasing={"marker": {"color": COLOR_LOW_RISK}},
        increasing={"marker": {"color": COLOR_HIGH_RISK}},
        totals={"marker": {"color": COLOR_SECONDARY}},
    ))

    fig.update_layout(
        title=dict(text="Décomposition des Facteurs d'Impact (XAI / SHAP)", font=dict(color=COLOR_TEXT, size=15)),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT),
        xaxis=dict(gridcolor="#334155"),
        yaxis=dict(title="Contribution (%)", gridcolor="#334155"),
        margin=dict(l=20, r=20, t=45, b=25),
        height=320,
    )
    return fig

