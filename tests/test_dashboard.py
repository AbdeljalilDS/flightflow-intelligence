"""
tests/test_dashboard.py
=======================
Tests unitaires pour le Dashboard Streamlit et le module d'accès aux données (Semaine 4).

Vérifie :
  - La détection et le paramétrage des connexions PostgreSQL Sink
  - La structure et la cohérence des KPIs en temps réel
  - Le formatage des badges de risque métier
  - La présence et la validité des coordonnées géographiques des aéroports
  - Le calcul et la plage réaliste des métriques de latence
"""

import sys
import os
import pytest
import pandas as pd

# Ajout du dossier racine et du dossier dashboard au sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DASHBOARD_DIR = os.path.join(PROJECT_ROOT, "dashboard")

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)
if DASHBOARD_DIR not in sys.path:
    sys.path.insert(0, DASHBOARD_DIR)

from dashboard import database as db
from dashboard import components as cp


class TestDatabaseModule:
    """Tests unitaires pour dashboard/database.py."""

    @pytest.mark.unit
    def test_get_db_connection_params_default(self):
        """Vérifie les paramètres de connexion par défaut."""
        params = db.get_db_connection_params()
        assert "host" in params
        assert "port" in params
        assert "dbname" in params
        assert params["dbname"] == "flight_restitution"

    @pytest.mark.unit
    def test_demo_kpis_structure(self):
        """Vérifie que les KPIs contiennent toutes les métriques requises."""
        kpis = db._generate_demo_kpis()
        required_keys = [
            "total_flights",
            "total_delayed",
            "delay_rate_pct",
            "high_risk_count",
            "medium_risk_count",
            "low_risk_count",
            "avg_delay_prob",
            "avg_latency_ms",
            "last_prediction_time",
        ]
        for key in required_keys:
            assert key in kpis, f"Clé manquante dans les KPIs : {key}"
        assert kpis["total_flights"] > 0
        assert 0.0 <= kpis["delay_rate_pct"] <= 100.0
        assert kpis["avg_latency_ms"] > 0.0

    @pytest.mark.unit
    def test_demo_predictions_schema(self):
        """Vérifie le schéma du DataFrame des prédictions."""
        df = db._generate_demo_predictions(limit=15)
        assert isinstance(df, pd.DataFrame)
        assert len(df) == 15
        expected_cols = [
            "flight_id", "airline", "origin_airport", "destination_airport",
            "scheduled_departure", "delay_probability", "predicted_is_delayed",
            "risk_level", "latency_ms", "predicted_at",
        ]
        for col in expected_cols:
            assert col in df.columns, f"Colonne manquante : {col}"

    @pytest.mark.unit
    def test_demo_predictions_risk_consistency(self):
        """Vérifie la cohérence entre probabilité et niveau de risque."""
        df = db._generate_demo_predictions(limit=30)
        for _, row in df.iterrows():
            prob = row["delay_probability"]
            risk = row["risk_level"]
            if prob >= 0.65:
                assert risk == "HIGH", f"Attendu HIGH pour prob={prob}, reçu {risk}"
            elif prob < 0.40:
                assert risk == "LOW", f"Attendu LOW pour prob={prob}, reçu {risk}"

    @pytest.mark.unit
    def test_demo_airline_breakdown(self):
        """Vérifie la synthèse par compagnie."""
        df = db._generate_demo_airline_breakdown()
        assert not df.empty
        assert "airline" in df.columns
        assert "total_flights" in df.columns
        assert "delay_rate_pct" in df.columns

    @pytest.mark.unit
    def test_demo_latency_values(self):
        """Vérifie que la latence observée est dans une plage réaliste."""
        df = db._generate_demo_latency(limit=20)
        assert not df.empty
        assert "latency_ms" in df.columns
        for lat in df["latency_ms"]:
            assert 20.0 <= lat <= 500.0, f"Latence anormale : {lat} ms"


class TestComponentsModule:
    """Tests unitaires pour dashboard/components.py."""

    @pytest.mark.unit
    def test_render_risk_badge(self):
        """Vérifie le formatage HTML des badges de risque."""
        badge_high = cp.render_risk_badge("HIGH")
        assert "badge-high" in badge_high
        assert "ÉLEVÉ" in badge_high

        badge_med = cp.render_risk_badge("MEDIUM")
        assert "badge-med" in badge_med

        badge_low = cp.render_risk_badge("LOW")
        assert "badge-low" in badge_low

    @pytest.mark.unit
    def test_airport_coords_coverage(self):
        """Vérifie la couverture des coordonnées des principaux hubs aéroportuaires."""
        major_hubs = ["ATL", "ORD", "DFW", "DEN", "LAX", "JFK", "SFO"]
        for hub in major_hubs:
            assert hub in cp.AIRPORT_COORDS, f"Hub manquant : {hub}"
            info = cp.AIRPORT_COORDS[hub]
            assert "lat" in info and "lon" in info
            assert 20.0 <= info["lat"] <= 55.0  # Latitude USA
            assert -130.0 <= info["lon"] <= -65.0  # Longitude USA

    @pytest.mark.unit
    def test_custom_css_present(self):
        """Vérifie la présence des styles CSS personnalisés."""
        css = cp.get_custom_css()
        assert "metric-card" in css
        assert "badge-high" in css
        assert "live-pulse" in css
        assert "telemetry-chip" in css

    @pytest.mark.unit
    def test_plot_risk_gauge(self):
        """Vérifie la génération de la jauge Plotly de risque."""
        fig = cp.plot_risk_gauge(0.72, title="Test Gauge")
        assert fig is not None
        assert len(fig.data) > 0
        assert fig.data[0].type == "indicator"
        assert fig.data[0].value == 72.0

    @pytest.mark.unit
    def test_plot_feature_waterfall(self):
        """Vérifie la génération du waterfall XAI de contributions."""
        flight_row = {
            "airline": "AA",
            "origin_airport": "ORD",
            "scheduled_departure": 1730,
            "distance": 900,
        }
        fig = cp.plot_feature_waterfall(flight_row)
        assert fig is not None
        assert len(fig.data) > 0
        assert fig.data[0].type == "waterfall"

    @pytest.mark.unit
    def test_render_pydeck_3d_flight_map(self):
        """Vérifie la construction de la carte 3D PyDeck sans erreur."""
        df_demo = db._generate_demo_predictions(limit=10)
        deck = cp.render_pydeck_3d_flight_map(df_demo)
        if cp.PYDECK_AVAILABLE:
            assert deck is not None
            assert len(deck.layers) == 3  # Scatterplot, Text, ArcLayer
            assert deck.initial_view_state.pitch == 48

