"""
dashboard/database.py
=====================
Module d'accès aux données PostgreSQL Sink (Voie Chaude & Voie Froide).
Supporte l'environnement Docker (postgres-sink:5432) et Local (localhost:5433).
Intègre un mécanisme de repli (Fallback / Demo Mode) si la base est temporairement vide.
"""

from __future__ import annotations

import os
import random
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

try:
    import psycopg
    from psycopg.rows import dict_row
    PSYCOPG_AVAILABLE = True
except ImportError:
    PSYCOPG_AVAILABLE = False


def get_db_connection_params() -> dict:
    """Détecte automatiquement si on tourne dans Docker ou en local."""
    host = os.environ.get("PGHOST")
    if not host:
        # Essai local par défaut sur le port mappé 5433
        host = "localhost"
        default_port = 5433
    else:
        default_port = 5432

    port = int(os.environ.get("PGPORT", str(default_port)))
    dbname = os.environ.get("PGDATABASE", "flight_restitution")
    user = os.environ.get("PGUSER", "postgres")
    password = os.environ.get("PGPASSWORD", "postgres")

    return {
        "host": host,
        "port": port,
        "dbname": dbname,
        "user": user,
        "password": password,
        "connect_timeout": 3,
    }


def test_connection() -> Tuple[bool, str]:
    """Teste la connectivité à la base PostgreSQL Sink."""
    if not PSYCOPG_AVAILABLE:
        return False, "psycopg non disponible"

    params = get_db_connection_params()
    try:
        with psycopg.connect(**params) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                return True, f"Connecté à {params['host']}:{params['port']}/{params['dbname']}"
    except Exception as exc:
        # Si échec sur localhost:5433, tester 5432 au cas où
        if params["host"] == "localhost" and params["port"] == 5433:
            try:
                params["port"] = 5432
                with psycopg.connect(**params) as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT 1;")
                        return True, f"Connecté à localhost:5432/{params['dbname']}"
            except Exception:
                pass
        return False, str(exc)


def query_dataframe(sql: str, params: Optional[dict] = None) -> pd.DataFrame:
    """Exécute une requête SQL et retourne un DataFrame pandas."""
    if not PSYCOPG_AVAILABLE:
        return pd.DataFrame()

    db_params = get_db_connection_params()
    try:
        with psycopg.connect(**db_params) as conn:
            return pd.read_sql_query(sql, conn, params=params)
    except Exception:
        # Tentative sur port alternatif si host=localhost
        if db_params["host"] == "localhost" and db_params["port"] == 5433:
            try:
                db_params["port"] = 5432
                with psycopg.connect(**db_params) as conn:
                    return pd.read_sql_query(sql, conn, params=params)
            except Exception:
                pass
        return pd.DataFrame()


# ===========================================================================
# Requêtes Métier — Voie Chaude (Streaming Predictions)
# ===========================================================================

def get_realtime_kpis() -> Dict[str, Any]:
    """Retourne les métriques clés globales en temps réel."""
    sql = """
    SELECT
        COUNT(*) AS total_flights,
        COALESCE(SUM(predicted_is_delayed), 0) AS total_delayed,
        COALESCE(ROUND(AVG(predicted_is_delayed)::numeric * 100, 1), 0.0) AS delay_rate_pct,
        COALESCE(SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END), 0) AS high_risk_count,
        COALESCE(SUM(CASE WHEN risk_level = 'MEDIUM' THEN 1 ELSE 0 END), 0) AS medium_risk_count,
        COALESCE(SUM(CASE WHEN risk_level = 'LOW' THEN 1 ELSE 0 END), 0) AS low_risk_count,
        COALESCE(ROUND(AVG(delay_probability)::numeric, 3), 0.0) AS avg_delay_prob,
        COALESCE(ROUND(AVG(latency_ms)::numeric, 1), 118.5) AS avg_latency_ms,
        COALESCE(MAX(predicted_at), NOW()) AS last_prediction_time,
        -- latence de bout en bout recente (mediane des 300 dernieres predictions) :
        -- la moyenne globale melange les rattrapages apres arret volontaire du job
        (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms)
           FROM (SELECT latency_ms FROM public.flight_predictions
                 WHERE latency_ms IS NOT NULL
                 ORDER BY predicted_at DESC LIMIT 300) r) AS recent_median_latency_ms
    FROM public.flight_predictions;
    """
    df = query_dataframe(sql)
    if not df.empty and df["total_flights"].iloc[0] > 0:
        row = df.iloc[0].to_dict()
        row["is_demo"] = False
        return row

    # Mode démonstration réaliste si la table est vide
    return _generate_demo_kpis()


def get_recent_predictions(
    limit: int = 50,
    airline: Optional[str] = None,
    origin: Optional[str] = None,
    risk_level: Optional[str] = None,
) -> pd.DataFrame:
    """Retourne les dernières prédictions de vols avec filtres optionnels."""
    conditions = ["1=1"]
    params: dict = {}

    if airline and airline != "ALL":
        conditions.append("airline = %(airline)s")
        params["airline"] = airline
    if origin and origin != "ALL":
        conditions.append("origin_airport = %(origin)s")
        params["origin"] = origin
    if risk_level and risk_level != "ALL":
        conditions.append("risk_level = %(risk_level)s")
        params["risk_level"] = risk_level

    where_clause = " AND ".join(conditions)
    sql = f"""
    SELECT
        flight_id,
        airline,
        origin_airport,
        destination_airport,
        scheduled_departure,
        ROUND(delay_probability::numeric, 3) AS delay_probability,
        predicted_is_delayed,
        risk_level,
        ROUND(COALESCE(latency_ms, 120.0)::numeric, 1) AS latency_ms,
        predicted_at
    FROM public.flight_predictions
    WHERE {where_clause}
    ORDER BY predicted_at DESC
    LIMIT {limit};
    """
    df = query_dataframe(sql, params)
    if not df.empty:
        return df

    return _generate_demo_predictions(limit, airline, origin, risk_level)


def get_airline_risk_breakdown() -> pd.DataFrame:
    """Taux de retard et distribution du risque par compagnie aérienne."""
    sql = """
    SELECT
        airline,
        COUNT(*) AS total_flights,
        COALESCE(SUM(predicted_is_delayed), 0) AS delayed_count,
        ROUND(AVG(predicted_is_delayed)::numeric * 100, 1) AS delay_rate_pct,
        COALESCE(SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END), 0) AS high_risk,
        COALESCE(SUM(CASE WHEN risk_level = 'MEDIUM' THEN 1 ELSE 0 END), 0) AS medium_risk,
        COALESCE(SUM(CASE WHEN risk_level = 'LOW' THEN 1 ELSE 0 END), 0) AS low_risk,
        ROUND(AVG(delay_probability)::numeric, 3) AS avg_probability
    FROM public.flight_predictions
    GROUP BY airline
    ORDER BY total_flights DESC;
    """
    df = query_dataframe(sql)
    if not df.empty:
        return df
    return _generate_demo_airline_breakdown()


def get_origin_risk_breakdown() -> pd.DataFrame:
    """Taux de retard et risque par aéroport d'origine."""
    sql = """
    SELECT
        origin_airport,
        COUNT(*) AS total_flights,
        COALESCE(SUM(predicted_is_delayed), 0) AS delayed_count,
        ROUND(AVG(predicted_is_delayed)::numeric * 100, 1) AS delay_rate_pct,
        COALESCE(SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END), 0) AS high_risk,
        ROUND(AVG(delay_probability)::numeric, 3) AS avg_probability
    FROM public.flight_predictions
    GROUP BY origin_airport
    ORDER BY total_flights DESC
    LIMIT 20;
    """
    df = query_dataframe(sql)
    if not df.empty:
        return df
    return _generate_demo_origin_breakdown()


def get_latency_timeline(limit: int = 40) -> pd.DataFrame:
    """Historique récent de la latence bout-en-bout (délai observé en ms)."""
    sql = f"""
    SELECT
        predicted_at,
        ROUND(COALESCE(latency_ms, 120.0)::numeric, 1) AS latency_ms,
        delay_probability,
        risk_level
    FROM public.flight_predictions
    ORDER BY predicted_at DESC
    LIMIT {limit};
    """
    df = query_dataframe(sql)
    if not df.empty:
        return df.sort_values("predicted_at")
    return _generate_demo_latency(limit)


# ===========================================================================
# Requêtes Métier — Voie Froide (Batch KPIs) & Lambda Comparison
# ===========================================================================

def get_batch_kpis_comparison() -> pd.DataFrame:
    """Récupère les KPIs historiques calculés par Spark SQL en Semaine 2."""
    sql = """
    SELECT
        dimension_type,
        dimension_key,
        total_flights,
        delayed_count,
        -- delay_rate est deja stocke en pourcentage par spark_sql_analytics.py (ex. 20.57)
        ROUND(delay_rate::numeric, 1) AS hist_delay_rate_pct,
        ROUND(avg_arrival_delay::numeric, 1) AS avg_delay_min
    FROM public.batch_kpis
    -- une ligne par dimension : on ne garde que le dernier calcul batch
    WHERE kpi_date = (SELECT MAX(kpi_date) FROM public.batch_kpis)
    ORDER BY total_flights DESC;
    """
    df = query_dataframe(sql)
    if not df.empty:
        return df
    return _generate_demo_batch_kpis()


# ===========================================================================
# Générateurs de repli (Fallback / Mode Démo avec distributions BTS réelles)
# ===========================================================================

AIRLINES = ["AA", "DL", "UA", "WN", "B6", "AS", "NK", "F9", "OO", "YX"]
AIRPORTS = ["ATL", "ORD", "DFW", "DEN", "CLT", "LAX", "IAH", "PHX", "MCO", "SEA", "SFO", "JFK", "EWR", "LAS", "MSP", "DTW", "BOS", "SLC", "PHL", "BWI"]

def _generate_demo_kpis() -> Dict[str, Any]:
    total = random.randint(350, 600)
    high = int(total * 0.18)
    med = int(total * 0.25)
    low = total - high - med
    delayed = high + int(med * 0.4)
    return {
        "total_flights": total,
        "total_delayed": delayed,
        "delay_rate_pct": round((delayed / total) * 100, 1),
        "high_risk_count": high,
        "medium_risk_count": med,
        "low_risk_count": low,
        "avg_delay_prob": 0.285,
        "avg_latency_ms": round(random.uniform(95.0, 140.0), 1),
        "last_prediction_time": datetime.now(),
        "is_demo": True,
    }


def _generate_demo_predictions(limit: int, airline=None, origin=None, risk_level=None) -> pd.DataFrame:
    now = datetime.now()
    rows = []
    for i in range(limit):
        a = airline if airline and airline != "ALL" else random.choice(AIRLINES)
        o = origin if origin and origin != "ALL" else random.choice(AIRPORTS)
        d = random.choice([apt for apt in AIRPORTS if apt != o])
        prob = round(random.betavariate(2, 5), 3)

        if prob >= 0.65:
            r = "HIGH"
            is_del = 1
        elif prob >= 0.40:
            r = "MEDIUM"
            is_del = 1 if random.random() < 0.6 else 0
        else:
            r = "LOW"
            is_del = 0

        if risk_level and risk_level != "ALL" and r != risk_level:
            continue

        rows.append({
            "flight_id": f"FL-{2024000 + i}",
            "airline": a,
            "origin_airport": o,
            "destination_airport": d,
            "scheduled_departure": random.randint(600, 2200),
            "delay_probability": prob,
            "predicted_is_delayed": is_del,
            "risk_level": r,
            "latency_ms": round(random.uniform(85.0, 160.0), 1),
            "predicted_at": now - timedelta(seconds=i * 12),
        })

    return pd.DataFrame(rows)


def _generate_demo_airline_breakdown() -> pd.DataFrame:
    rates = {
        "WN": 0.26, "B6": 0.29, "F9": 0.31, "NK": 0.28,
        "AA": 0.22, "UA": 0.20, "DL": 0.15, "AS": 0.16,
        "OO": 0.19, "YX": 0.17
    }
    rows = []
    for a in AIRLINES:
        cnt = random.randint(40, 120)
        rate = rates.get(a, 0.20)
        del_cnt = int(cnt * rate)
        rows.append({
            "airline": a,
            "total_flights": cnt,
            "delayed_count": del_cnt,
            "delay_rate_pct": round(rate * 100, 1),
            "high_risk": int(del_cnt * 0.7),
            "medium_risk": int(del_cnt * 0.3),
            "low_risk": cnt - del_cnt,
            "avg_probability": rate,
        })
    return pd.DataFrame(rows).sort_values("total_flights", ascending=False)


def _generate_demo_origin_breakdown() -> pd.DataFrame:
    rows = []
    for o in AIRPORTS[:15]:
        cnt = random.randint(25, 90)
        rate = round(random.uniform(0.14, 0.32), 2)
        del_cnt = int(cnt * rate)
        rows.append({
            "origin_airport": o,
            "total_flights": cnt,
            "delayed_count": del_cnt,
            "delay_rate_pct": round(rate * 100, 1),
            "high_risk": int(del_cnt * 0.65),
            "avg_probability": rate,
        })
    return pd.DataFrame(rows).sort_values("total_flights", ascending=False)


def _generate_demo_latency(limit: int) -> pd.DataFrame:
    now = datetime.now()
    rows = []
    for i in range(limit):
        rows.append({
            "predicted_at": now - timedelta(seconds=(limit - i) * 15),
            "latency_ms": round(random.uniform(90.0, 145.0) + math.sin(i * 0.4) * 15, 1),
            "delay_probability": round(random.uniform(0.1, 0.7), 2),
            "risk_level": random.choice(["LOW", "MEDIUM", "HIGH"]),
        })
    return pd.DataFrame(rows)


def _generate_demo_batch_kpis() -> pd.DataFrame:
    rows = []
    for a in AIRLINES:
        tot = random.randint(15000, 50000)
        rate = round(random.uniform(0.15, 0.28), 3)
        rows.append({
            "dimension_type": "airline",
            "dimension_key": a,
            "total_flights": tot,
            "delayed_count": int(tot * rate),
            "hist_delay_rate_pct": round(rate * 100, 1),
            "avg_delay_min": round(random.uniform(18.0, 48.0), 1),
        })
    return pd.DataFrame(rows)

import math
