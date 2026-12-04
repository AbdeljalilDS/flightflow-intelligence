-- FlightFlow Intelligence - Base SINK (restitution)
-- Tables alimentees par Spark Structured Streaming (predictions) et Spark SQL (KPIs batch).
-- Consommees par le dashboard Streamlit (Semaine 4).

-- ==================== PREDICTIONS STREAMING ====================
CREATE TABLE IF NOT EXISTS public.flight_predictions (
    flight_id             VARCHAR(64) PRIMARY KEY,
    airline               VARCHAR(8),
    origin_airport        VARCHAR(8),
    destination_airport   VARCHAR(8),
    scheduled_departure   INTEGER,
    delay_probability     DOUBLE PRECISION,   -- proba estimee de retard (classe 1)
    predicted_is_delayed  INTEGER,            -- 0 / 1
    risk_level            VARCHAR(16),        -- 'LOW' / 'MEDIUM' / 'HIGH'
    model_name            VARCHAR(64),
    model_version         VARCHAR(64),        -- ex. LogisticRegression@20261204_212548
    event_timestamp       TIMESTAMP,          -- horodatage source de l'evenement (Debezium/CDC)
    latency_ms            DOUBLE PRECISION,   -- delai observe bout-en-bout (ms)
    predicted_at          TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Migrations idempotentes si la table existait deja
ALTER TABLE public.flight_predictions ADD COLUMN IF NOT EXISTS event_timestamp TIMESTAMP;
ALTER TABLE public.flight_predictions ADD COLUMN IF NOT EXISTS latency_ms DOUBLE PRECISION;
-- Verite terrain (connue apres l'atterrissage) : sert au suivi de la qualite du modele en ligne,
-- jamais comme variable d'entree.
ALTER TABLE public.flight_predictions ADD COLUMN IF NOT EXISTS actual_is_delayed INTEGER;
ALTER TABLE public.flight_predictions ALTER COLUMN model_version TYPE VARCHAR(64);

CREATE INDEX IF NOT EXISTS idx_pred_predicted_at ON public.flight_predictions (predicted_at DESC);
CREATE INDEX IF NOT EXISTS idx_pred_risk         ON public.flight_predictions (risk_level);
CREATE INDEX IF NOT EXISTS idx_pred_airline      ON public.flight_predictions (airline);
CREATE INDEX IF NOT EXISTS idx_pred_origin       ON public.flight_predictions (origin_airport);

-- ==================== KPIs BATCH (voie froide) ====================
CREATE TABLE IF NOT EXISTS public.batch_kpis (
    kpi_date       DATE        NOT NULL,
    dimension_type VARCHAR(32) NOT NULL,   -- 'airline' | 'origin' | 'hour_bucket' | 'global'
    dimension_key  VARCHAR(64) NOT NULL,
    total_flights  INTEGER,
    delayed_count  INTEGER,
    delay_rate     DOUBLE PRECISION,
    avg_arrival_delay DOUBLE PRECISION,
    created_at     TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (kpi_date, dimension_type, dimension_key)
);

CREATE INDEX IF NOT EXISTS idx_kpi_dim ON public.batch_kpis (dimension_type, dimension_key);