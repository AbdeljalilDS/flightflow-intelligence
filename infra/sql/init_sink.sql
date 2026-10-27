-- ==============================================================================
-- FlightFlow Intelligence - PostgreSQL Sink (Restitution) Initialization
-- ==============================================================================

-- Table for Real-time Streaming Predictions from Spark Structured Streaming
CREATE TABLE IF NOT EXISTS public.flight_predictions (
    flight_id VARCHAR(64) PRIMARY KEY,
    airline VARCHAR(8) NOT NULL,
    flight_number INTEGER NOT NULL,
    origin_airport VARCHAR(8) NOT NULL,
    destination_airport VARCHAR(8) NOT NULL,
    scheduled_departure INTEGER NOT NULL,
    distance FLOAT,
    scheduled_time FLOAT,
    actual_delay FLOAT,
    predicted_is_delayed INTEGER NOT NULL,
    delay_probability FLOAT NOT NULL,
    risk_level VARCHAR(16) NOT NULL,
    prediction_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_pred_risk ON public.flight_predictions (risk_level);
CREATE INDEX IF NOT EXISTS idx_pred_origin ON public.flight_predictions (origin_airport);
CREATE INDEX IF NOT EXISTS idx_pred_timestamp ON public.flight_predictions (prediction_timestamp DESC);

-- Table for Historical Batch KPIs (Spark SQL outputs)
CREATE TABLE IF NOT EXISTS public.batch_kpis (
    kpi_id SERIAL PRIMARY KEY,
    kpi_name VARCHAR(64) NOT NULL,
    dimension VARCHAR(64) NOT NULL,
    dimension_value VARCHAR(64) NOT NULL,
    total_flights BIGINT NOT NULL,
    delayed_flights BIGINT NOT NULL,
    delay_rate FLOAT NOT NULL,
    avg_delay_minutes FLOAT NOT NULL,
    computed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_kpi_dimension ON public.batch_kpis (dimension, dimension_value);
