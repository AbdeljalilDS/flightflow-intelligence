-- ==============================================================================
-- FlightFlow Intelligence - PostgreSQL Source Initialization Script
-- ==============================================================================

-- Create Flight Departures Table for CDC Ingestion
CREATE TABLE IF NOT EXISTS public.flight_departures (
    flight_id VARCHAR(64) PRIMARY KEY,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    airline VARCHAR(8) NOT NULL,
    flight_number INTEGER NOT NULL,
    origin_airport VARCHAR(8) NOT NULL,
    destination_airport VARCHAR(8) NOT NULL,
    scheduled_departure INTEGER NOT NULL,
    distance FLOAT NOT NULL,
    scheduled_time FLOAT NOT NULL,
    arrival_delay FLOAT,
    is_delayed INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for real-time querying and ordering
CREATE INDEX IF NOT EXISTS idx_flight_dep_time ON public.flight_departures (scheduled_departure);
CREATE INDEX IF NOT EXISTS idx_flight_origin ON public.flight_departures (origin_airport);
CREATE INDEX IF NOT EXISTS idx_flight_airline ON public.flight_departures (airline);

-- Set replica identity to DEFAULT or FULL (required for Debezium CDC)
ALTER TABLE public.flight_departures REPLICA IDENTITY FULL;

-- Ensure logical replication permissions
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO postgres;
