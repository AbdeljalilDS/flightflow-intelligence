-- FlightFlow Intelligence - Base SOURCE (voie chaude)
-- Table des departs de vols, capturee par Debezium via le WAL logique.
-- Le simulateur Python insere une ligne par vol ; Debezium publie chaque
-- mutation dans Kafka (topic flight_cdc.public.flight_departures).

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'flight') THEN
        CREATE ROLE flight WITH LOGIN PASSWORD 'flight' SUPERUSER REPLICATION;
    END IF;
END
$$;
GRANT ALL PRIVILEGES ON DATABASE flightdb TO flight;

CREATE TABLE IF NOT EXISTS public.flight_departures (
    flight_id             VARCHAR(64) PRIMARY KEY,
    year                  INTEGER     NOT NULL,
    month                 INTEGER     NOT NULL,
    day                   INTEGER     NOT NULL,
    day_of_week           INTEGER     NOT NULL,
    airline               VARCHAR(8)  NOT NULL,
    flight_number         INTEGER     NOT NULL,
    origin_airport        VARCHAR(8)  NOT NULL,
    destination_airport   VARCHAR(8)  NOT NULL,
    scheduled_departure   INTEGER     NOT NULL,   -- HHMM
    distance              DOUBLE PRECISION NOT NULL,
    scheduled_time        DOUBLE PRECISION NOT NULL, -- minutes
    arrival_delay         DOUBLE PRECISION,
    is_delayed            INTEGER,
    created_at            TIMESTAMP   NOT NULL DEFAULT NOW()
);

-- REPLICA IDENTITY FULL : Debezium recoit l'etat complet de la ligne (avant + apres)
ALTER TABLE public.flight_departures REPLICA IDENTITY FULL;

-- Index utiles pour les verifications et les requetes de controle
CREATE INDEX IF NOT EXISTS idx_flight_dep_created_at ON public.flight_departures (created_at);
CREATE INDEX IF NOT EXISTS idx_flight_dep_route      ON public.flight_departures (origin_airport, destination_airport);

-- Publication logique : tout le contenu de la table est publie
DROP PUBLICATION IF EXISTS flightflow_pub;
CREATE PUBLICATION flightflow_pub FOR TABLE public.flight_departures;
