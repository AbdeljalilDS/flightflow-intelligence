-- FlightFlow Intelligence - Base SOURCE (voie chaude)
-- Table des departs de vols, capturee par Debezium via le WAL logique.
-- Le simulateur Python insere une ligne par vol ; Debezium publie chaque
-- mutation dans Kafka (topic flight_cdc.public.flight_departures).
--
-- FIX securite : Le role 'flight' n'a plus SUPERUSER.
--   Debezium a besoin uniquement de : LOGIN + REPLICATION + acces a la table.
--   Principe du moindre privilege applique.

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'flight') THEN
        -- REPLICATION requis par Debezium pour lire le WAL logique
        -- SUPERUSER retire : violation du principe du moindre privilege
        CREATE ROLE flight WITH LOGIN PASSWORD 'flight' REPLICATION;
    END IF;
END
$$;

-- Acces minimal necessaire au role applicatif
GRANT CONNECT ON DATABASE flightdb TO flight;
GRANT USAGE  ON SCHEMA public TO flight;
GRANT SELECT, INSERT, UPDATE ON public.flight_departures TO flight;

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
    scheduled_departure   INTEGER     NOT NULL,   -- HHMM (ex: 1430 = 14h30)
    distance              DOUBLE PRECISION NOT NULL,
    scheduled_time        DOUBLE PRECISION NOT NULL, -- duree programmee en minutes
    arrival_delay         DOUBLE PRECISION,          -- retard reel a l'arrivee (minutes)
    is_delayed            INTEGER,                   -- 1 si retard >= 15 min (standard FAA), 0 sinon
    created_at            TIMESTAMP   NOT NULL DEFAULT NOW()
);

-- REPLICA IDENTITY FULL : Debezium recoit l'etat complet de la ligne (avant + apres mutation)
-- Necessaire pour que ExtractNewRecordState (SMT unwrap) fonctionne correctement
ALTER TABLE public.flight_departures REPLICA IDENTITY FULL;

-- Index pour les verifications et les requetes de controle
CREATE INDEX IF NOT EXISTS idx_flight_dep_created_at ON public.flight_departures (created_at);
CREATE INDEX IF NOT EXISTS idx_flight_dep_route      ON public.flight_departures (origin_airport, destination_airport);
CREATE INDEX IF NOT EXISTS idx_flight_dep_airline    ON public.flight_departures (airline);

-- Publication logique : expose la table au slot de replication Debezium
DROP PUBLICATION IF EXISTS flightflow_pub;
CREATE PUBLICATION flightflow_pub FOR TABLE public.flight_departures;
