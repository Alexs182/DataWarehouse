/*
 Attach to the dev / prod database prior to running if you are running this within datagrip / other  SQL database manager.
 */


CREATE DATABASE dev;

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS dev.bronze.iss_now(
    event_id text PRIMARY KEY,
    entity_id text NOT NULL,
    entity jsonb,
    event_occurred_timestamp timestamptz NOT NULL,
    event_ingested_timestamp timestamptz NOT NULL
)