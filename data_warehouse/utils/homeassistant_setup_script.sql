/* Set up the database to sync the homeassistant data too. */

CREATE DATABASE homeassistant;


/* Set up the user that home assistant uses for the data write */

CREATE USER ha_recorder WITH PASSWORD '';
ALTER DATABASE homeassistant OWNER TO ha_recorder;
GRANT ALL ON SCHEMA public TO ha_recorder;

CREATE USER ha_exporter WITH PASSWORD '';
GRANT CONNECT ON DATABASE homeassistant TO ha_exporter;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ha_exporter;
ALTER DEFAULT PRIVILEGES FOR ROLE ha_recorder IN SCHEMA public
  GRANT SELECT ON TABLES TO ha_exporter;