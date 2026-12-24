/* Setup the postgres user for dagster */

CREATE USER dagster WITH PASSWORD 'f8e5879181c3e3aaf00e6c691b4de3f814a3175c40d0ee81';
CREATE DATABASE dagster OWNER dagster;