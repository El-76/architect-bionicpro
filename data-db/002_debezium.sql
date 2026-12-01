-- Run once after sensor_measurements exists (also mounted for fresh volumes).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium') THEN
        EXECUTE 'CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD ''debezium_password''';
    END IF;
END
$$;
ALTER ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium_password';
GRANT CONNECT ON DATABASE data_db TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON TABLE public.sensor_measurements TO debezium;

-- The publication is created by the database owner; the connector only consumes it.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        EXECUTE 'CREATE PUBLICATION dbz_publication FOR TABLE public.sensor_measurements';
    END IF;
END
$$;
