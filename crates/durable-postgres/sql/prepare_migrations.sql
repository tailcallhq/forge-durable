-- The key is arbitrary; the lock makes a second migration run wait for the first.
SELECT pg_advisory_lock(4097115283);

-- Not `IF NOT EXISTS`, which needs the privilege to create schemas even if it exists.
DO $$ BEGIN
    IF to_regnamespace('durable') IS NULL THEN
        CREATE SCHEMA durable;
    END IF;
END $$;

-- Puts Diesel's list of migrations into the schema as well, so that it cannot mix them
-- up with the migrations of the application.
SET search_path TO durable;
