-- The key is arbitrary; the lock makes a second migration run wait for the first.
SELECT pg_advisory_lock(4097115283);

CREATE SCHEMA IF NOT EXISTS durable;

-- Puts Diesel's list of migrations into the schema as well, so that it cannot mix them
-- up with the migrations of the application.
SET search_path TO durable;
