-- In UTC, as Diesel reads a TIMESTAMP into the time type of Rust, but no TIMESTAMPTZ.
SELECT now() AT TIME ZONE 'UTC' AS now;
