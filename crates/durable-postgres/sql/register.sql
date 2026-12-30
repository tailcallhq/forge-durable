-- $1: program, $2: address
INSERT INTO durable.programs (id, address)
VALUES ($1, $2)
ON CONFLICT (id) DO UPDATE SET address = excluded.address;
