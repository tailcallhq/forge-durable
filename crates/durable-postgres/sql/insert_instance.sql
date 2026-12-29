-- $1: program, $2: org_id, $3: user_id, $4: id, $5: state
INSERT INTO durable.instances (program, org_id, user_id, id, version, state)
VALUES ($1, $2, $3, $4, 1, $5)
ON CONFLICT DO NOTHING;
