-- $1: program, $2: org_id, $3: user_id, $4: id, $5: state, $6: the version it must have
UPDATE durable.instances
SET version = version + 1,
    state = $5,
    updated_at = now()
WHERE program = $1
  AND org_id = $2
  AND user_id = $3
  AND id = $4
  AND version = $6;
