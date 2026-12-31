-- $1: program, $2: org_id, $3: user_id, $4: id
UPDATE durable.instances
SET version = version + 1,
    is_stopped = TRUE,
    updated_at = now()
WHERE program = $1
  AND org_id = $2
  AND user_id = $3
  AND id = $4
  AND NOT is_stopped;
