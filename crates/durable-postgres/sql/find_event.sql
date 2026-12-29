-- $1: program, $2: org_id, $3: user_id, $4: instance_id, $5: id
SELECT id
FROM durable.events
WHERE program = $1
  AND org_id = $2
  AND user_id = $3
  AND instance_id = $4
  AND id = $5;
