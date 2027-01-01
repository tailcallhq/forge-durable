-- $1: program, $2: org_id, $3: user_id, $4: id
-- Waits for a commit or stop that is under way, and returns what that leaves behind.
SELECT is_stopped
FROM durable.instances
WHERE program = $1
  AND org_id = $2
  AND user_id = $3
  AND id = $4
FOR UPDATE;
