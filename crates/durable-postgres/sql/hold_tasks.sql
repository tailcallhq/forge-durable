-- $1: program, $2: org_id, $3: user_id, $4: instance_id
-- Ends the leases as well. A task that was leased starts over as soon as it is released.
UPDATE durable.tasks
SET is_held = TRUE,
    leased = FALSE,
    due_at = CASE WHEN leased THEN now() ELSE due_at END
WHERE program = $1
  AND org_id = $2
  AND user_id = $3
  AND instance_id = $4;
