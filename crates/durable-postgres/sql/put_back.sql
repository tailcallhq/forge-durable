-- $1: id, $2: attempts of the lease, $3: how many of them to take back, $4: delay
UPDATE durable.tasks
SET attempts = attempts - $3,
    due_at = now() + $4
WHERE id = $1
  AND attempts = $2;
