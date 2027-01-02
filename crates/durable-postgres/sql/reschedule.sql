-- $1: id, $2: attempts of the lease, $3: how many of them to take back, $4: delay,
-- $5: whether the lease goes on for at least that long
UPDATE durable.tasks
SET attempts = attempts - $3,
    leased = $5,
    due_at = CASE WHEN $5 THEN greatest(due_at, now() + $4) ELSE now() + $4 END
WHERE id = $1
  AND attempts = $2
  AND leased;
