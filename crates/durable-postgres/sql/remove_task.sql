-- $1: id, $2: attempts of the lease
DELETE FROM durable.tasks
WHERE id = $1
  AND attempts = $2
  AND leased;
