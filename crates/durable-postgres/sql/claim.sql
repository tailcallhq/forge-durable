-- $1: program, $2: limit, $3: how long the lease is
-- Materialized, so that Postgres runs the subquery only once: a plan that repeats it
-- would claim more than the limit.
WITH due AS MATERIALIZED (
    SELECT id, due_at
    FROM durable.tasks
    WHERE program = $1
      AND due_at <= now()
    ORDER BY due_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
), claimed AS (
    UPDATE durable.tasks AS task
    SET attempts = task.attempts + 1,
        due_at = now() + $3
    FROM due
    WHERE task.id = due.id
    RETURNING
        task.id, task.org_id, task.user_id, task.instance_id, task.command,
        task.attempts, task.max_attempts, due.due_at
)
SELECT id, org_id, user_id, instance_id, command, attempts, max_attempts
FROM claimed
ORDER BY due_at, id;
