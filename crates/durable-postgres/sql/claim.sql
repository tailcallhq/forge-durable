-- $1: program, $2: limit, $3: how many of them may be leftovers, $4: how long the lease is
-- Materialized, so that Postgres runs each subquery only once: a plan that repeats one
-- would claim more than the limit.
WITH leftovers AS MATERIALIZED (
    SELECT id, due_at
    FROM durable.tasks
    WHERE program = $1
      AND leased
      AND NOT is_held
      AND due_at <= now()
    ORDER BY due_at, id
    LIMIT LEAST($2, $3)
    FOR UPDATE SKIP LOCKED
), others AS MATERIALIZED (
    SELECT id, due_at
    FROM durable.tasks
    WHERE program = $1
      AND NOT leased
      AND NOT is_held
      AND due_at <= now()
    ORDER BY due_at, id
    LIMIT $2 - (SELECT count(*) FROM leftovers)
    FOR UPDATE SKIP LOCKED
), due AS (
    SELECT id, due_at, TRUE AS leftover FROM leftovers
    UNION ALL
    SELECT id, due_at, FALSE AS leftover FROM others
), claimed AS (
    UPDATE durable.tasks AS task
    SET attempts = task.attempts + 1,
        leased = TRUE,
        due_at = now() + $4
    FROM due
    WHERE task.id = due.id
    RETURNING
        task.id, task.org_id, task.user_id, task.instance_id, task.command,
        task.attempts, task.max_attempts, due.leftover, due.due_at
)
SELECT id, org_id, user_id, instance_id, command, attempts, max_attempts, leftover
FROM claimed
ORDER BY leftover DESC, due_at, id;
