-- $1: program, or NULL for every one that has an address, $2: limit,
-- $3: how many of them may be leftovers, $4: how long the lease is
-- Materialized, so that Postgres runs each subquery only once: a plan that repeats one
-- would claim more than the limit.
WITH leftovers AS MATERIALIZED (
    SELECT id, due_at
    FROM durable.tasks
    WHERE (program = $1 OR ($1 IS NULL AND program IN (SELECT id FROM durable.programs)))
      AND leased
      AND due_at <= now()
    ORDER BY due_at, id
    LIMIT LEAST($2, $3)
    FOR UPDATE SKIP LOCKED
), others AS MATERIALIZED (
    SELECT id, due_at
    FROM durable.tasks
    WHERE (program = $1 OR ($1 IS NULL AND program IN (SELECT id FROM durable.programs)))
      AND NOT leased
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
      -- Postgres cannot tell how few rows are due, and would otherwise read every task.
      AND task.id = ANY (ARRAY(SELECT id FROM due))
    RETURNING
        task.id, task.program, task.org_id, task.user_id, task.instance_id, task.command,
        task.attempts, task.max_attempts, due.leftover, due.due_at
)
SELECT
    claimed.id, claimed.program, programs.address, claimed.org_id, claimed.user_id,
    claimed.instance_id, claimed.command, claimed.attempts, claimed.max_attempts,
    claimed.leftover
FROM claimed
LEFT JOIN durable.programs ON programs.id = claimed.program
ORDER BY claimed.leftover DESC, claimed.due_at, claimed.id;
