-- $1: program, $2: org_id, $3: user_id, $4: instance_id. The others have one value for
-- each task: $5: id, $6: command, $7: max_attempts, $8: delay
INSERT INTO durable.tasks (
    id, program, org_id, user_id, instance_id, command, max_attempts, due_at
)
SELECT id, $1, $2, $3, $4, command, max_attempts, now() + delay
FROM unnest($5, $6, $7, $8) AS new (id, command, max_attempts, delay);
