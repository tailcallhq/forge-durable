-- $1: program
SELECT 1
FROM durable.tasks
WHERE program = $1
LIMIT 1;
