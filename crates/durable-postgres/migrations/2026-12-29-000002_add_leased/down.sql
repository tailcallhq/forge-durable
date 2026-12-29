DROP INDEX durable.tasks_due;
CREATE INDEX tasks_due ON durable.tasks (program, due_at, id);
ALTER TABLE durable.tasks DROP COLUMN leased;
