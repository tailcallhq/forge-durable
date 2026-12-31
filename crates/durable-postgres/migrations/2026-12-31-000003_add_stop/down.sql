DROP INDEX durable.tasks_instance;
DROP INDEX durable.tasks_due;
CREATE INDEX tasks_due ON durable.tasks (program, leased, due_at, id);
ALTER TABLE durable.tasks DROP COLUMN is_held;
ALTER TABLE durable.instances DROP COLUMN is_stopped;
