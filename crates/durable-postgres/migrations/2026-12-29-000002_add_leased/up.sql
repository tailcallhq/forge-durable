-- Whether `due_at` is the end of a lease. Once that is past, the task is a leftover: its
-- worker is gone.
ALTER TABLE durable.tasks ADD COLUMN leased BOOLEAN NOT NULL DEFAULT FALSE;

-- A claim looks for leftovers and for other tasks separately.
DROP INDEX durable.tasks_due;
CREATE INDEX tasks_due ON durable.tasks (program, leased, due_at, id);
