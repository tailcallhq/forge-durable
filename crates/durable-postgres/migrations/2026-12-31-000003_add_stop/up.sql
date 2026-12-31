ALTER TABLE durable.instances ADD COLUMN is_stopped BOOLEAN NOT NULL DEFAULT FALSE;

-- Whether the instance is stopped. It is here as well, so that a claim does not read the
-- tasks of all stopped instances each time.
ALTER TABLE durable.tasks ADD COLUMN is_held BOOLEAN NOT NULL DEFAULT FALSE;

DROP INDEX durable.tasks_due;
CREATE INDEX tasks_due ON durable.tasks (program, leased, due_at, id) WHERE NOT is_held;

-- To stop and resume an instance.
CREATE INDEX tasks_instance ON durable.tasks (program, org_id, user_id, instance_id);
