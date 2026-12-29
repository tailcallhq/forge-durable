-- The schema `durable` exists already: it also holds the list of applied migrations.
-- States and commands are TEXT, not JSONB, which
-- cannot store the escape \u0000 and does not keep the order of keys.

CREATE TABLE durable.instances (
    program TEXT NOT NULL,
    org_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    id TEXT NOT NULL,
    version BIGINT NOT NULL,
    state TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (program, org_id, user_id, id)
);

-- The ids of events that an instance must not take twice.
CREATE TABLE durable.events (
    program TEXT NOT NULL,
    org_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    id UUID NOT NULL,
    PRIMARY KEY (program, org_id, user_id, instance_id, id),
    FOREIGN KEY (program, org_id, user_id, instance_id)
        REFERENCES durable.instances (program, org_id, user_id, id) ON DELETE CASCADE
);

CREATE TABLE durable.tasks (
    id UUID PRIMARY KEY,
    program TEXT NOT NULL,
    org_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    command TEXT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    -- NULL leaves it to the worker.
    max_attempts BIGINT,
    -- When it may be claimed: after its delay, or once the current lease ends.
    due_at TIMESTAMPTZ NOT NULL,
    FOREIGN KEY (program, org_id, user_id, instance_id)
        REFERENCES durable.instances (program, org_id, user_id, id) ON DELETE CASCADE
);

CREATE INDEX tasks_due ON durable.tasks (program, due_at, id);
