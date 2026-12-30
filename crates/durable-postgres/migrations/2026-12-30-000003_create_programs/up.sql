-- Where the tasks of each program are delivered.
CREATE TABLE durable.programs (
    id TEXT PRIMARY KEY,
    address TEXT NOT NULL
);

-- For a worker that claims the tasks of every program.
CREATE INDEX tasks_due_of_any ON durable.tasks (leased, due_at, id);
