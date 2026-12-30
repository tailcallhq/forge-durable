# durable-worker

Runs the tasks of every durable program in one Postgres database. It contains no program: each one runs in a service of its own, which the worker calls over HTTP. So you deploy the worker once, and not again when a program changes or a new one appears. The [guide](../../docs/guide.md#run-one-worker-for-every-program) shows what a service needs.

```bash
DURABLE_WORKER_DATABASE_URL=postgres://app:app@localhost:5436/app cargo run -p durable-worker
```

The tables must exist: a service creates them with `Postgres::migrate`. Run as many workers as you like. On `SIGTERM` or Ctrl-C the worker claims nothing more and waits for the tasks that it has delivered. You can kill it then, as they go on without it.

The names of these environment variables start with `DURABLE_WORKER_`. Those that end in `_MS` are in milliseconds.

| Variable | Default | What it sets |
| --- | --- | --- |
| `DATABASE_URL` | Required | The database that the services use. |
| `IDENTITY` | `google` | How services recognize the worker: `google` sends an ID token of the service account that it runs as on Google Cloud. `none` sends nothing: only for development. |
| `METADATA_URL` | That of Google Cloud | Where it gets the ID tokens. |
| `METADATA_TIMEOUT_MS` | `5000` | How long it waits for an ID token. |
| `CONCURRENCY` | `100` | How many tasks of all programs together it delivers at once. |
| `LEASE_MS` | `60000` | How long a service has to start a task, including its own start. |
| `POLL_INTERVAL_MS` | `1000` | The longest wait before it notices a new task. |
| `TAKEOVER_INTERVAL_MS` | `1000` | The shortest wait between two tasks that it takes over after a crash. `0` takes over all at once. |
| `TAKEOVER_JITTER_MS` | `500` | The most that it adds to that wait, at random. |
| `REFUSED_DELAY_MS` | `10000` | The wait before it tries again when a service is down or refuses a task. |
| `CONNECT_TIMEOUT_MS` | `5000` | How long it tries to connect to a service. |
| `REQUEST_TIMEOUT_MS` | `3600000` | How long it waits for the outcome of a task. A longer one goes on in its service. |
| `DATABASE_OPERATION_TIMEOUT_MS` | `5000` | Of an operation on the database. |
| `DATABASE_CONNECTION_TIMEOUT_MS` | `5000` | Of a connection to the database. |
| `DATABASE_MAX_CONNECTIONS` | `5` | How many connections it opens. |
