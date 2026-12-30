# durable-worker

Runs durable programs that live in other services, and stores their states in Postgres. It contains no program: its config lists them. The services need no database. The [guide](../../docs/guide.md#run-programs-in-other-services) shows what a service needs.

```bash
export DURABLE_WORKER_DATABASE_URL=postgres://app:app@localhost:5436/app
export DURABLE_WORKER_PROGRAMS='[{ "id": "my-program", "url": "http://localhost:3000/durable/my-program" }]'
export DURABLE_WORKER_IDENTITY=none
cargo run -p durable-worker
```

It creates and updates its tables when it starts. Run as many workers as you like, with the same config. On `SIGTERM` or Ctrl-C it claims nothing more and waits for the commands that run. If you kill it then, they start again on another worker.

It takes events over HTTP, so on Cloud Run it is a service. It also works between requests, so give it at least one instance, and CPU that is always allocated.

## Programs

`DURABLE_WORKER_PROGRAMS` is a JSON list:

| Field | What it is |
| --- | --- |
| `id` | What `Program::id` returns. Letters, digits, `-`, `_` and `.` only. |
| `url` | Where the service has the callbacks: `durable_http::service`. |
| `caller` | The service account that may send events for this program. Required unless `IDENTITY` is `none`. |

If you remove a program, its states and tasks stay in the database until you add it again.

## Settings

The names of these environment variables start with `DURABLE_WORKER_`. Those that end in `_MS` are in milliseconds. They hold for every program, and `CONCURRENCY` counts for each one.

| Variable | Default | What it sets |
| --- | --- | --- |
| `DATABASE_URL` | Required | The database. Only the worker needs it. |
| `PROGRAMS` | Required | See above. |
| `PORT` | `8080` | Where it takes events. |
| `IDENTITY` | `google` | How the worker and the services recognize each other: `google` uses ID tokens of their service accounts on Google Cloud. `none` checks nothing: only for development. |
| `URL` | Required for `google` | The URL that services use to reach this worker, which their tokens must name. |
| `METADATA_URL` | That of Google Cloud | Where it gets its own ID tokens. |
| `METADATA_TIMEOUT_MS` | `5000` | How long it waits for one. |
| `GOOGLE_KEYS_URL` | That of Google | Where it gets the keys to check the tokens of services. |
| `GOOGLE_KEYS_TIMEOUT_MS` | `5000` | How long it waits for them. |
| `GOOGLE_KEYS_MAX_AGE_MS` | `3600000` | How long it uses them before it gets them again. |
| `CONCURRENCY` | `100` | How many commands of a program it runs at once. |
| `LEASE_MS` | `60000` | How long after a crash another worker takes over. |
| `LEASE_RENEWALS` | `2` | How many times it renews a lease in that time. |
| `POLL_INTERVAL_MS` | `1000` | The longest wait before it notices a task of another worker, or one whose delay is over. |
| `TAKEOVER_INTERVAL_MS` | `1000` | The shortest wait between two tasks that it takes over after a crash. `0` takes over all at once. |
| `TAKEOVER_JITTER_MS` | `500` | The most that it adds to that wait, at random. |
| `MAX_ATTEMPTS` | `5` | Of a command that sets no maximum of its own with `Cmd::max_attempts`. |
| `MIN_BACKOFF_MS` | `1000` | The wait after the first failed attempt. |
| `BACKOFF_FACTOR` | `2` | Multiplies that wait after each further one. |
| `MAX_BACKOFF_MS` | `60000` | The longest such wait. |
| `REFUSED_DELAY_MS` | `10000` | The wait before it tries again when a service is down or cannot read a command. |
| `MAX_EVENT_BATCH` | `100` | How many events of a running command it applies at once. |
| `STORE_TIMEOUT_MS` | `30000` | How long it tries to apply the result of a command. |
| `STORE_RETRY_INTERVAL_MS` | `1000` | The wait between these tries. |
| `CONNECT_TIMEOUT_MS` | `5000` | How long it tries to connect to a service. |
| `UPDATE_TIMEOUT_MS` | `10000` | How long a service has to apply events. |
| `RUN_TIMEOUT_MS` | `3600000` | How long a command can take. Then it stops and counts as a failed attempt. |
| `DATABASE_OPERATION_TIMEOUT_MS` | `5000` | Of an operation on the database. |
| `DATABASE_CONNECTION_TIMEOUT_MS` | `5000` | Of a connection to the database. |
| `DATABASE_MAX_CONNECTIONS` | `5` | How many connections it opens. |
