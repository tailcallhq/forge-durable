# Example: sign-up

Asks a new user to confirm an email address, reminds them once, and gives up if they never confirm. Mail is printed, not sent.

| Crate | Directory | What it does | Depends on |
| --- | --- | --- | --- |
| `signup` | `program` | The pure `update`: states, events and commands. | `durable` |
| `signup-handler` | `handler` | Performs the commands. Knows mail only as the trait `Mailer`. | `signup`, `durable` |
| `signup-app` | `app` | The binary. Picks Postgres and a mailer, and has the settings. | all of these, `durable-postgres` |

So the rules of a sign-up are tested without a runtime, and the whole flow in memory with paused time. Only the binary knows Postgres.

## Run it

From the root of the repository:

```bash
docker compose up -d --wait
export DATABASE_URL=postgres://app:app@localhost:5436/app_test
cargo run -p signup-app -- migrate
cargo run -p signup-app -- request ada@example.com
cargo run -p signup-app -- worker
```

The worker prints the first mail, a reminder after 20 seconds, and the sign-up expires after 60. In a second terminal, with the same `DATABASE_URL`:

```bash
cargo run -p signup-app -- show ada@example.com
cargo run -p signup-app -- confirm ada@example.com
```

An address keeps its sign-up, so use a new one for each try.

## Things to try

- **Crash.** Kill the worker with `kill -9` before the reminder, and start it again: the reminder still comes.
- **Scale.** Start several workers. They share the work.
- **Fail.** Request `ada@bounce.example`. Its mail fails three times, and the sign-up ends as `Undeliverable`.
