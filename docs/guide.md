# Guide

The [README](../README.md) has an example to start from.

## How it works

1. `Handler::seed` reads an event from outside, and the worker gives it to the `Engine`. Other processes can also send events with `Engine::send`.
2. `Engine` loads the state of the instance, calls `update`, and commits the new state together with one task per command. If another event got there first, the commit is refused and it starts over from the new state.
3. A `Worker` claims tasks that are due and leases them. It renews the lease while the handler runs, so a command can take hours.
4. The event that the handler returns goes through step 2, and the same commit removes the task. So each result is applied exactly once.

If a process dies, its leases end and other workers take over. Any number of processes can send events and run workers.

## Start executions

An execution is the update for one event and everything that follows from it. `Handler::seed` returns the next event, and decides when the worker asks for the one after it:

| It returns | The worker asks again |
| --- | --- |
| `Seed::parallel(instance, event)` | Once the event is stored, so executions overlap. |
| `Seed::sequence(instance, event)` | Once the instance has no tasks left, also none that are delayed. |
| `None` | Never. `Worker::run` returns once the program has no tasks left, also none of other workers or an earlier run. |

- **A service that only gets events through `Engine::send`** must not return `None`, or its worker ends when the queue is empty. Its `seed` is `std::future::pending().await`.
- **The next call means that the last event is stored.** So a handler that reads from a queue can acknowledge the last event then. After a crash it may read an event again, so derive `Seed::id` from the event: the instance takes each id once.
- **Parallel events have no limit.** Commands wait in the queue until a worker has room, so slow down in `seed` if the queue must stay short.
- **Every worker calls `seed` of its own handler.** If several read the same events, `Seed::id` must be the same in all of them.
- **An error is tried again** with the backoff of `WorkerOptions`, without a limit, both when reading and when storing. Until it works, that worker reads no other events, but goes on with its commands.
- **A shutdown drops the call of `seed`**, and can also drop an event that was read but not stored yet.

## What a program can rely on

- **A command runs at least once.** It repeats after an error, and after a crash that hit before the result was stored. Make its side effects idempotent by `Task::id`, which stays the same. For a command that is not safe to repeat, use `Cmd::max_attempts(1)`: it then never starts twice.
- **No failure is silent.** Once a command is out of attempts, `Program::failed` turns it into an event. `Failure::Interrupted` means that nobody knows how far the last attempt got.
- **Commands run concurrently and in no fixed order.** To run them one after another, return the next one from the update that handles the first result.
- **`Cmd::after` is a durable timer.** There is no way to cancel a command. Let `update` ignore an event that comes too late.
- **`send_once` ignores a repeat.** Give the event an id, and retry it as often as needed. After an error from plain `send`, the event may have been stored.
- **Instances belong to an owner**, a user within an Org. The same id of another owner is another instance, so there is no way to reach it by accident. Checking who the caller is stays the job of the caller.

Every event rewrites the whole state. Keep large data, such as a transcript, elsewhere and only its id in the state.

A new release must be able to read the states and commands that are stored, so give new fields a default. While a deploy runs, the old release leaves commands that it cannot read to the new one.

Nothing removes instances or the event ids of `send_once` and `Seed` yet. A worker reports problems through `tracing`, so its binary has to install a subscriber.

## Use it with Postgres

`Postgres` has a connection pool of its own, with the limits that you pass, so a busy worker cannot use up the connections of the rest of your application. The tests run on the latest Postgres. There is no TLS to Postgres: a URL with `sslmode=require` fails to connect.

Everything it stores is in the Postgres schema `durable`: the tables `instances`, `events` and `tasks`, and the list of its applied migrations. So it can share a database with your own tables and migrations.

`Postgres::migrate` creates and updates all of this. Run it before a new release starts. The first run creates the schema, so its user needs the `CREATE` privilege on the database.

## Use it with a JSON file

`JsonFile::new("store.json")` needs no setup. It creates the file with the first change, and two files beside it that end in `.lock` and `.new`. States and commands are in it as plain JSON, so you can read them.

A change survives a crash: it writes a new file and then swaps the two. Several processes can share the file, because each change takes a lock. That lock may not work on a network drive, so keep the file on a local disk.

Every change rewrites the whole file, so it gets slower as the file grows. Use Postgres for a service.

## Use another driver

Implement `durable::Driver`, whose methods say what they must do. Then add it to the macro in `crates/durable-postgres/tests/contract.rs`, which runs the same tests against every driver. `durable::Memory` is one for tests, and follows Tokio's paused clock.

## Develop

The tests of `durable-postgres` need a real Postgres, which they write to. [cargo-nextest](https://nexte.st) runs all tests in parallel.

```bash
docker compose up -d --wait
export TEST_DATABASE_URL=postgres://app:app@localhost:5436/app_test
cargo nextest run --workspace
```

CI also runs these. The rules in `rules/` are for [ast-grep](https://ast-grep.github.io), and each prints how to fix what it finds.

```bash
cargo +nightly fmt --all -- --check
cargo +nightly clippy --workspace --all-targets -- -D warnings
ast-grep scan
ast-grep test
```

`crates/ci/tests/ci.rs` generates `.github/workflows/ci.yml`. Edit the Rust file and run `cargo test -p ci`.

To change the tables, add a directory with an `up.sql` and a `down.sql` to `crates/durable-postgres/migrations`, use names with the schema such as `durable.tasks`, and update the queries and row types by hand. The previous release must still work with the new tables, because it keeps running during a deploy.

Every other statement is a file in `crates/durable-postgres/sql`, so you can read exactly what Postgres runs. Its first lines name the parameters. The compiler checks neither the SQL nor the types of the parameters and columns, so every file needs a test that runs it. Diesel prepares these statements again for each call, which costs one more round trip.
