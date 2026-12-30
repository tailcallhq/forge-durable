# Guide

The [README](../README.md) has an example to start from.

## How it works

1. `Engine` loads the state of the instance, calls `update`, and commits the new state together with one task per command. If another event got there first, the commit is refused and it starts over from the new state.
2. A `Worker` claims tasks that are due, leases them, and delivers each to the `Runner` of its program.
3. The `Runner` runs the handler, and renews the lease meanwhile, so a command can take hours. The events that the handler dispatches go through step 1 in order, while it still runs. The commit that removes the task also applies the events that are left when the handler returns.

The worker knows no program. The runner can be in the same process, as in the example, or in a service of its own: see [Run one worker for every program](#run-one-worker-for-every-program).

If a process dies, its leases end and the tasks are delivered again. After a restart, that can be many tasks at once. `takeover_interval` and `takeover_jitter` in `WorkerOptions` spread them out, so that they do not all call the same service at the same moment. New tasks, and retries after an error, do not wait for them. Each worker keeps its own pace, so several workers together take over faster. Any number of processes can send events and run workers.

## What a program can rely on

- **A command runs at least once.** It repeats after an error, and after a crash that hit before the result was stored. Make its side effects idempotent by `Task::id`, which stays the same. For a command that is not safe to repeat, use `Cmd::max_attempts(1)`: it then never starts twice.
- **Events arrive while the command runs.** An event that is applied stays applied, also if the attempt fails later. The next attempt may dispatch it again, so let `update` ignore a repeat, for example by a position in the event.
- **The last events are applied exactly once.** That holds for events that a handler dispatches right before it returns `Ok`, with no `.await` in between. A handler with a single result gets this without any effort.
- **No failure is silent.** Once a command is out of attempts, `Program::failed` turns it into an event. `Failure::Interrupted` means that nobody knows how far the last attempt got.
- **Commands run concurrently and in no fixed order.** To run them one after another, return the next one from the update that handles the first result.
- **`Cmd::after` is a durable timer.** There is no way to cancel a command. Let `update` ignore an event that comes too late.
- **`send_once` ignores a repeat.** Give the event an id, and retry it as often as needed. After an error from plain `send`, the event may have been stored.
- **Instances belong to an owner**, a user within an Org. The same id of another owner is another instance, so there is no way to reach it by accident. Checking who the caller is stays the job of the caller.

Every event rewrites the whole state. Keep large data, such as a transcript, elsewhere and only its id in the state.

A new release must be able to read the states and commands that are stored, so give new fields a default. While a deploy runs, the old release leaves commands that it cannot read to the new one.

Nothing removes instances or the event ids of `send_once` yet. Workers and runners report problems through `tracing`, so their binaries have to install a subscriber.

`WorkerOptions` has every setting of a worker, and `RunnerOptions` those of a program, such as its retries. None has a default, so read them from the config of your binary. The settings of a store, such as the timeouts of Postgres, are arguments of that store.

## Run one worker for every program

The binary [`durable-worker`](../crates/durable-worker/README.md) runs the tasks of every program in a Postgres database. It contains none of them, so you deploy it once. A new program, or a change to one, is a deploy of the service of that program only.

That service has the program and its handler. It takes tasks over HTTP, and registers the URL where it does so each time it starts:

```text
let engine = Engine::new(MyProgram, postgres);
let runner = Runner::new(engine.clone(), MyHandler, options);
let app = Router::new().nest("/durable/my-program", durable_http::service(runner, access));
engine.register("https://my-service.example.com/durable/my-program").await?;
```

- **The service and the worker use the same database.** The worker claims a task, and the service stores what became of it.
- **Only the worker may call this URL.** Whoever can call it can run any command for any user. `Access::Google` checks an ID token of the service account of the worker. Use `Access::Anyone` only for development.
- **A task of a program that is not registered waits** until it is.
- **If the service is down, its tasks wait too.** The worker tries again after `refused_delay`, which does not count as an attempt.
- **A command does not depend on the worker once it has started.** The service renews the lease, so the command goes on if the worker restarts. On Cloud Run, a service whose CPU is only allocated during requests may stop then. The lease ends, and the command starts again.
- **All programs share the `concurrency` of the workers.** One with many slow commands can keep the others waiting, so allow more than all of them need, or run more workers.
- **A worker in another process sees an event only at its next poll.** It looks for the next command at once when one is done, so the steps of an instance follow each other without this wait.

To reach services in another way than HTTP, implement `durable::Destination`.

## Use it with Postgres

`Postgres` has a connection pool of its own, with the limits that you pass, so a busy worker cannot use up the connections of the rest of your application. The tests run on the latest Postgres. There is no TLS to Postgres: a URL with `sslmode=require` fails to connect.

Everything it stores is in the Postgres schema `durable`: the tables `instances`, `events` and `tasks`, and the list of its applied migrations. So it can share a database with your own tables and migrations.

`Postgres::migrate` creates and updates all of this. Run it before a new release starts. The first run creates the schema, so its user needs the `CREATE` privilege on the database.

## Use it with a JSON file

`JsonFile::new("store.json", lock_retry)` needs no setup. `lock_retry` is the wait before it tries again to lock a file that another process or task is changing. It creates the file with the first change, and two files beside it that end in `.lock` and `.new`. States and commands are in it as plain JSON, so you can read them.

A change survives a crash: it writes a new file and then swaps the two. Several processes can share the file, because each change takes a lock. That lock may not work on a network drive, so keep the file on a local disk.

Every change rewrites the whole file, so it gets slower as the file grows. Use Postgres for a service.

## Use another storage

Implement `durable::Storage`, whose methods say what they must do. Then add it to the macro in `crates/durable-postgres/tests/contract.rs`, which runs the same tests against every storage. `durable::Memory` is one for tests, and follows Tokio's paused clock.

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
