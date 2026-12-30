# Guide

The [README](../README.md) has an example to start from.

## How it works

1. `Engine` loads the state of the instance, calls `update`, and commits the new state together with one task per command. If another event got there first, the commit is refused and it starts over from the new state.
2. A `Worker` claims tasks that are due and leases them. It renews the lease while the handler runs, so a command can take hours.
3. The events that the handler dispatches go through step 1 in order, while it still runs. The commit that removes the task also applies the events that are left when the handler returns.

If a process dies, its leases end and other workers take over. After a restart, that can be many tasks at once. `takeover_interval` and `takeover_jitter` in `WorkerOptions` spread them out, so that they do not all call the same service at the same moment. New tasks, and retries after an error, do not wait for them. Each worker keeps its own pace, so several workers together take over faster. Any number of processes can send events and run workers.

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

Nothing removes instances or the event ids of `send_once` yet. A worker reports problems through `tracing`, so its binary has to install a subscriber.

`WorkerOptions` has every setting of a worker, and none has a default, so read them from the config of your binary. The settings of a store, such as the timeouts of Postgres, are arguments of that store.

## Run programs in other services

The binary [`durable-worker`](../crates/durable-worker/README.md) runs any number of programs and contains none of them. Each program lives in a service, which has no database: it only answers the worker. The worker reads the programs and the URLs of their services from its config when it starts.

```mermaid
sequenceDiagram
    participant Service
    participant Worker as Worker (config: my-program = URL)
    participant Store

    Service->>Worker: /send: an event
    Worker->>Store: load the state
    Worker->>Service: /update: state and event
    Service-->>Worker: new state and commands
    Worker->>Store: save the state, and a task for each command

    Worker->>Store: claim a task
    Worker->>Service: /run: the command
    Service-->>Worker: events, while it runs
    Note over Service,Store: each event goes through /update, as above
    Service-->>Worker: done
    Worker->>Store: remove the task
```

The service has the program and its handler, and serves both:

```text
let callbacks = durable_http::service(MyProgram, MyHandler, access);
let app = Router::new().nest("/durable/my-program", callbacks);
```

The events of the program need `Serialize` and `Deserialize`. Any process sends events and reads states through the worker, with the types of the program:

```text
let worker = WorkerClient::<MyProgram>::new(&MyProgram.id(), &worker_url, identity, options)?;
worker.send_once(&instance, event_id, &event).await?;
let state = worker.state(&instance).await?;
```

A program sends events to another one in the same way, from its handler.

- **A changed program needs no deploy of the worker.** A new one needs a new config and a restart of the worker.
- **Only the worker may call a service, and only the service of a program may send its events.** Whoever can do so can act for any user. `Access::Google` checks an ID token of the service account of the caller. Use `Access::Anyone` only for development.
- **If the service is down, its tasks wait.** The worker tries again after `refused_delay`, which does not count as an attempt. Sending an event fails meanwhile, so try again with `send_once`.
- **If the worker stops, running commands stop too.** Their handlers are dropped at the next `.await`, and the commands start again once their leases end. This counts as an attempt.
- **A command can last as long as one HTTP request.** That is `run_timeout`, and at most 60 minutes for a service on Cloud Run.
- **Each program has its own `concurrency`**, so a slow one does not keep the others waiting.

To reach programs in another way than HTTP, implement `durable::Rules` and `durable::Runner`.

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
