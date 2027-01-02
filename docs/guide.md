# Guide

The [README](../README.md) has an example to start from.

## How it works

1. `Engine` loads the state of the instance, calls `update`, and commits the new state together with one task per command. If another event got there first, the commit is refused and it starts over from the new state.
2. A `Worker` claims tasks that are due and leases them. It renews the lease until the result is stored, so a command can take hours.
3. The events that the handler dispatches go through step 1 in order, while it still runs. The commit that removes the task also applies the events that are left when the handler returns.

If a process dies, its leases end and other workers take over. After a restart, that can be many tasks at once. `takeover_interval` and `takeover_jitter` in `WorkerOptions` spread them out, so that they do not all call the same service at the same moment. New tasks, and retries after an error, do not wait for them. Each worker keeps its own pace, so several workers together take over faster. Any number of processes can send events and run workers.

## What a program can rely on

- **A command runs at least once.** It repeats after an error, and after a crash that hit before the result was stored. Make its side effects idempotent by `Task::id`, which stays the same. For a command that is not safe to repeat, use `Cmd::max_attempts(1)`: it then never starts twice.
- **Events arrive while the command runs.** An event that is applied stays applied, also if the attempt fails later. The next attempt may dispatch it again, so let `update` ignore a repeat, for example by a position in the event.
- **The last events are applied exactly once.** That holds for events that a handler dispatches right before it returns `Ok`, with no `.await` in between. A handler with a single result gets this without any effort.
- **No failure is silent.** Once a command is out of attempts, `Program::failed` turns it into an event. `Failure::Interrupted` means that nobody knows how far the last attempt got.
- **A handler must not block its thread.** The worker renews the lease, applies events and notices a stop only when the handler gives up its thread at an `.await`. A handler that computes or calls blocking code for longer than the lease, with no `.await`, loses it: the command can start again while the first attempt still runs, and the result of the first is lost. With `Cmd::max_attempts(1)`, the program gets `Failure::Interrupted` instead. Move such work to `tokio::task::spawn_blocking` and await it, or call `tokio::task::yield_now().await` often. Awaiting Tokio's channels, sockets and timers often is enough, also if they are always ready. A future of another library may never give up the thread while it is ready, so call `yield_now` there too.
- **A command is dropped when its lease cannot be renewed.** If the storage does not answer until the lease ends, the worker drops the handler at its next `.await`, and the command can start again elsewhere. Two things can go on beside the new attempt: work that the handler moved to `spawn_blocking`, and for a short time the handler itself, if its process was frozen for longer than the lease.
- **Commands run concurrently and in no fixed order.** To run them one after another, return the next one from the update that handles the first result.
- **`Cmd::after` is a durable timer.** There is no way to cancel a single command. Let `update` ignore an event that comes too late.
- **`Cmd::at_next` runs a command at the next time of a `Schedule`**, a cron expression in a time zone. It runs once. To repeat it, return it again from `update`, for the result and also for `Program::failed`. So the program decides when to stop, what to do after a failure, and whether to change the schedule. Let the handler dispatch an event each time, or the chain ends.
- **A schedule never runs the same time twice in a row, and never catches up.** The next time counts from when the result is stored, by the clock of the process that stores it, so keep the clocks of your machines in sync: one that is behind can run a quick command twice for the same time. Times that pass while the command still runs are skipped. If no worker runs, the command runs once as soon as there is one, and then follows the schedule again.
- **A fixed time runs once, also when the clocks change.** A schedule has fixed times if its seconds, minutes and hours have no `*` and no `/`, such as `30 2 * * *`, `30 2,14 * * *` or `30 1-3 * * *`. Times that the clocks skip in spring come right after the gap, as one if there are several. A time that they repeat in autumn comes only the first time. Any other schedule, such as `*/15 * * * *` or `0 0-23/2 * * *`, skips the gap and runs in both passes of the repeated hour.
- **`Engine::stop` interrupts an instance, and `Engine::resume` lets it go on.** See [Stop and resume](#stop-and-resume).
- **`send_once` ignores a repeat.** Give the event an id, and retry it as often as needed. After an error from plain `send`, the event may have been stored.
- **Instances belong to an owner**, a user within an Org. The same id of another owner is another instance, so there is no way to reach it by accident. Checking who the caller is stays the job of the caller.

Every event rewrites the whole state. Keep large data, such as a transcript, elsewhere and only its id in the state.

A new release must be able to read the states and commands that are stored, so give new fields a default. While a deploy runs, the old release leaves commands that it cannot read to the new one. It does the same with the commands of an instance whose state it cannot read. It checks both before it starts a command, so this uses up no attempt.

Nothing removes instances or the event ids of `send_once` yet. A worker reports problems through `tracing`, so its binary has to install a subscriber.

`WorkerOptions::builder()` has every setting of a worker, each with a default. Set only what your service needs to change. The settings of a store, such as the timeouts of Postgres, are arguments of that store.

### How long a lease lasts

A worker renews a lease `lease_renewals` times before it ends, at even distances: with the default options, 10 and 20 seconds into a lease of 30. If a renewal fails, the next one comes after the same wait. Once no more than one such wait is left of the lease, it tries again after half of what is left, up to three times: if calls fail at once, at 25, 27.5 and 28.75 seconds. It does the same after a slow claim, and always tries at least once. Once the lease ends, it drops the command.

If a claim takes longer than the whole lease, the worker does not start the command, and logs a warning. It gives the attempt back, so this uses up none, and claims nothing else until then. The attempt only counts if another worker has taken the task over by then, or if the instance was stopped meanwhile, also if it was resumed again. It may count if the call that gives it back fails or takes longer than `store_timeout`, as the storage may have carried it out anyway. A second warning then says so. While every claim is this slow, the command waits and the program is not told, so watch for the warning and set a longer `lease`.

So a call of the storage must fail well before the lease ends, or there is no time to try again. Limit a call, such as with `operation_timeout` of Postgres, to `lease / (lease_renewals + 1)` or less: 10 seconds with the default options. Keep `lease_renewals` at 2 or more, as with 1 a call that takes this long leaves no time for a second try. A shorter limit leaves more time for the next tries, and a longer `lease` survives a longer outage, but then another worker also takes over later after a crash.

## Stop and resume

`engine.stop(&instance)` interrupts one instance of any program, from any process. Once it returns:

- No command of the instance starts, no timer goes off and nothing is retried. This survives a restart.
- No event is applied. `send` and `send_once` fail with `Error::Stopped`, and `send_once` can use the same id again later. Events of a command that still runs are dropped.
- Commands that run are dropped at their next `.await`. A worker on a clone of the engine that stops the instance does this at once. Every other worker does it when it next renews the lease: with the default options, within 10 seconds. More `lease_renewals` or a shorter `lease` make that sooner. A handler that blocks its thread, or work that it spawned elsewhere, goes on.

Side effects that already happened stay. The state stays too, and `Engine::state` still returns it.

`engine.resume(&instance)` tells the program that it was interrupted: it applies the event of `Program::resumed`. The same commit lets the commands go on, so do not return them from `update` again:

- A command that ran at the stop starts over, with the same `Task::id`. As after a crash, the interrupted attempt counts. If it was the last one, `Program::failed` gets `Failure::Interrupted`.
- A delay went on during the stop. If it is over, the command runs at once.
- After a quick resume, the new attempt can start while a worker in another process has not noticed the stop yet and still runs the old one. Nothing that the old one dispatches is applied, but its side effects can overlap, so make them idempotent by `Task::id`.

Both return `false` if there was nothing to do, so repeat them after an error. If a call fails with a timeout, or you drop it, it may still take effect, but not after a later `stop` or `resume` of the instance has returned. So the last call that returned counts, also if it returned `false`. Every process that can reach the storage can stop every instance in it, whichever process started it. Whether a caller may do so is for your application to check, as for events.

## Use it with Postgres

`Postgres` has a connection pool of its own, with the limits that you pass, so a busy worker cannot use up the connections of the rest of your application. The tests run on the latest Postgres. There is no TLS to Postgres: a URL with `sslmode=require` fails to connect.

Set `connection_timeout` to `operation_timeout` or less. An attempt to connect goes on after its operation has timed out, and keeps its place among the `max_connections`. If Postgres or the network leaves such attempts without an answer, their places become free only after `connection_timeout`, so a longer one delays the recovery.

A firewall or a failover can drop idle connections without closing them. `Postgres` checks a connection before it uses it, and waits up to `connection_timeout` for the answer. If none comes, it replaces this connection and all others that have not answered since the check began, instead of waiting for each of them. Calls that were already checking such a connection wait too. With a `connection_timeout` of less than half of `operation_timeout`, a call has time left to open a new connection. Otherwise it can fail with `Timeout`, and the next one finds a new connection.

Everything it stores is in the Postgres schema `durable`: the tables `instances`, `events` and `tasks`, and the list of its applied migrations. So it can share a database with your own tables and migrations.

Its connections always use the isolation level `read committed`, also if the database or its user has a stricter default. Your own connections keep that default.

`Postgres::migrate` creates and updates all of this. Run it before a new release starts. The first run creates the schema, so its user needs the `CREATE` privilege on the database. While it runs, it uses one of the `max_connections`. If there is only one, other calls of the same `Postgres` and its clones wait for it, and can fail with `Timeout`.

## Use it with a JSON file

`JsonFile::new("store.json", lock_retry)` needs no setup. `lock_retry` is the wait before it tries again to lock a file that another process or task is changing. It creates the file with the first change, and two files beside it that end in `.lock` and `.new`. States and commands are in it as plain JSON, so you can read them.

A change survives a crash: it writes a new file and then swaps the two. Several processes can share the file, because each change takes a lock. That lock may not work on a network drive, so keep the file on a local disk.

The path can be a symbolic link, also to a file that does not exist yet. Every change then goes to the file that the link points to, and the two other files are beside that one. Do not use hard links: the first change separates them, and each then has its own states and commands.

Every change rewrites the whole file, so it gets slower as the file grows. Use Postgres for a service.

## Use another storage

Implement `durable::Storage`, whose methods say what they must do. A caller can give up on any call. A `commit` or `stop` that it gave up on must not take effect after a later one for the same instance has returned, so let the later one wait for it or make it conflict. Then add it to the macro in `crates/durable-postgres/tests/contract.rs`, which runs the same tests against every storage. `durable::Memory` is one for tests, and follows Tokio's clock, also for schedules: pause it, move it with `tokio::time::advance`, and look at what happened. `crates/verify` runs whole programs against every storage.

## Develop

The tests of `durable-postgres` need a real Postgres, which they write to. [cargo-nextest](https://nexte.st) runs all tests in parallel.

To reproduce a race condition, write a test with `Setup::race` in `crates/durable/tests/worker.rs`. It runs on Tokio's paused clock and repeats the same steps with 200 seeds, which decide how long each call to the storage takes. A failure names the first seed for each outcome. Postgres and the JSON file cannot follow that clock, so their tests use real time.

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
