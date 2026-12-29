# forge-durable

Durable programs in Rust. A durable program is a state machine whose state and pending work survive a crash or a deploy. You write it in the style of Elm, as a pure `(event, state) -> (command, state)`, and the engine stores the state, queues the commands, and runs them until they are done.

| Crate | What it does |
| --- | --- |
| `durable` | The engine, the worker of its task queue, and the `Backend` trait. Knows no database. |
| `durable-postgres` | `Postgres`, a backend. |

```toml
[dependencies]
durable = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
durable-postgres = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
```

## Write a program

```rust
#[derive(Clone)]
enum Event { Ordered, Paid, Declined(String) }

#[derive(Serialize, Deserialize)]
enum Command { Charge, SendReceipt }

#[derive(Default, Serialize, Deserialize)]
enum Order { #[default] New, Charging, Paid, Declined(String) }

impl Program for Orders {
    type State = Order;
    type Event = Event;
    type Command = Command;

    fn name(&self) -> &str { "orders" }

    fn update(&self, event: Event, state: Order) -> (Cmd<Command>, Order) {
        match (event, state) {
            (Event::Ordered, Order::New) => (Cmd::run(Command::Charge), Order::Charging),
            (Event::Paid, Order::Charging) => (Cmd::run(Command::SendReceipt), Order::Paid),
            (Event::Declined(why), Order::Charging) => (Cmd::none(), Order::Declined(why)),
            // Late or repeated: change nothing.
            (_, state) => (Cmd::none(), state),
        }
    }

    fn failed(&self, _: Command, failure: Failure) -> Event {
        Event::Declined(format!("{failure:?}"))
    }
}
```

`update` is pure. A `Handler` does the I/O: it performs one command and returns the event that comes out.

```rust
let postgres = Postgres::new(&url, limits)?;
postgres.migrate().await?;

let engine = Engine::new(Orders, postgres);
let worker = Worker::new(engine.clone(), handler, options);
tokio::spawn(async move { worker.run(shutdown).await });

engine.send(&instance, Event::Ordered).await?;
```

## How it works

1. `Engine` loads the state of the instance, calls `update`, and commits the new state together with one task per command. If another event got there first, the commit is refused and it starts over from the new state.
2. A `Worker` claims tasks that are due and leases them. It renews the lease while the handler runs, so a command can take hours.
3. The event that the handler returns goes through step 1, and the same commit removes the task. So each result is applied exactly once.

If a process dies, its leases end and other workers take over. Any number of processes can send events and run workers.

## What a program can rely on

- **A command runs at least once.** It repeats after an error, and after a crash that hit before the result was stored. Make its side effects idempotent by `Task::id`, which stays the same. For a command that is not safe to repeat, use `Cmd::max_attempts(1)`: it then never starts twice.
- **No failure is silent.** Once a command is out of attempts, `Program::failed` turns it into an event. `Failure::Interrupted` means that nobody knows how far the last attempt got.
- **Commands run concurrently and in no fixed order.** To run them one after another, return the next one from the update that handles the first result.
- **`Cmd::after` is a durable timer.** There is no way to cancel a command. Let `update` ignore an event that comes too late.
- **`send_once` ignores a repeat.** Give the event an id, and retry it as often as needed. After an error from plain `send`, the event may have been stored.
- **Instances belong to an owner**, a user within an Org. The same id of another owner is another instance, so there is no way to reach it by accident. Checking who the caller is stays the job of the caller.

Every event rewrites the whole state. Keep large data, such as a transcript, elsewhere and only its id in the state.

A new release must be able to read the states and commands that are stored, so give new fields a default. While a deploy runs, the old release leaves commands that it cannot read to the new one.

Nothing removes instances or the event ids of `send_once` yet. A worker reports problems through `tracing`, so its binary has to install a subscriber.

## Use it with Postgres

`Postgres` has a connection pool of its own, with the limits that you pass, so a busy worker cannot use up the connections of the rest of your application. The tests run on the latest Postgres. There is no TLS to Postgres: a URL with `sslmode=require` fails to connect.

Everything it stores is in the Postgres schema `durable`: the tables `instances`, `events` and `tasks`, and the list of its applied migrations. So it can share a database with your own tables and migrations.

`Postgres::migrate` creates and updates all of this. Run it before a new release starts. The first run creates the schema, so its user needs the `CREATE` privilege on the database.

## Use another backend

Implement `durable::Backend`, whose methods say what they must do. Then add it to the macro in `crates/durable-postgres/tests/contract.rs`, which runs the same tests against every backend. `durable::Memory` is one for tests, and follows Tokio's paused clock.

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

To change the tables, add a directory with an `up.sql` and a `down.sql` to `crates/durable-postgres/migrations`, use names with the schema such as `durable.tasks`, and update `schema.rs` by hand. The previous release must still work with the new tables, because it keeps running during a deploy.
