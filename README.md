# forge-durable

Durable programs in Rust: state machines whose state and pending work survive a crash or a deploy.

You write a pure function in the style of Elm, `(event, state) -> (command, state)`. The engine stores the state, queues the commands, and retries them until they are done. Storage is swappable: Postgres for production, memory for tests.

## Install

```toml
[dependencies]
durable = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
durable-postgres = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

## Example

An order that charges a card and then sends a receipt. Run it with `cargo run -p durable --example orders`; it needs no database.

```rust
use std::convert::Infallible;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use durable::{
    Cmd, Engine, Error, Failure, Handler, Instance, InstanceId, Memory, OrgId, Owner, Program,
    Task, UserId, Worker, WorkerOptions,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Serialize, Deserialize)]
enum Order {
    #[default]
    New,
    Charging,
    Paid,
    Declined(String),
}

#[derive(Clone)]
enum Event {
    Ordered,
    Paid,
    Declined(String),
}

#[derive(Serialize, Deserialize)]
enum Command {
    Charge,
    SendReceipt,
}

struct Orders;

// The pure half: decides what happens next.
impl Program for Orders {
    type State = Order;
    type Event = Event;
    type Command = Command;

    fn name(&self) -> &str {
        "orders"
    }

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

struct Shop;

// The other half: performs the commands, and reports back with an event.
impl Handler<Orders> for Shop {
    type Error = Infallible;

    async fn handle(&self, task: Task<Command>) -> Result<Option<Event>, Infallible> {
        match task.command {
            Command::Charge => {
                println!("charging the card");
                Ok(Some(Event::Paid))
            }
            Command::SendReceipt => {
                println!("sending the receipt");
                Ok(None)
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Error<Infallible>> {
    let engine = Engine::new(Orders, Memory::default());
    let order = Instance {
        owner: Owner {
            org_id: OrgId::new("acme".into()).unwrap(),
            user_id: UserId::new("ada".into()).unwrap(),
        },
        id: InstanceId::new("order-1".into()).unwrap(),
    };
    engine.send(&order, Event::Ordered).await?;

    let options = WorkerOptions {
        concurrency: NonZeroUsize::new(10).unwrap(),
        lease: Duration::from_secs(30),
        poll_interval: Duration::from_secs(1),
        max_attempts: NonZeroU32::new(5).unwrap(),
        min_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(60),
    };
    let worker = Worker::new(engine.clone(), Shop, options);
    // Runs until this future ends. A service would pass its shutdown signal.
    worker.run(tokio::time::sleep(Duration::from_secs(1))).await;

    println!("{:?}", engine.state(&order).await?);
    Ok(())
}
```

It prints:

```text
charging the card
sending the receipt
Some(Paid)
```

`Memory` forgets everything when the process ends. To survive a crash, use Postgres instead:

```rust
let postgres = Postgres::new(&database_url, limits)?;
postgres.migrate().await?;
let engine = Engine::new(Orders, postgres);
```

A command can run more than once, for example after a crash, so make its side effects safe to repeat or limit it with `Cmd::max_attempts(1)`.

For a whole application, see the [sign-up example](examples/signup/README.md): three crates, with timers, retries and several workers on Postgres.

The [guide](docs/guide.md) covers the guarantees, Postgres, writing another backend, and development.
