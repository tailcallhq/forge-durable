# forge-durable

Durable programs in Rust: state machines whose state and pending work survive a crash or a deploy.

You write a pure function in the style of Elm, `(event, state) -> (command, state)`. The engine stores the state, queues the commands, and retries them until they are done. Storage is swappable: Postgres, a JSON file, or memory for tests.

## Install

```toml
[dependencies]
durable = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }

# Pick a store:
durable-json = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
durable-postgres = { git = "https://github.com/tailcallhq/forge-durable", tag = "v0.1.0" }
```

## Example

A sign-up asks for a confirmation by mail, reminds once, and expires. The complete program is the crate [`examples/signup`](examples/signup/README.md), which keeps its data in a JSON file:

```bash
cargo run -p signup -- request ada@example.com
cargo run -p signup -- worker
```

The program is pure. It decides what happens next:

```rust
impl Program for Signups {
    type State = Signup;
    type Event = Event;
    type Command = Command;

    fn name(&self) -> &str {
        "signup"
    }

    fn update(&self, event: Event, state: Signup) -> (Cmd<Command>, Signup) {
        match (event, state) {
            (Event::Requested { email }, Signup::New) => {
                let cmd = Cmd::batch([
                    send(Mail::Confirmation, &email),
                    Cmd::run(Command::Remind).after(self.remind_after),
                    Cmd::run(Command::Expire).after(self.expire_after),
                ]);
                (cmd, Signup::Waiting { email })
            }
            (Event::Confirmed, Signup::Waiting { email }) => {
                (send(Mail::Welcome, &email), Signup::Confirmed { email })
            }
            (Event::ReminderDue, Signup::Waiting { email }) => {
                (send(Mail::Reminder, &email), Signup::Waiting { email })
            }
            (Event::ExpiryDue, Signup::Waiting { .. }) => (Cmd::none(), Signup::Expired),
            (
                Event::NotSent {
                    mail: Mail::Confirmation,
                    reason,
                },
                Signup::Waiting { .. },
            ) => (Cmd::none(), Signup::Undeliverable { reason }),
            // Such as a timer that ends after the confirmation: timers cannot be
            // cancelled. A lost reminder or welcome changes nothing either.
            (_, state) => (Cmd::none(), state),
        }
    }

    fn failed(&self, command: Command, failure: Failure) -> Event {
        match command {
            Command::Send { mail, .. } => Event::NotSent {
                mail,
                reason: match failure {
                    Failure::Failed(message) => message,
                    Failure::Interrupted => "interrupted".into(),
                },
            },
            // The time has come all the same.
            Command::Remind => Event::ReminderDue,
            Command::Expire => Event::ExpiryDue,
        }
    }
}
```

A handler does the I/O. It performs one command and can return an event:

```rust
impl<M: Mailer> Handler<Signups> for SignupHandler<M> {
    type Error = M::Error;

    async fn handle(&self, task: Task<Command>) -> Result<Option<Event>, M::Error> {
        match task.command {
            Command::Send { mail, to } => {
                let message = Message {
                    idempotency_key: task.id,
                    to,
                    subject: subject(mail),
                };
                self.mailer.deliver(message).await?;
                Ok(None)
            }
            // The engine did the waiting.
            Command::Remind => Ok(Some(Event::ReminderDue)),
            Command::Expire => Ok(Some(Event::ExpiryDue)),
        }
    }
}
```

A worker runs the queued commands. Here, `engine` is `Engine::new(SIGNUPS, JsonFile::new("signups.json"))`:

```rust
async fn work(engine: Engine<Signups, JsonFile>) {
    let worker = Worker::new(engine, SignupHandler::new(Console), OPTIONS);
    println!("working until Ctrl-C");
    worker.run(interrupted()).await;
}
```

A command can run more than once, for example after a crash, so make its side effects safe to repeat or limit it with `Cmd::max_attempts(1)`.

## Stores

| Crate | Store | Use it for |
| --- | --- | --- |
| `durable-postgres` | `Postgres` | Services. |
| `durable-json` | `JsonFile` | Examples, tools and development, on one machine. |
| `durable` | `Memory` | Tests. |

The [guide](docs/guide.md) covers the guarantees, each store, writing another one, and development.
