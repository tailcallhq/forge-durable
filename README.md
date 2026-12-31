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

John De Goes's number guessing game, as a durable program. The complete code is the crate [`example-guess-number`](crates/example-guess-number/README.md):

```bash
cargo run -p example-guess-number
```

Kill it at any question and run it again: it asks the same question, and it still knows your name and the number.

The rules are pure. They decide what happens next:

```rust
impl Program for GuessNumber {
    type State = Game;
    type Event = Event;
    type Command = Command;

    fn id(&self) -> ProgramId {
        ProgramId::new("guess-number".into()).expect("the id is valid")
    }

    fn update(&self, event: Event, game: Game) -> (Cmd<Command>, Game) {
        match (event, game) {
            (Event::Started, Game::New | Game::Over) => (ask("What is your name?"), Game::Naming),
            (Event::Answered(name), Game::Naming) => {
                (Cmd::run(Command::PickNumber), Game::Picking { name })
            }
            (Event::Picked(number), Game::Picking { name }) => (
                ask(format!("Dear {name}, please guess a number from 1 to 5:")),
                Game::Guessing { name, number },
            ),
            (Event::Answered(guess), Game::Guessing { name, number }) => {
                let result = match guess.parse::<u32>() {
                    Ok(guess) if number == guess => format!("You guessed right, {name}!"),
                    Ok(_) => format!("You guessed wrong, {name}! The number was: {number}"),
                    Err(_) => {
                        let again = ask("That is not a number. Please guess again:");
                        return (again, Game::Guessing { name, number });
                    }
                };
                (Cmd::run(Command::Say(result)), Game::Telling { name })
            }
            (Event::Said, Game::Telling { name }) => (
                ask(format!("Do you want to continue, {name}? (y/n)")),
                Game::Deciding { name },
            ),
            (Event::Answered(answer), Game::Deciding { name }) => match answer.as_str() {
                "y" => (Cmd::run(Command::PickNumber), Game::Picking { name }),
                "n" => (Cmd::run(Command::Exit), Game::Leaving),
                _ => (ask("Please answer y or n:"), Game::Deciding { name }),
            },
            (Event::Left, _) => (Cmd::run(Command::Exit), Game::Leaving),
            (Event::Exited, Game::Leaving) => (Cmd::none(), Game::Over),
            // Such as a start while a game is running: it goes on where it was.
            (_, game) => (Cmd::none(), game),
        }
    }

    fn failed(&self, _: Command, _: Failure) -> Event {
        Event::Left
    }

    fn resumed(&self) -> Event {
        Event::Resumed
    }
}
```

A handler does the I/O. It performs one command and dispatches any number of events, which the program gets while the handler still runs:

```rust
impl Handler<GuessNumber> for GameHandler {
    type Error = io::Error;

    async fn handle(&self, ctx: &Context<Event>, task: Task<Command>) -> io::Result<()> {
        let event = match task.command {
            Command::Say(message) => {
                println!("{message}");
                Event::Said
            }
            Command::Ask(question) => {
                println!("{question}");
                match self.input.lock().await.next_line().await? {
                    Some(answer) => Event::Answered(answer.trim().into()),
                    None => Event::Left,
                }
            }
            Command::PickNumber => Event::Picked(rand::random_range(1..=5)),
            Command::Exit => {
                self.exit.notify_one();
                Event::Exited
            }
        };
        ctx.dispatch(event);
        Ok(())
    }
}
```

The engine stores the game, here in a JSON file, and the worker runs the commands until the player wants to exit:

```rust
#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let engine = Engine::new(GuessNumber, JsonFile::new("guess-number.json", LOCK_RETRY));
    engine.send(&game(), Event::Started).await?;

    let exit = Arc::new(Notify::new());
    let worker = Worker::new(engine, GameHandler::new(exit.clone()), OPTIONS);
    worker.run(exit.notified()).await;
    Ok(())
}
```

A command can run more than once, for example after a crash, so make its side effects safe to repeat or limit it with `Cmd::max_attempts(1)`.

## Schedules

`Cmd::at_next` runs a command at the next time of a cron expression, in the time zone that you name. The program returns it again after each run, so it also decides when to stop. The crate [`example-reminder`](crates/example-reminder/README.md) is a complete example:

```bash
cargo run -p example-reminder
```

## Stop and resume

`engine.stop(&instance)` interrupts a running instance of any program: its commands are dropped, nothing new starts, and it refuses events. `engine.resume(&instance)` tells the program through `Program::resumed`, and lets its commands go on. The [guide](docs/guide.md#stop-and-resume) has the details.

## Stores

| Crate | Store | Use it for |
| --- | --- | --- |
| `durable-postgres` | `Postgres` | Services. |
| `durable-json` | `JsonFile` | Examples, tools and development, on one machine. |
| `durable` | `Memory` | Tests. |

The [guide](docs/guide.md) covers the guarantees, each store, writing another one, and development.
