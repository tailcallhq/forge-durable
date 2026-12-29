//! John De Goes's number guessing game as a durable program. See ../README.md.

mod console;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use durable::{Engine, Error, Instance, InstanceId, OrgId, Owner, UserId, Worker, WorkerOptions};
use durable_json::JsonFile;
use tokio::time::sleep;

use crate::console::Console;
use crate::program::{Event, Game, GuessNumber};

const OPTIONS: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::MIN,
    // How long it takes to go on after a crash.
    lease: Duration::from_secs(1),
    poll_interval: Duration::from_millis(100),
    // You can leave the game and come back as often as you like.
    max_attempts: NonZeroU32::MAX,
    min_backoff: Duration::from_secs(1),
    max_backoff: Duration::from_secs(10),
};

#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let engine = Engine::new(GuessNumber, JsonFile::new("guess-number.json"));
    let game = game();
    engine.send(&game, Event::Started).await?;

    let worker = Worker::new(engine.clone(), Console::new(), OPTIONS);
    let mut result = Ok(());
    worker
        .run(async { result = over(&engine, &game).await })
        .await;
    result
}

async fn over(
    engine: &Engine<GuessNumber, JsonFile>,
    game: &Instance,
) -> Result<(), Error<durable_json::Error>> {
    while engine.state(game).await? != Some(Game::Over) {
        sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// There is only one game. A service would have one for each player.
fn game() -> Instance {
    let owner = Owner {
        org_id: OrgId::new("example".into()).expect("a valid id"),
        user_id: UserId::new("player".into()).expect("a valid id"),
    };
    let id = InstanceId::new("game".into()).expect("a valid id");
    Instance { owner, id }
}
