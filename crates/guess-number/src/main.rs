//! John De Goes's number guessing game as a durable program. See ../README.md.

mod handler;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use durable::{Engine, Error, Instance, InstanceId, OrgId, Owner, UserId, Worker, WorkerOptions};
use durable_json::JsonFile;
use tokio::sync::Notify;

use crate::handler::GameHandler;
use crate::program::{Event, GuessNumber};

const OPTIONS: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::MIN,
    // How long it takes to go on after a crash.
    lease: Duration::from_secs(1),
    poll_interval: Duration::from_millis(100),
    // Only one command runs at once, so there is nothing to spread out.
    takeover_interval: Duration::ZERO,
    takeover_jitter: Duration::ZERO,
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
    engine.send(&game(), Event::Started).await?;

    let exit = Arc::new(Notify::new());
    let worker = Worker::new(engine, GameHandler::new(exit.clone()), OPTIONS);
    worker.run(exit.notified()).await;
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
