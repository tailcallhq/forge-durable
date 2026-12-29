//! John De Goes's number guessing game as a durable program. See ../README.md.

mod handler;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use durable::{Engine, Error, Instance, InstanceId, OrgId, Owner, RunOptions, UserId};
use durable_json::JsonFile;
use tokio::sync::Notify;

use crate::handler::GameHandler;
use crate::program::{Event, GuessNumber};

const OPTIONS: RunOptions = RunOptions {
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
    // The engine reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let engine = Engine::new(GuessNumber, JsonFile::new("guess-number.json"));
    engine.send(&game(), Event::Started).await?;

    let exit = Arc::new(Notify::new());
    let handler = GameHandler::new(exit.clone());
    engine.run(handler, OPTIONS, exit.notified()).await;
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
