//! John De Goes's number guessing game as a durable program. See ../README.md.

mod handler;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use durable::{
    Engine, Error, Instance, InstanceId, OrgId, Owner, Runner, RunnerOptions, UserId, Worker,
    WorkerOptions,
};
use durable_json::JsonFile;
use tokio::sync::Notify;

use crate::handler::GameHandler;
use crate::program::{Event, GuessNumber};

const WORKER: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::MIN,
    lease: Duration::from_secs(1),
    poll_interval: Duration::from_millis(100),
    // Only one command runs at once, so there is nothing to spread out.
    takeover_interval: Duration::ZERO,
    takeover_jitter: Duration::ZERO,
    refused_delay: Duration::from_secs(1),
};

const RUNNER: RunnerOptions = RunnerOptions {
    // How long it takes to go on after a crash.
    lease: Duration::from_secs(1),
    lease_renewals: NonZeroU32::new(2).unwrap(),
    // You can leave the game and come back as often as you like.
    max_attempts: NonZeroU32::MAX,
    min_backoff: Duration::from_secs(1),
    backoff_factor: NonZeroU32::new(2).unwrap(),
    max_backoff: Duration::from_secs(10),
    unreadable_delay: Duration::from_secs(10),
    max_event_batch: NonZeroUsize::new(100).unwrap(),
    store_timeout: Duration::from_secs(1),
    store_retry_interval: Duration::from_millis(100),
};

const LOCK_RETRY: Duration = Duration::from_millis(2);

#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let store = JsonFile::new("guess-number.json", LOCK_RETRY);
    let engine = Engine::new(GuessNumber, store.clone());
    engine.send(&game(), Event::Started).await?;

    let exit = Arc::new(Notify::new());
    let runner = Runner::new(engine, GameHandler::new(exit.clone()), RUNNER);
    let worker = Worker::new(store, runner, WORKER);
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
