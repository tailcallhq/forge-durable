//! The game and its worker in one process. See ../README.md.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use durable::{Engine, Error, Runner, Worker, WorkerOptions};
use durable_json::JsonFile;
use guess_number::{Event, FILE, GameHandler, GuessNumber, LOCK_RETRY, RUNNER, game};
use tokio::sync::Notify;

const WORKER: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::MIN,
    lease: Duration::from_secs(1),
    poll_interval: Duration::from_millis(100),
    // Only one command runs at once, so there is nothing to spread out.
    takeover_interval: Duration::ZERO,
    takeover_jitter: Duration::ZERO,
    refused_delay: Duration::from_secs(1),
};

#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let store = JsonFile::new(FILE, LOCK_RETRY);
    let engine = Engine::new(GuessNumber, store.clone());
    engine.send(&game(), Event::Started).await?;

    let exit = Arc::new(Notify::new());
    let runner = Runner::new(engine, GameHandler::new(exit.clone()), RUNNER);
    let worker = Worker::new(store, runner, WORKER);
    worker.run(exit.notified()).await;
    Ok(())
}
