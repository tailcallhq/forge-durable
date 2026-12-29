//! John De Goes's number guessing game as a durable program. See ../README.md.

mod handler;
mod program;

use std::future::pending;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use durable::{Engine, Worker, WorkerOptions};
use durable_json::JsonFile;

use crate::handler::GameHandler;
use crate::program::GuessNumber;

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
async fn main() {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let engine = Engine::new(GuessNumber, JsonFile::new("guess-number.json"));
    let worker = Worker::new(engine, GameHandler::new(), OPTIONS);
    // Ends by itself when the game is over.
    worker.run(pending()).await;
}
