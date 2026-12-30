//! The game and its worker in one process. See ../README.md.

use std::sync::Arc;

use durable::{Engine, Error, Worker};
use durable_json::JsonFile;
use guess_number::{Event, FILE, GameHandler, GuessNumber, LOCK_RETRY, OPTIONS, game};
use tokio::sync::Notify;

#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let engine = Engine::new(GuessNumber, JsonFile::new(FILE, LOCK_RETRY));
    engine.send(&game(), Event::Started).await?;

    let exit = Arc::new(Notify::new());
    let worker = Worker::new(engine, GameHandler::new(exit.clone()), OPTIONS);
    worker.run(exit.notified()).await;
    Ok(())
}
