//! A worker for every program in the file. It does not know the game: it only calls
//! the services that are registered there. See ../../README.md.

use std::future::pending;
use std::num::NonZeroUsize;
use std::time::Duration;

use durable::{Worker, WorkerOptions};
use durable_http::{Error, Http, HttpOptions, Identity};
use durable_json::JsonFile;
use guess_number::{FILE, LOCK_RETRY};

const WORKER: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(10).unwrap(),
    lease: Duration::from_secs(1),
    poll_interval: Duration::from_millis(100),
    takeover_interval: Duration::ZERO,
    takeover_jitter: Duration::ZERO,
    refused_delay: Duration::from_secs(1),
};

const HTTP: HttpOptions = HttpOptions {
    connect_timeout: Duration::from_secs(1),
    // The player can take this long to answer. After that the question stays open, but
    // the worker no longer waits for it.
    timeout: Duration::from_secs(3600),
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::fmt().init();

    let store = JsonFile::new(FILE, LOCK_RETRY);
    let services = Http::new(Identity::Anonymous, HTTP)?;
    // It needs no shutdown: a command goes on in its service without the worker.
    Worker::new(store, services, WORKER).run(pending()).await;
    Ok(())
}
