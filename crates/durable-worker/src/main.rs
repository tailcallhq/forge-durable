//! A worker for every program in one Postgres database. See ../README.md.

mod config;
mod error;

use durable::Worker;
use durable_http::{GoogleIdentity, Http, Identity};
use durable_postgres::Postgres;
use tokio::signal::unix::{SignalKind, signal};

use crate::config::{Config, IdentityKind, millis};
use crate::error::Error;

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::fmt().init();

    let config = Config::load(std::env::vars_os())?;
    let postgres = Postgres::new(&config.database_url, config.database())?;
    let identity = match config.identity {
        IdentityKind::None => Identity::Anonymous,
        IdentityKind::Google => {
            let timeout = millis(config.metadata_timeout_ms);
            Identity::Google(GoogleIdentity::new(config.metadata_url.clone(), timeout)?)
        }
    };
    let http = Http::new(identity, config.http())?;

    // Cloud Run and Kubernetes stop a process with this signal.
    let mut terminate = signal(SignalKind::terminate()).map_err(Error::Signal)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(Error::Signal)?;
    let shutdown = async {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    };
    Worker::new(postgres, http, config.worker())
        .run(shutdown)
        .await;
    Ok(())
}
