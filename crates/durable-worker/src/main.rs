//! Runs the programs in its config, which live in other services. See ../README.md.

mod config;
mod error;

use std::net::Ipv4Addr;

use axum::Router;
use durable::{Engine, Worker};
use durable_http::{
    Access, GoogleAccess, GoogleAccessOptions, GoogleIdentity, Identity, Remote, events,
    events_path,
};
use durable_postgres::Postgres;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::config::{Config, IdentityKind, Program, millis};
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
    let mut workers = Vec::new();
    let mut app = Router::new();
    for program in config.programs.iter() {
        let (id, url) = (program.id.clone(), program.url.clone());
        let remote = Remote::new(id, url, identity.clone(), config.remote())?;
        let engine = Engine::new(remote.clone(), postgres.clone());
        let events = events(engine.clone(), access(&config, program)?);
        app = app.nest(&events_path(&program.id), events);
        workers.push(Worker::new(engine, remote, config.worker()));
    }

    // Cloud Run and Kubernetes stop a process with this signal.
    let mut terminate = signal(SignalKind::terminate()).map_err(Error::Signal)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(Error::Signal)?;
    postgres.migrate().await.map_err(Error::Migrate)?;
    let address = (Ipv4Addr::UNSPECIFIED, config.port);
    let listener = TcpListener::bind(address).await.map_err(Error::Listen)?;
    tokio::spawn(async move { axum::serve(listener, app).await });

    let (stop, stopped) = watch::channel(false);
    let mut running = JoinSet::new();
    for worker in workers {
        let mut stopped = stopped.clone();
        let shutdown = async move {
            let _ = stopped.wait_for(|stopped| *stopped).await;
        };
        running.spawn(async move { worker.run(shutdown).await });
    }
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    stop.send_replace(true);
    // Events still arrive meanwhile, as the commands that finish may send some.
    running.join_all().await;
    Ok(())
}

/// Who may send events for this program.
fn access(config: &Config, program: &Program) -> Result<Access, Error> {
    if let IdentityKind::None = config.identity {
        return Ok(Access::Anyone);
    }
    let caller = program.caller.clone();
    let caller = caller.ok_or_else(|| Error::NoCaller(program.id.as_str().into()))?;
    let google = GoogleAccess::new(GoogleAccessOptions {
        audience: config.audience()?,
        caller_email: caller,
        keys_url: config.google_keys_url.clone(),
        keys_timeout: millis(config.google_keys_timeout_ms),
        keys_max_age: millis(config.google_keys_max_age_ms),
    })?;
    Ok(Access::Google(google))
}
