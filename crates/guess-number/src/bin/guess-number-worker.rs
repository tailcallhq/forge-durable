//! A worker for the programs in its arguments. It does not know the game, and only it
//! uses the store. See ../../README.md.

use std::future::pending;
use std::io::stderr;
use std::time::Duration;

use axum::Router;
use durable::{Engine, ProgramId, Worker, WorkerOptions};
use durable_http::{Access, Identity, Remote, RemoteOptions, events, events_path};
use durable_json::JsonFile;
use guess_number::{Error, FILE, LOCK_RETRY, OPTIONS};
use reqwest::Url;
use tokio::net::TcpListener;

const USAGE: &str =
    "guess-number-worker <address to listen on> <program>=<URL of its callbacks>...";

const WORKER: WorkerOptions = WorkerOptions {
    // How soon it notices that a service is back.
    refused_delay: Duration::from_secs(1),
    ..OPTIONS
};

const REMOTE: RemoteOptions = RemoteOptions {
    connect_timeout: Duration::from_secs(1),
    update_timeout: Duration::from_secs(5),
    // The player can take this long to answer. Then the game asks again.
    run_timeout: Duration::from_secs(3600),
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::fmt().with_writer(stderr).init();
    let mut args = std::env::args().skip(1);
    let address = args.next().ok_or(Error::Usage(USAGE))?;

    let store = JsonFile::new(FILE, LOCK_RETRY);
    let mut app = Router::new();
    for program in args {
        let (id, url) = parse(&program).ok_or(Error::Usage(USAGE))?;
        let remote = Remote::new(id.clone(), url, Identity::Anonymous, REMOTE)?;
        let engine = Engine::new(remote.clone(), store.clone());
        let events = events(engine.clone(), Access::Anyone);
        app = app.nest(&events_path(&id), events);
        let worker = Worker::new(engine, remote, WORKER);
        tokio::spawn(async move { worker.run(pending()).await });
    }
    axum::serve(TcpListener::bind(address).await?, app).await?;
    Ok(())
}

fn parse(program: &str) -> Option<(ProgramId, Url)> {
    let (id, url) = program.split_once('=')?;
    Some((ProgramId::new(id.into())?, Url::parse(url).ok()?))
}
