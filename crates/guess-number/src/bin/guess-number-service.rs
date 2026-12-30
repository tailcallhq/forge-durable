//! The game as a service, which knows only the URL of its worker and no store. See
//! ../../README.md.

use std::io::stderr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use durable::Program;
use durable_http::{Access, Identity, WorkerClient, WorkerClientOptions, service};
use guess_number::{Error, Event, Game, GameHandler, GuessNumber, game};
use reqwest::Url;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::sleep;

const USAGE: &str = "guess-number-service <address to listen on> <URL of the worker>";

const WORKER: WorkerClientOptions = WorkerClientOptions {
    connect_timeout: Duration::from_secs(1),
    timeout: Duration::from_secs(10),
};

const RETRY: Duration = Duration::from_millis(100);

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::fmt().with_writer(stderr).init();
    let mut args = std::env::args().skip(1);
    let (Some(address), Some(worker)) = (args.next(), args.next()) else {
        return Err(Error::Usage(USAGE));
    };
    let worker = Url::parse(&worker).map_err(|_| Error::Usage(USAGE))?;

    // What the worker calls: the rules of the game, and its commands.
    let exit = Arc::new(Notify::new());
    let handler = GameHandler::new(exit.clone());
    // Only for development: a real service has to use `Access::Google`.
    let callbacks = service(GuessNumber, handler, Access::Anyone);
    let app = Router::new().nest("/callbacks", callbacks);
    let listener = TcpListener::bind(address).await?;
    tokio::spawn(async move { axum::serve(listener, app).await });

    let id = GuessNumber.id();
    let worker = WorkerClient::<GuessNumber>::new(&id, &worker, Identity::Anonymous, WORKER)?;
    // The worker may not be up yet. A repeat does nothing, as the game goes on then.
    while let Err(error) = worker.send(&game(), &Event::Started).await {
        tracing::warn!(%error, "waiting for the worker");
        sleep(RETRY).await;
    }

    exit.notified().await;
    // The worker still has to apply the last event, for which it calls this service.
    while !matches!(worker.state(&game()).await, Ok(Some(Game::Over))) {
        sleep(RETRY).await;
    }
    Ok(())
}
