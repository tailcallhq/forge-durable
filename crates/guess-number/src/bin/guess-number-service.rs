//! The game as a service, which needs a worker in another process. See ../../README.md.

use std::sync::Arc;

use axum::Router;
use durable::{Engine, Runner};
use durable_http::Access;
use durable_json::JsonFile;
use guess_number::{Error, Event, FILE, GameHandler, GuessNumber, LOCK_RETRY, RUNNER, game};
use tokio::net::TcpListener;
use tokio::sync::Notify;

const PATH: &str = "/durable/guess-number";

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::fmt().init();

    let engine = Engine::new(GuessNumber, JsonFile::new(FILE, LOCK_RETRY));
    let exit = Arc::new(Notify::new());
    let runner = Runner::new(engine.clone(), GameHandler::new(exit.clone()), RUNNER);
    // Only this machine can reach it. A real service has to use `Access::Google`.
    let app = Router::new().nest(PATH, durable_http::service(runner, Access::Anyone));

    // Any free port will do, as the worker reads the address from the store.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}{PATH}", listener.local_addr()?);
    engine.register(&address).await?;
    engine.send(&game(), Event::Started).await?;

    // It still answers the worker about the command that notifies `exit`.
    axum::serve(listener, app)
        .with_graceful_shutdown(async move { exit.notified().await })
        .await?;
    Ok(())
}
