//! Wires the program, its handler and Postgres together. See ../README.md.

mod console;
mod error;

use std::num::{NonZeroU32, NonZeroUsize};
use std::process::ExitCode;
use std::time::Duration;

use durable::{Engine, Instance, InstanceId, OrgId, Owner, UserId, Worker, WorkerOptions};
use durable_postgres::{Limits, Postgres};
use signup::{Event, Signups};
use signup_handler::SignupHandler;

use crate::console::Console;
use crate::error::Error;

const USAGE: &str =
    "usage: signup-app migrate | worker | request EMAIL | confirm EMAIL | show EMAIL";

/// Short, so that you can watch it. A real service would wait for days.
const SIGNUPS: Signups = Signups {
    remind_after: Duration::from_secs(20),
    expire_after: Duration::from_secs(60),
};

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 5,
};

const OPTIONS: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(10).unwrap(),
    lease: Duration::from_secs(10),
    poll_interval: Duration::from_secs(1),
    max_attempts: NonZeroU32::new(3).unwrap(),
    min_backoff: Duration::from_secs(1),
    max_backoff: Duration::from_secs(10),
};

#[tokio::main]
async fn main() -> Result<ExitCode, Error> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["migrate"] => {
            let applied = postgres()?.migrate().await.map_err(Error::Migration)?;
            println!("applied {} migrations", applied.len());
        }
        ["worker"] => {
            let worker = Worker::new(engine()?, SignupHandler::new(Console), OPTIONS);
            println!("working until Ctrl-C");
            worker.run(interrupted()).await;
        }
        ["request", email] => {
            let requested = Event::Requested {
                email: email.into(),
            };
            engine()?.send(&instance(email)?, requested).await?;
            show(email).await?;
        }
        ["confirm", email] => {
            engine()?.send(&instance(email)?, Event::Confirmed).await?;
            show(email).await?;
        }
        ["show", email] => show(email).await?,
        _ => {
            eprintln!("{USAGE}");
            return Ok(ExitCode::from(2));
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn show(email: &str) -> Result<(), Error> {
    match engine()?.state(&instance(email)?).await? {
        Some(signup) => println!("{signup:?}"),
        None => println!("no sign-up for {email}"),
    }
    Ok(())
}

fn postgres() -> Result<Postgres, Error> {
    let url = std::env::var("DATABASE_URL").map_err(Error::MissingDatabaseUrl)?;
    Ok(Postgres::new(&url, LIMITS)?)
}

fn engine() -> Result<Engine<Signups, Postgres>, Error> {
    Ok(Engine::new(SIGNUPS, postgres()?))
}

/// One sign-up per address. A service with several customers would use the Org and user
/// of the caller as the owner.
fn instance(email: &str) -> Result<Instance, Error> {
    let owner = Owner {
        org_id: OrgId::new("example".into()).expect("a valid id"),
        user_id: UserId::new("example".into()).expect("a valid id"),
    };
    let id = InstanceId::new(email.into()).ok_or(Error::InvalidEmail)?;
    Ok(Instance { owner, id })
}

async fn interrupted() {
    tokio::signal::ctrl_c()
        .await
        .expect("the process can listen for Ctrl-C");
}
