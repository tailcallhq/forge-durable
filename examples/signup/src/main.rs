//! Asks new users to confirm their email address. See ../README.md.

mod error;
mod handler;
mod mailer;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::process::ExitCode;
use std::time::Duration;

use durable::{Engine, Instance, InstanceId, OrgId, Owner, UserId, Worker, WorkerOptions};
use durable_json::JsonFile;

use crate::error::Error;
use crate::handler::SignupHandler;
use crate::mailer::Console;
use crate::program::{Event, Signups};

const USAGE: &str = "usage: signup worker | request EMAIL | confirm EMAIL | show EMAIL";

/// In the current directory.
const FILE: &str = "signups.json";

/// Short, so that you can watch it. A real service would wait for days.
const SIGNUPS: Signups = Signups {
    remind_after: Duration::from_secs(20),
    expire_after: Duration::from_secs(60),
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

    let engine = Engine::new(SIGNUPS, JsonFile::new(FILE));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let email = match args[..] {
        ["worker"] => {
            work(engine).await;
            return Ok(ExitCode::SUCCESS);
        }
        ["request", email] => {
            let requested = Event::Requested {
                email: email.into(),
            };
            engine.send(&instance(email)?, requested).await?;
            email
        }
        ["confirm", email] => {
            engine.send(&instance(email)?, Event::Confirmed).await?;
            email
        }
        ["show", email] => email,
        _ => {
            eprintln!("{USAGE}");
            return Ok(ExitCode::from(2));
        }
    };
    match engine.state(&instance(email)?).await? {
        Some(signup) => println!("{signup:?}"),
        None => println!("no sign-up for {email}"),
    }
    Ok(ExitCode::SUCCESS)
}

async fn work(engine: Engine<Signups, JsonFile>) {
    let worker = Worker::new(engine, SignupHandler::new(Console), OPTIONS);
    println!("working until Ctrl-C");
    worker.run(interrupted()).await;
}

async fn interrupted() {
    tokio::signal::ctrl_c()
        .await
        .expect("the process can listen for Ctrl-C");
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
