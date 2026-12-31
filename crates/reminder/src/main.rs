//! Reminds you to stretch, on a schedule that survives a restart. See ../README.md.

mod handler;
mod program;

use std::future::pending;
use std::time::Duration;

use durable::{
    Engine, Error, Instance, InstanceId, OrgId, Owner, Schedule, UserId, Worker, WorkerOptions,
};
use durable_json::JsonFile;

use crate::handler::Console;
use crate::program::{Event, Reminder};

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .lease(Duration::from_secs(1))
    // How late a reminder can be.
    .poll_interval(Duration::from_millis(100))
    .build();

const LOCK_RETRY: Duration = Duration::from_millis(2);

#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    // Every two seconds. For 9:00 on workdays it would be `0 9 * * MON-FRI`.
    let schedule = Schedule::cron("*/2 * * * * *", "UTC").expect("a valid schedule");
    let storage = JsonFile::new("reminder.json", LOCK_RETRY);
    let engine = Engine::new(Reminder { schedule }, storage);
    engine.send(&reminders(), Event::Started).await?;

    Worker::new(engine, Console, OPTIONS).run(pending()).await;
    Ok(())
}

/// There is only one user. A service would have an instance for each.
fn reminders() -> Instance {
    let owner = Owner {
        org_id: OrgId::new("example".into()).expect("a valid id"),
        user_id: UserId::new("user".into()).expect("a valid id"),
    };
    let id = InstanceId::new("stretch".into()).expect("a valid id");
    Instance { owner, id }
}
