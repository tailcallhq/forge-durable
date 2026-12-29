//! Four agents that run at the same time, as a durable program. See ../README.md.

mod handler;
mod model;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

use durable::{
    Driver, Engine, Error, Instance, InstanceId, OrgId, Owner, UserId, Worker, WorkerOptions,
};
use durable_json::JsonFile;
use tokio::time::sleep;

use crate::handler::AgentHandler;
use crate::model::MockModel;
use crate::program::{Agent, Message, is_finished};

/// One agent for each.
const TOPICS: [&str; 4] = ["rust", "tea", "chess", "whales"];

const OPTIONS: WorkerOptions = WorkerOptions {
    // An agent does one thing at a time, so this lets all of them run at once.
    concurrency: NonZeroUsize::new(TOPICS.len()).unwrap(),
    // How long it takes to go on after a crash.
    lease: Duration::from_secs(1),
    poll_interval: Duration::from_millis(100),
    max_attempts: NonZeroU32::new(5).unwrap(),
    min_backoff: Duration::from_secs(1),
    max_backoff: Duration::from_secs(10),
};

#[tokio::main]
async fn main() -> Result<(), Error<durable_json::Error>> {
    // The worker reports problems through `tracing`.
    tracing_subscriber::fmt().init();

    let engine = Engine::new(Agent, JsonFile::new("agent-loop.json"));
    run_agents(engine, "agent-loop-files".into()).await
}

async fn run_agents<D: Driver>(
    engine: Engine<Agent, D>,
    files: PathBuf,
) -> Result<(), Error<D::Error>> {
    for topic in TOPICS {
        let prompt = Message::User(format!("Write a file about {topic}"));
        engine.send(&agent(topic), prompt).await?;
    }
    let model = MockModel;
    let worker = Worker::new(engine.clone(), AgentHandler { model, files }, OPTIONS);
    worker.run(all_finished(&engine)).await;
    Ok(())
}

async fn all_finished<D: Driver>(engine: &Engine<Agent, D>) {
    for topic in TOPICS {
        let agent = agent(topic);
        while !matches!(engine.state(&agent).await, Ok(Some(chat)) if is_finished(&chat)) {
            sleep(OPTIONS.poll_interval).await;
        }
    }
}

fn agent(topic: &str) -> Instance {
    let owner = Owner {
        org_id: OrgId::new("example".into()).expect("a valid id"),
        user_id: UserId::new("user".into()).expect("a valid id"),
    };
    let id = InstanceId::new(topic.into()).expect("a valid id");
    Instance { owner, id }
}

#[cfg(test)]
mod tests {
    use durable::Memory;
    use tokio::time::Instant;

    use super::*;

    /// Time is paused, so only the waiting counts.
    #[tokio::test(start_paused = true)]
    async fn the_agents_run_at_the_same_time() {
        let dir = tempfile::tempdir().unwrap();
        let start = Instant::now();
        let engine = Engine::new(Agent, Memory::default());
        run_agents(engine, dir.path().into()).await.unwrap();

        // Each agent calls the model three times. One by one would take 12 calls.
        let elapsed = start.elapsed();
        assert!(elapsed >= MockModel::LATENCY * 3, "{elapsed:?}");
        assert!(elapsed < MockModel::LATENCY * 6, "{elapsed:?}");
    }
}
