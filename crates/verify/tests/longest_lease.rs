//! A worker whose leases never end. On a file, as that takes a lease of any length.

use std::convert::Infallible;
use std::time::Duration;

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Task, UserId, Worker, WorkerOptions,
};
use durable_json::JsonFile;
use pretty_assertions::assert_eq;
use tokio::time::{sleep, timeout};

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .lease(Duration::MAX)
    .poll_interval(Duration::from_millis(5))
    .build();

/// Its state is the events so far. The first one starts a command.
struct Log;

impl Program for Log {
    type State = Vec<String>;
    type Event = String;
    type Command = ();

    fn id(&self) -> ProgramId {
        ProgramId::new("log".into()).unwrap()
    }

    fn update(&self, event: String, mut log: Vec<String>) -> (Cmd<()>, Vec<String>) {
        let cmd = match event.as_str() {
            "start" => Cmd::run(()),
            _ => Cmd::none(),
        };
        log.push(event);
        (cmd, log)
    }

    fn failed(&self, (): (), failure: Failure) -> String {
        format!("{failure:?}")
    }

    fn resumed(&self) -> String {
        "resumed".into()
    }
}

/// Runs for long enough that its lease is renewed after a stop.
struct Slow;

impl Handler<Log> for Slow {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<String>, _: Task<()>) -> Result<(), Infallible> {
        ctx.dispatch("running".into());
        sleep(Duration::from_millis(500)).await;
        ctx.dispatch("done".into());
        Ok(())
    }
}

fn instance(id: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new(id.into()).unwrap(),
    }
}

#[tokio::test]
async fn claims_and_renews_the_longest_lease() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.json");
    let engine = Engine::new(Log, JsonFile::new(path, Duration::from_millis(2)));
    let (ours, other) = (instance("ours"), instance("other"));
    engine.send(&other, "idle".into()).await.unwrap();
    engine.send(&ours, "start".into()).await.unwrap();

    let has_events = async |count| {
        while engine.state(&ours).await.unwrap().unwrap().len() < count {
            sleep(Duration::from_millis(5)).await;
        }
    };
    let finished = async {
        has_events(2).await;
        // Any stop makes the worker renew all its leases at once.
        assert!(engine.stop(&other).await.unwrap());
        has_events(3).await;
    };
    let worker = Worker::new(engine.clone(), Slow, OPTIONS);
    timeout(Duration::from_secs(20), worker.run(finished))
        .await
        .expect("the command did not finish");

    let state = engine.state(&ours).await.unwrap().unwrap();
    assert_eq!(state, ["start", "running", "done"]);
}
