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

/// A file of its own, with an instance that does nothing.
struct Setup {
    engine: Engine<Log, JsonFile>,
    idle: Instance,
    _dir: tempfile::TempDir,
}

impl Setup {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = JsonFile::new(dir.path().join("store.json"), Duration::from_millis(2));
        let (engine, idle) = (Engine::new(Log, file), instance("idle"));
        engine.send(&idle, "idle".into()).await.unwrap();
        Self {
            engine,
            idle,
            _dir: dir,
        }
    }

    async fn wait_for_events(&self, instance: &Instance, count: usize) -> Vec<String> {
        loop {
            let events = self.engine.state(instance).await.unwrap().unwrap();
            if events.len() >= count {
                return events;
            }
            sleep(Duration::from_millis(5)).await;
        }
    }

    /// Sends the event, and lets a worker renew its leases while the command runs. Returns
    /// the events once the command is done.
    async fn execute(&self, event: &str) -> Vec<String> {
        let ours = instance("ours");
        self.engine.send(&ours, event.into()).await.unwrap();
        let finished = async {
            self.wait_for_events(&ours, 2).await;
            // Any stop makes the worker renew all its leases at once.
            self.engine.stop(&self.idle).await.unwrap();
            self.wait_for_events(&ours, 3).await;
        };
        let worker = Worker::new(self.engine.clone(), Slow, OPTIONS);
        timeout(Duration::from_secs(20), worker.run(finished))
            .await
            .expect("the command did not finish");
        self.wait_for_events(&ours, 3).await
    }
}

#[tokio::test]
async fn claims_and_renews_the_longest_lease() {
    let setup = Setup::new().await;

    let actual = setup.execute("start").await;

    let expected = ["start", "running", "done"];
    assert_eq!(actual, expected);
}
