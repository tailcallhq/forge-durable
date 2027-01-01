//! Runs a command that awaits often but always has work ready. It uses up Tokio's budget
//! at every poll, and must not starve the worker. Needs real time, as the work takes some.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, Memory, OrgId, Owner, Program,
    ProgramId, Task, UserId, Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use tokio::time::sleep;

struct Import;

impl Program for Import {
    type State = Vec<String>;
    type Event = String;
    type Command = ();

    fn id(&self) -> ProgramId {
        ProgramId::new("import".into()).unwrap()
    }

    fn update(&self, event: String, mut state: Vec<String>) -> (Cmd<()>, Vec<String>) {
        let cmd = if event == "start" {
            Cmd::run(())
        } else {
            Cmd::none()
        };
        state.push(event);
        (cmd, state)
    }

    fn failed(&self, _: (), failure: Failure) -> String {
        format!("{failure:?}")
    }

    fn resumed(&self) -> String {
        "resumed".into()
    }
}

/// When each attempt starts and ends.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

/// Notes the end of an attempt, also if it is dropped.
struct End(Log, u32);

impl Drop for End {
    fn drop(&mut self) {
        self.0.0.lock().unwrap().push(format!("end {}", self.1));
    }
}

impl Handler<Import> for Log {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<String>, task: Task<()>) -> Result<(), Infallible> {
        self.0
            .lock()
            .unwrap()
            .push(format!("start {}", task.attempt));
        let _end = End(self.clone(), task.attempt);
        // 5 s of work in small steps, with an `.await` after each.
        for part in ["middle", "done"] {
            let begun = Instant::now();
            while begun.elapsed() < Duration::from_millis(2500) {
                std::thread::sleep(Duration::from_micros(100));
                tokio::task::consume_budget().await;
            }
            ctx.dispatch(part.into());
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
struct Report {
    state: Vec<String>,
    /// When each attempt started and ended, in order.
    log: Vec<String>,
}

impl Report {
    fn new<const S: usize, const L: usize>(state: [&str; S], log: [&str; L]) -> Self {
        Self {
            state: state.map(str::to_owned).into(),
            log: log.map(str::to_owned).into(),
        }
    }
}

/// A worker with one busy command.
struct Setup {
    lease: Duration,
    stop: bool,
}

impl Setup {
    fn new() -> Self {
        let lease = seconds(30);
        Self { lease, stop: false }
    }

    fn lease(self, lease: Duration) -> Self {
        Self { lease, ..self }
    }

    fn stop_after_a_second(self) -> Self {
        Self { stop: true, ..self }
    }

    /// Lets the worker run for this long.
    async fn execute(&self, duration: Duration) -> Report {
        let (engine, instance) = (Engine::new(Import, Memory::default()), instance());
        engine.send(&instance, "start".into()).await.unwrap();
        let options = WorkerOptions::builder().lease(self.lease).build();
        let log = Log::default();
        let worker = Worker::new(engine.clone(), log.clone(), options);
        let begun = Instant::now();
        tokio::spawn(async move { worker.run(std::future::pending()).await });
        sleep(seconds(1)).await;
        if self.stop {
            engine.stop(&instance).await.unwrap();
        }
        sleep(duration.saturating_sub(begun.elapsed())).await;
        let log = log.0.lock().unwrap().clone();
        Report {
            state: engine.state(&instance).await.unwrap().unwrap(),
            log,
        }
    }
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("1".into()).unwrap(),
    }
}

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_busy_command_keeps_its_lease() {
    let setup = Setup::new().lease(seconds(2));

    let actual = setup.execute(seconds(8)).await;

    let expected = Report::new(["start", "middle", "done"], ["start 1", "end 1"]);
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_busy_command_is_dropped_by_a_stop() {
    let setup = Setup::new().stop_after_a_second();

    let actual = setup.execute(seconds(3)).await;

    let expected = Report::new(["start"], ["start 1", "end 1"]);
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn events_of_a_busy_command_arrive_while_it_runs() {
    let setup = Setup::new();

    let actual = setup.execute(seconds(4)).await;

    let expected = Report::new(["start", "middle"], ["start 1"]);
    assert_eq!(actual, expected);
}
