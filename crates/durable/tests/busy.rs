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

/// The state and the log after this many seconds, with a stop after 1 s if asked for.
async fn run(lease: u64, seconds: u64, stop: bool) -> (Vec<String>, Vec<String>) {
    let engine = Engine::new(Import, Memory::default());
    let owner = Owner {
        org_id: OrgId::new("org".into()).unwrap(),
        user_id: UserId::new("user".into()).unwrap(),
    };
    let instance = Instance {
        owner,
        id: InstanceId::new("1".into()).unwrap(),
    };
    engine.send(&instance, "start".into()).await.unwrap();
    let options = WorkerOptions::builder()
        .lease(Duration::from_secs(lease))
        .build();
    let log = Log::default();
    let worker = Worker::new(engine.clone(), log.clone(), options);
    let begun = Instant::now();
    tokio::spawn(async move { worker.run(std::future::pending()).await });
    sleep(Duration::from_secs(1)).await;
    if stop {
        engine.stop(&instance).await.unwrap();
    }
    sleep(Duration::from_secs(seconds).saturating_sub(begun.elapsed())).await;
    let log = log.0.lock().unwrap().clone();
    (engine.state(&instance).await.unwrap().unwrap(), log)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_busy_command_keeps_its_lease() {
    let (state, log) = run(2, 8, false).await;
    assert_eq!(state, ["start", "middle", "done"], "{log:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_busy_command_is_dropped_by_a_stop() {
    let (_, log) = run(30, 3, true).await;
    assert_eq!(log, ["start 1", "end 1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn events_of_a_busy_command_arrive_while_it_runs() {
    let (state, _) = run(30, 4, false).await;
    assert_eq!(state, ["start", "middle"]);
}
