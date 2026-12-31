//! A program that repeats a command every second, on every storage and in real time. The
//! one in Postgres uses `TEST_DATABASE_URL`, which the tests write to.

use std::collections::HashSet;
use std::convert::Infallible;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, Memory, OrgId, Owner, Program,
    ProgramId, Schedule, Storage, Task, UserId, Worker, WorkerOptions,
};
use durable_json::JsonFile;
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .poll_interval(Duration::from_millis(5))
    .build();

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 10,
};

/// Notes the time of every run, until there are as many as it was told.
#[derive(Clone)]
struct Clockwork {
    /// Differs between tests, which share a database.
    id: ProgramId,
}

/// Each user has a schedule of their own, which is stored with the rest of the state.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Runs {
    schedule: Option<Schedule>,
    max: usize,
    /// In milliseconds since 1970.
    at: Vec<u64>,
    resumed: usize,
}

#[derive(Clone)]
enum Event {
    Scheduled { schedule: Schedule, max: usize },
    Ran { at: u64 },
    Resumed,
}

#[derive(Serialize, Deserialize)]
struct Tick;

impl Program for Clockwork {
    type State = Runs;
    type Event = Event;
    type Command = Tick;

    fn id(&self) -> ProgramId {
        self.id.clone()
    }

    fn update(&self, event: Event, mut runs: Runs) -> (Cmd<Tick>, Runs) {
        match event {
            Event::Scheduled { schedule, max } => {
                runs.schedule = Some(schedule);
                runs.max = max;
            }
            Event::Ran { at } => runs.at.push(at),
            // The next run from before the stop is still queued.
            Event::Resumed => {
                runs.resumed += 1;
                return (Cmd::none(), runs);
            }
        }
        let cmd = match &runs.schedule {
            Some(schedule) if runs.at.len() < runs.max => Cmd::run(Tick).at_next(schedule),
            _ => Cmd::none(),
        };
        (cmd, runs)
    }

    fn failed(&self, _: Tick, failure: Failure) -> Event {
        unreachable!("no run fails: {failure:?}")
    }

    fn resumed(&self) -> Event {
        Event::Resumed
    }
}

/// Notes the time by the clock of the storage.
struct Clock<S>(S);

impl<S: Storage> Handler<Clockwork> for Clock<S> {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<Event>, _: Task<Tick>) -> Result<(), Infallible> {
        let at = milliseconds(self.0.now());
        ctx.dispatch(Event::Ran { at });
        Ok(())
    }
}

fn milliseconds(time: SystemTime) -> u64 {
    let since_1970 = time.duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(since_1970.as_millis()).unwrap()
}

fn every_second() -> Schedule {
    Schedule::cron("* * * * * *", "UTC").unwrap()
}

fn instance(user: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new(user.into()).unwrap(),
        },
        id: InstanceId::new("clock".into()).unwrap(),
    }
}

/// Lets a worker run until the user has this many runs, and then drops it.
async fn work<S: Storage>(engine: &Engine<Clockwork, S>, user: &str, runs: usize) -> Runs {
    let worker = Worker::new(engine.clone(), Clock(engine.storage().clone()), OPTIONS);
    let done = async {
        loop {
            let state = engine.state(&instance(user)).await.unwrap().unwrap();
            if state.at.len() >= runs {
                return state;
            }
            sleep(Duration::from_millis(5)).await;
        }
    };
    let state = tokio::select! {
        () = worker.run(std::future::pending()) => unreachable!("it never shuts down"),
        state = timeout(Duration::from_secs(20), done) => state,
    };
    state.expect("the runs come in time")
}

async fn schedule<S: Storage>(engine: &Engine<Clockwork, S>, user: &str, max: usize) {
    let schedule = every_second();
    let event = Event::Scheduled { schedule, max };
    engine.send(&instance(user), event).await.unwrap();
}

macro_rules! every_storage {
    ($($test:ident)*) => {
        mod memory {
            $(#[tokio::test]
            async fn $test() {
                super::$test(super::engine(super::Memory::default())).await;
            })*
        }

        mod json_file {
            $(#[tokio::test]
            async fn $test() {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("store.json");
                let lock_retry = std::time::Duration::from_millis(2);
                super::$test(super::engine(super::JsonFile::new(path, lock_retry))).await;
            })*
        }

        mod postgres {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $test() {
                let url = std::env::var("TEST_DATABASE_URL")
                    .expect("TEST_DATABASE_URL must name a Postgres database for tests");
                let postgres = super::Postgres::new(&url, super::LIMITS).unwrap();
                postgres.migrate().await.unwrap();
                super::$test(super::engine(postgres)).await;
            })*
        }
    };
}

every_storage! {
    runs_once_for_each_time_and_stops_at_its_limit
    goes_on_with_another_worker
    keeps_the_schedules_of_users_apart
    does_not_run_while_stopped
}

fn engine<S: Storage>(storage: S) -> Engine<Clockwork, S> {
    let id = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    Engine::new(Clockwork { id }, storage)
}

async fn runs_once_for_each_time_and_stops_at_its_limit<S: Storage>(engine: Engine<Clockwork, S>) {
    let started_at = milliseconds(engine.storage().now());
    schedule(&engine, "ada", 3).await;
    let runs = work(&engine, "ada", 3).await;

    let seconds: HashSet<_> = runs.at.iter().map(|at| at / 1000).collect();
    assert_eq!(seconds.len(), 3, "{runs:?}");
    // The first time is the next full second, not the current one.
    assert!(runs.at[0] / 1000 > started_at / 1000, "{runs:?}");

    let program = engine.program().id();
    sleep(Duration::from_millis(1_100)).await;
    let left = engine.storage().claim(&program, 1, 1, OPTIONS.lease);
    assert_eq!(left.await.unwrap(), []);
}

async fn goes_on_with_another_worker<S: Storage>(engine: Engine<Clockwork, S>) {
    schedule(&engine, "ada", 2).await;
    let first = work(&engine, "ada", 1).await;
    let second = work(&engine, "ada", 2).await;
    assert_eq!(second.at.len(), 2);
    assert_eq!(second.at[0], first.at[0]);
}

async fn keeps_the_schedules_of_users_apart<S: Storage>(engine: Engine<Clockwork, S>) {
    schedule(&engine, "ada", 2).await;
    schedule(&engine, "bob", 1).await;
    assert_eq!(work(&engine, "ada", 2).await.at.len(), 2);
    assert_eq!(work(&engine, "bob", 1).await.at.len(), 1);
}

async fn does_not_run_while_stopped<S: Storage>(engine: Engine<Clockwork, S>) {
    schedule(&engine, "ada", 3).await;
    work(&engine, "ada", 1).await;
    assert!(engine.stop(&instance("ada")).await.unwrap());
    let stopped = engine.state(&instance("ada")).await.unwrap();

    // Bob's schedule takes long enough for more runs of Ada's.
    schedule(&engine, "bob", 3).await;
    work(&engine, "bob", 3).await;
    assert_eq!(engine.state(&instance("ada")).await.unwrap(), stopped);

    assert!(engine.resume(&instance("ada")).await.unwrap());
    let runs = work(&engine, "ada", 3).await;
    assert_eq!((runs.at.len(), runs.resumed), (3, 1));
}
