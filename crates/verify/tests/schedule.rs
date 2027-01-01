//! A program that repeats a command every second, on every storage. In real time, except
//! for `Memory`. The one in Postgres uses `TEST_DATABASE_URL`, which the tests write to.

use std::convert::Infallible;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use durable::{
    ClaimedTask, Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, Memory, OrgId,
    Owner, Program, ProgramId, Schedule, Storage, Task, UserId, Worker, WorkerOptions,
};
use durable_json::JsonFile;
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    // Short, as a dropped worker can leave the command of another user behind.
    .lease(Duration::from_secs(2))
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

#[derive(Clone, Copy)]
enum Step {
    Schedule(&'static str, usize),
    Work(&'static str, usize),
    Stop(&'static str),
    Resume(&'static str),
}

/// What happens to the schedules of some users, in order.
struct Setup<S> {
    engine: Engine<Clockwork, S>,
    steps: Vec<Step>,
}

impl<S: Storage> Setup<S> {
    fn new(storage: S) -> Self {
        let id = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
        Self {
            engine: Engine::new(Clockwork { id }, storage),
            steps: Vec::new(),
        }
    }

    fn step(mut self, step: Step) -> Self {
        self.steps.push(step);
        self
    }

    /// Runs the command of the user every second, this many times.
    fn schedule(self, user: &'static str, max: usize) -> Self {
        self.step(Step::Schedule(user, max))
    }

    /// Lets a worker run until the user has this many runs, and then drops it.
    fn work_until(self, user: &'static str, runs: usize) -> Self {
        self.step(Step::Work(user, runs))
    }

    fn stop(self, user: &'static str) -> Self {
        self.step(Step::Stop(user))
    }

    fn resume(self, user: &'static str) -> Self {
        self.step(Step::Resume(user))
    }

    /// Plays all steps, and returns the state of this user after each of them.
    async fn execute(&self, user: &str) -> Vec<Runs> {
        let mut states = Vec::new();
        for &step in &self.steps {
            self.play(step).await;
            let state = self.engine.state(&instance(user)).await.unwrap();
            states.push(state.unwrap_or_default());
        }
        states
    }

    async fn play(&self, step: Step) {
        let engine = &self.engine;
        match step {
            Step::Schedule(user, max) => {
                let schedule = every_second();
                let event = Event::Scheduled { schedule, max };
                engine.send(&instance(user), event).await.unwrap();
            }
            Step::Work(user, runs) => self.work(&instance(user), runs).await,
            Step::Stop(user) => assert!(engine.stop(&instance(user)).await.unwrap()),
            Step::Resume(user) => assert!(engine.resume(&instance(user)).await.unwrap()),
        }
    }

    async fn work(&self, instance: &Instance, runs: usize) {
        let clock = Clock(self.engine.storage().clone());
        let worker = Worker::new(self.engine.clone(), clock, OPTIONS);
        let done = async {
            loop {
                let state = self.engine.state(instance).await.unwrap().unwrap();
                if state.at.len() >= runs {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        let done = tokio::select! {
            () = worker.run(std::future::pending()) => unreachable!("it never shuts down"),
            done = timeout(Duration::from_secs(20), done) => done,
        };
        done.expect("the runs come in time");
    }

    /// The tasks that are due a little more than a second after all steps.
    async fn left_over(&self) -> Vec<ClaimedTask> {
        for &step in &self.steps {
            self.play(step).await;
        }
        sleep(Duration::from_millis(1_100)).await;
        let program = self.engine.program().id();
        let left = self.engine.storage().claim(&program, 10, 10, OPTIONS.lease);
        left.await.unwrap()
    }
}

macro_rules! every_storage {
    ($($test:ident)*) => {
        mod memory {
            $(#[tokio::test(start_paused = true)]
            async fn $test() {
                super::$test(super::Setup::new(super::Memory::default())).await;
            })*
        }

        mod json_file {
            $(#[tokio::test]
            async fn $test() {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("store.json");
                let lock_retry = std::time::Duration::from_millis(2);
                let storage = super::JsonFile::new(path, lock_retry);
                super::$test(super::Setup::new(storage)).await;
            })*
        }

        mod postgres {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $test() {
                let url = std::env::var("TEST_DATABASE_URL")
                    .expect("TEST_DATABASE_URL must name a Postgres database for tests");
                let postgres = super::Postgres::new(&url, super::LIMITS).unwrap();
                postgres.migrate().await.unwrap();
                super::$test(super::Setup::new(postgres)).await;
            })*
        }
    };
}

every_storage! {
    runs_once_for_each_time
    stops_at_its_limit
    goes_on_with_another_worker
    keeps_the_schedules_of_users_apart
    does_not_run_while_stopped
    goes_on_after_a_resume
}

/// Each run is in a second of its own, and none is in the current one.
async fn runs_once_for_each_time(setup: Setup<impl Storage>) {
    let started_at = milliseconds(setup.engine.storage().now());
    let setup = setup.schedule("ada", 3).work_until("ada", 3);

    let runs = setup.execute("ada").await.pop().unwrap();
    let times = [started_at].into_iter().chain(runs.at);
    let actual: Vec<_> = times.map(|time| time / 1_000).collect();

    assert!(actual.is_sorted_by(|a, b| a < b), "{actual:?}");
}

async fn stops_at_its_limit(setup: Setup<impl Storage>) {
    let setup = setup.schedule("ada", 1).work_until("ada", 1);

    let actual = setup.left_over().await;

    let expected = [];
    assert_eq!(actual, expected);
}

async fn goes_on_with_another_worker(setup: Setup<impl Storage>) {
    let setup = setup
        .schedule("ada", 2)
        .work_until("ada", 1)
        .work_until("ada", 2);

    let states = setup.execute("ada").await;
    let (first, runs) = (&states[1], &states[2]);
    let actual = (runs.at.len(), runs.at[0]);

    let expected = (2, first.at[0]);
    assert_eq!(actual, expected);
}

async fn keeps_the_schedules_of_users_apart(setup: Setup<impl Storage>) {
    let setup = setup
        .schedule("ada", 2)
        .schedule("bob", 1)
        .work_until("ada", 2)
        .work_until("bob", 1);

    let runs = setup.execute("bob").await.pop().unwrap();
    let actual = (runs.max, runs.at.len());

    let expected = (1, 1);
    assert_eq!(actual, expected);
}

/// The schedule of Bob takes long enough for more runs of Ada's.
async fn does_not_run_while_stopped(setup: Setup<impl Storage>) {
    let setup = setup
        .schedule("ada", 3)
        .work_until("ada", 1)
        .stop("ada")
        .schedule("bob", 3)
        .work_until("bob", 3);

    let states = setup.execute("ada").await;
    let actual = states.last();

    let expected = states.get(2);
    assert_eq!(actual, expected);
}

async fn goes_on_after_a_resume(setup: Setup<impl Storage>) {
    let setup = setup
        .schedule("ada", 3)
        .work_until("ada", 1)
        .stop("ada")
        .resume("ada")
        .work_until("ada", 3);

    let runs = setup.execute("ada").await.pop().unwrap();
    let actual = (runs.at.len(), runs.resumed);

    let expected = (3, 1);
    assert_eq!(actual, expected);
}
