//! A whole program on Postgres, in several workers that share only the database.

use std::convert::Infallible;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Runner, RunnerOptions, Task, UserId, Worker, WorkerOptions,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 10,
};

const WORKER: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(4).unwrap(),
    lease: Duration::from_millis(500),
    poll_interval: Duration::from_millis(20),
    takeover_interval: Duration::from_millis(20),
    takeover_jitter: Duration::from_millis(10),
    refused_delay: Duration::from_millis(50),
};

const RUNNER: RunnerOptions = RunnerOptions {
    lease: Duration::from_millis(500),
    lease_renewals: NonZeroU32::new(2).unwrap(),
    max_attempts: NonZeroU32::new(3).unwrap(),
    min_backoff: Duration::from_millis(10),
    backoff_factor: NonZeroU32::new(2).unwrap(),
    max_backoff: Duration::from_millis(50),
    unreadable_delay: Duration::from_millis(50),
    max_event_batch: NonZeroUsize::new(100).unwrap(),
    store_timeout: Duration::from_millis(500),
    store_retry_interval: Duration::from_millis(20),
};

/// Adds up the squares of numbers, each in a command of its own.
struct Squares {
    /// Differs between tests, which share a database.
    id: ProgramId,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct Sum {
    pending: u64,
    total: u64,
}

#[derive(Clone)]
enum Event {
    Requested(u64),
    Squared(u64),
}

#[derive(Serialize, Deserialize)]
struct Square(u64);

impl Program for Squares {
    type State = Sum;
    type Event = Event;
    type Command = Square;

    fn id(&self) -> ProgramId {
        self.id.clone()
    }

    fn update(&self, event: Event, state: Sum) -> (Cmd<Square>, Sum) {
        let Sum { pending, total } = state;
        match event {
            Event::Requested(count) => {
                let pending = pending + count;
                (
                    Cmd::batch((1..=count).map(|n| Cmd::run(Square(n)))),
                    Sum { pending, total },
                )
            }
            Event::Squared(square) => {
                let (pending, total) = (pending - 1, total + square);
                (Cmd::none(), Sum { pending, total })
            }
        }
    }

    fn failed(&self, Square(n): Square, failure: Failure) -> Event {
        panic!("{n}: {failure:?}")
    }
}

struct Multiply;

impl Handler<Squares> for Multiply {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<Event>, task: Task<Square>) -> Result<(), Infallible> {
        let Square(n) = task.command;
        // The first attempt at every fifth one is never heard of again.
        if n % 5 == 0 && task.attempt == 1 {
            panic!("simulated crash");
        }
        ctx.dispatch(Event::Squared(n * n));
        Ok(())
    }
}

async fn engine(id: &ProgramId) -> Engine<Squares, Postgres> {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let postgres = Postgres::new(&url, LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    let id = id.clone();
    Engine::new(Squares { id }, postgres)
}

#[tokio::test(flavor = "multi_thread")]
async fn several_workers_apply_every_result_once() {
    let id = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    for _ in 0..3 {
        let engine = engine(&id).await;
        let storage = engine.storage().clone();
        let worker = Worker::new(storage, Runner::new(engine, Multiply, RUNNER), WORKER);
        tokio::spawn(async move { worker.run(std::future::pending()).await });
    }

    let engine = engine(&id).await;
    let instance = Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("squares".into()).unwrap(),
    };
    for _ in 0..2 {
        let requested = engine.send_once(&instance, Uuid::nil(), Event::Requested(30));
        requested.await.unwrap();
    }

    let finished = async {
        loop {
            let sum = engine.state(&instance).await.unwrap().unwrap();
            if sum.pending == 0 {
                return sum;
            }
            tokio::time::sleep(WORKER.poll_interval).await;
        }
    };
    let sum = tokio::time::timeout(Duration::from_secs(20), finished)
        .await
        .expect("the workers did not finish");
    let total = (1..=30).map(|n| n * n).sum();
    assert_eq!(sum, Sum { pending: 0, total });
}
