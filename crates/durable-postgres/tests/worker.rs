//! A whole program on Postgres, in several workers that share only the database.

use std::convert::Infallible;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Mutex;
use std::time::Duration;

use durable::{
    Cmd, Engine, Execution, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, Seed,
    Task, UserId, Worker, WorkerOptions,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 10,
};

const OPTIONS: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(4).unwrap(),
    lease: Duration::from_millis(500),
    poll_interval: Duration::from_millis(20),
    max_attempts: NonZeroU32::new(3).unwrap(),
    min_backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(50),
};

/// Adds up the squares of numbers, each in a command of its own.
struct Squares {
    /// Differs between tests, which share a database.
    name: String,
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

    fn name(&self) -> &str {
        &self.name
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

/// Reads the requests that are left, and squares numbers.
struct Multiply {
    requests: Mutex<Vec<Seed<Event>>>,
}

impl Handler<Squares> for Multiply {
    type Error = Infallible;

    async fn seed(&self) -> Result<Option<Seed<Event>>, Infallible> {
        Ok(self.requests.lock().unwrap().pop())
    }

    async fn handle(&self, task: Task<Square>) -> Result<Option<Event>, Infallible> {
        let Square(n) = task.command;
        // The first attempt at every fifth one is never heard of again.
        if n % 5 == 0 && task.attempt == 1 {
            panic!("simulated crash");
        }
        Ok(Some(Event::Squared(n * n)))
    }
}

async fn engine(name: &str) -> Engine<Squares, Postgres> {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let postgres = Postgres::new(&url, LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    let name = name.to_owned();
    Engine::new(Squares { name }, postgres)
}

#[tokio::test(flavor = "multi_thread")]
async fn several_workers_apply_every_event_once() {
    let name = format!("test-{}", Uuid::new_v4());
    let instance = Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("squares".into()).unwrap(),
    };
    // Every worker reads the same two requests.
    let requests = [Execution::Parallel, Execution::Sequence].map(|execution| Seed {
        execution,
        ..Seed::parallel(instance.clone(), Event::Requested(30))
    });
    let mut workers = JoinSet::new();
    for _ in 0..3 {
        let requests = Mutex::new(requests.to_vec());
        let worker = Worker::new(engine(&name).await, Multiply { requests }, OPTIONS);
        workers.spawn(async move { worker.run(std::future::pending()).await });
    }
    tokio::time::timeout(Duration::from_secs(20), workers.join_all())
        .await
        .expect("the workers did not finish");

    let total = 2 * (1..=30).map(|n| n * n).sum::<u64>();
    let sum = engine(&name).await.state(&instance).await.unwrap();
    assert_eq!(sum, Some(Sum { pending: 0, total }));
}
