//! A whole program on Postgres, in several workers that share only the database.

use std::convert::Infallible;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Task, UserId, Worker, WorkerOptions,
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

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .concurrency(NonZeroUsize::new(4).unwrap())
    // On a busy machine, timers can be late by more than a second.
    .lease(Duration::from_secs(2))
    .poll_interval(Duration::from_millis(20))
    .takeover_interval(Duration::from_millis(20))
    .takeover_jitter(Duration::from_millis(10))
    .max_attempts(NonZeroU32::new(3).unwrap())
    .min_backoff(Duration::from_millis(10))
    .max_backoff(Duration::from_millis(50))
    .unreadable_delay(Duration::from_millis(50))
    .store_timeout(Duration::from_millis(500))
    .store_retry_interval(Duration::from_millis(20))
    .build();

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

    fn resumed(&self) -> Event {
        unreachable!("nothing stops it")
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

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
}

async fn engine(id: &ProgramId) -> Engine<Squares, Postgres> {
    let postgres = Postgres::new(&url(), LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    let id = id.clone();
    Engine::new(Squares { id }, postgres)
}

#[tokio::test(flavor = "multi_thread")]
async fn several_workers_apply_every_result_once() {
    let id = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    for _ in 0..3 {
        let worker = Worker::new(engine(&id).await, Multiply, OPTIONS);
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
            tokio::time::sleep(OPTIONS.poll_interval).await;
        }
    };
    let sum = tokio::time::timeout(Duration::from_secs(20), finished)
        .await
        .expect("the workers did not finish");
    let total = (1..=30).map(|n| n * n).sum();
    assert_eq!(sum, Sum { pending: 0, total });
}

#[tokio::test(flavor = "multi_thread")]
async fn another_worker_stores_the_result_of_a_dropped_one() {
    let id = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    // Lives on after its worker, and its connection pool with it.
    let ours = engine(&id).await;
    let instance = Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("squares".into()).unwrap(),
    };
    ours.send(&instance, Event::Requested(1)).await.unwrap();

    // Makes the worker wait while it stores the result.
    let mut other = AsyncPgConnection::establish(&url()).await.unwrap();
    let lock = format!(
        "SELECT FROM durable.instances WHERE program = '{}' FOR UPDATE",
        id.as_str()
    );
    for statement in ["BEGIN", &lock] {
        let query = diesel::sql_query(statement);
        query.execute(&mut other).await.unwrap();
    }
    let worker = Worker::new(ours.clone(), Multiply, OPTIONS);
    let running = tokio::spawn(async move { worker.run(std::future::pending()).await });
    let storing = async {
        let waiting = "SELECT FROM pg_locks WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))";
        while diesel::sql_query(waiting)
            .execute(&mut other)
            .await
            .unwrap()
            == 0
        {
            tokio::time::sleep(OPTIONS.poll_interval).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), storing)
        .await
        .expect("the worker did not store the result");
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    let rollback = diesel::sql_query("ROLLBACK");
    rollback.execute(&mut other).await.unwrap();

    let theirs = engine(&id).await;
    let worker = Worker::new(theirs.clone(), Multiply, OPTIONS);
    tokio::spawn(async move { worker.run(std::future::pending()).await });
    let stored = async {
        // Not read through `ours`, which would reuse the connection of the dropped worker.
        while theirs.state(&instance).await.unwrap().unwrap().pending > 0 {
            tokio::time::sleep(OPTIONS.poll_interval).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), stored)
        .await
        .expect("the instance is still blocked");
    let sum = theirs.state(&instance).await.unwrap().unwrap();
    assert_eq!(
        sum,
        Sum {
            pending: 0,
            total: 1
        }
    );
    drop(ours);
}
