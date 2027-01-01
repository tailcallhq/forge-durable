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

#[derive(Clone, Copy)]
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

/// Several workers, each with connections of its own, as if in another process.
struct Setup {
    id: ProgramId,
    workers: usize,
}

impl Setup {
    fn new() -> Self {
        Self {
            id: ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap(),
            workers: 1,
        }
    }

    fn workers(self, workers: usize) -> Self {
        Self { workers, ..self }
    }

    async fn engine(&self) -> Engine<Squares, Postgres> {
        let postgres = Postgres::new(&url(), LIMITS).unwrap();
        postgres.migrate().await.unwrap();
        let id = self.id.clone();
        Engine::new(Squares { id }, postgres)
    }

    /// Sends the event, and drops a worker while it waits to store the result. Its
    /// connections live on with the engine that this returns.
    async fn drop_worker_while_storing(&self, event: Event) -> Engine<Squares, Postgres> {
        let engine = self.engine().await;
        engine.send(&instance(), event).await.unwrap();
        let mut other = AsyncPgConnection::establish(&url()).await.unwrap();
        let lock = format!(
            "SELECT FROM durable.instances WHERE program = '{}' FOR UPDATE",
            self.id.as_str()
        );
        for statement in ["BEGIN", &lock] {
            let query = diesel::sql_query(statement);
            query.execute(&mut other).await.unwrap();
        }

        let worker = Worker::new(engine.clone(), Multiply, OPTIONS);
        let running = tokio::spawn(async move { worker.run(std::future::pending()).await });
        let storing = async {
            let waiting =
                "SELECT FROM pg_locks WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))";
            loop {
                let query = diesel::sql_query(waiting);
                if query.execute(&mut other).await.unwrap() > 0 {
                    return;
                }
                tokio::time::sleep(OPTIONS.poll_interval).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), storing)
            .await
            .expect("the worker did not store the result");
        running.abort();
        running.await.unwrap_err();
        let rollback = diesel::sql_query("ROLLBACK");
        rollback.execute(&mut other).await.unwrap();
        engine
    }

    /// Sends the events, all with the same id, and returns the sum once none are pending.
    async fn execute<const N: usize>(&self, events: [Event; N]) -> Sum {
        for _ in 0..self.workers {
            let worker = Worker::new(self.engine().await, Multiply, OPTIONS);
            tokio::spawn(async move { worker.run(std::future::pending()).await });
        }
        let (engine, instance) = (self.engine().await, instance());
        for event in events {
            let sent = engine.send_once(&instance, Uuid::nil(), event);
            sent.await.unwrap();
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
        tokio::time::timeout(Duration::from_secs(20), finished)
            .await
            .expect("the workers did not finish")
    }
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("squares".into()).unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn several_workers_apply_every_result_once() {
    let setup = Setup::new().workers(3);

    let actual = setup.execute([Event::Requested(30); 2]).await;

    let expected = Sum {
        pending: 0,
        total: (1..=30).map(|n| n * n).sum(),
    };
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_worker_stores_the_result_of_a_dropped_one() {
    let setup = Setup::new();
    let _dropped = setup.drop_worker_while_storing(Event::Requested(1)).await;

    let actual = setup.execute([]).await;

    let expected = Sum {
        pending: 0,
        total: 1,
    };
    assert_eq!(actual, expected);
}
