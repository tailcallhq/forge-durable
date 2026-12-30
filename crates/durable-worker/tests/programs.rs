//! Runs the real worker on a real database, with programs that it has never heard of.

use std::convert::Infallible;
use std::num::{NonZeroU32, NonZeroUsize};
use std::process::Stdio;
use std::time::Duration;

use axum::Router;
use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Runner, RunnerOptions, Task, UserId,
};
use durable_http::{Access, service};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::time::{sleep, timeout};
use tokio_postgres::NoTls;
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 5,
};

const RUNNER: RunnerOptions = RunnerOptions {
    lease: Duration::from_secs(5),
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

/// Adds a value to itself. Two types of value make two programs with commands, events and
/// states that have nothing in common.
struct Double<T> {
    id: &'static str,
    add: fn(T, T) -> T,
}

trait Value:
    Clone + Default + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{
}

impl Value for u32 {}
impl Value for String {}

#[derive(Clone)]
enum Event<T> {
    Asked(T),
    Added(T),
}

impl<T: Value> Program for Double<T> {
    type State = T;
    type Event = Event<T>;
    type Command = T;

    fn id(&self) -> ProgramId {
        ProgramId::new(self.id.into()).unwrap()
    }

    fn update(&self, event: Event<T>, state: T) -> (Cmd<T>, T) {
        match event {
            Event::Asked(value) => (Cmd::run(value), state),
            Event::Added(sum) => (Cmd::none(), sum),
        }
    }

    fn failed(&self, _: T, failure: Failure) -> Event<T> {
        panic!("{failure:?}")
    }
}

struct Adder<T>(fn(T, T) -> T);

impl<T: Value> Handler<Double<T>> for Adder<T> {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<Event<T>>, task: Task<T>) -> Result<(), Infallible> {
        let sum = (self.0)(task.command.clone(), task.command);
        ctx.dispatch(Event::Added(sum));
        Ok(())
    }
}

/// Creates an empty database, as the worker takes the tasks of every program in it.
async fn create_database() -> String {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let name = format!("worker_{}", Uuid::new_v4().simple());
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(connection);
    let create = format!("CREATE DATABASE {name}");
    client.batch_execute(&create).await.unwrap();
    let (server, _) = url.rsplit_once('/').unwrap();
    format!("{server}/{name}")
}

/// Starts the service of a program, and waits until the worker has run its command.
async fn runs<T: Value>(program: Double<T>, postgres: &Postgres, value: T) -> T {
    let adder = Adder(program.add);
    let engine = Engine::new(program, postgres.clone());
    let runner = Runner::new(engine.clone(), adder, RUNNER);
    let app = Router::new().nest("/tasks", service(runner, Access::Anyone));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}/tasks", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    engine.register(&address).await.unwrap();

    let instance = Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("1".into()).unwrap(),
    };
    engine.send(&instance, Event::Asked(value)).await.unwrap();
    let ran = async {
        loop {
            let state = engine.state(&instance).await.unwrap().unwrap();
            if state != T::default() {
                return state;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(20), ran)
        .await
        .expect("the worker did not run it")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_worker_takes_on_new_programs() {
    let url = create_database().await;
    let postgres = Postgres::new(&url, LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    let mut worker = Command::new(env!("CARGO_BIN_EXE_durable-worker"))
        .env("DURABLE_WORKER_DATABASE_URL", &url)
        .env("DURABLE_WORKER_IDENTITY", "none")
        .env("DURABLE_WORKER_POLL_INTERVAL_MS", "20")
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    // The second program appears while the worker has been running for a while.
    let numbers = Double {
        id: "numbers",
        add: |a: u32, b| a + b,
    };
    assert_eq!(runs(numbers, &postgres, 21).await, 42);
    let texts = Double {
        id: "texts",
        add: |a: String, b| a + &b,
    };
    assert_eq!(runs(texts, &postgres, "ha".into()).await, "haha");

    // Asks it to stop, as Cloud Run does.
    let pid = worker.id().unwrap().to_string();
    let kill = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(kill.await.unwrap().success());
    let ended = timeout(Duration::from_secs(20), worker.wait());
    assert!(ended.await.unwrap().unwrap().success());
}
