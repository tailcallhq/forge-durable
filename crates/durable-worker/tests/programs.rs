//! Runs the real worker on a real database, with programs that it does not contain. Their
//! services never see the database.

use std::convert::Infallible;
use std::process::Stdio;
use std::time::Duration;

use axum::Router;
use durable::{
    Cmd, Context, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId, Task,
    UserId,
};
use durable_http::{Access, Identity, WorkerClient, WorkerClientOptions, service};
use pretty_assertions::assert_eq;
use reqwest::Url;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};
use tokio_postgres::NoTls;
use uuid::Uuid;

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

#[derive(Clone, Serialize, Deserialize)]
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
        // Long enough to kill the worker in the middle.
        sleep(Duration::from_millis(500)).await;
        let sum = (self.0)(task.command.clone(), task.command);
        ctx.dispatch(Event::Added(sum));
        Ok(())
    }
}

/// Creates an empty database, in which the worker has to create the tables.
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

/// Starts the service of a program, and returns its entry for the config of the worker.
async fn serve<T: Value>(program: Double<T>) -> String {
    let (id, adder) = (program.id, Adder(program.add));
    let app = Router::new().nest("/callbacks", service(program, adder, Access::Anyone));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!(r#"{{ "id": "{id}", "url": "http://{address}/callbacks" }}"#)
}

fn start_worker(database: &str, port: u16, programs: &str) -> Child {
    Command::new(env!("CARGO_BIN_EXE_durable-worker"))
        .env("DURABLE_WORKER_DATABASE_URL", database)
        .env("DURABLE_WORKER_PROGRAMS", programs)
        .env("DURABLE_WORKER_PORT", port.to_string())
        .env("DURABLE_WORKER_IDENTITY", "none")
        .env("DURABLE_WORKER_LEASE_MS", "1000")
        .env("DURABLE_WORKER_POLL_INTERVAL_MS", "20")
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

fn client<T: Value>(program: &Double<T>, port: u16) -> WorkerClient<Double<T>> {
    let options = WorkerClientOptions {
        connect_timeout: Duration::from_secs(1),
        timeout: Duration::from_secs(10),
    };
    let worker = Url::parse(&format!("http://127.0.0.1:{port}")).unwrap();
    WorkerClient::new(&program.id(), &worker, Identity::Anonymous, options).unwrap()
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

/// Tries until the worker is up.
async fn ask<T: Value>(client: &WorkerClient<Double<T>>, value: T) {
    let event = Event::Asked(value);
    let sent = async {
        let id = Uuid::new_v4();
        while client.send_once(&instance(), id, &event).await.is_err() {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(20), sent).await.unwrap();
}

async fn result<T: Value>(client: &WorkerClient<Double<T>>) -> T {
    let ran = async {
        loop {
            match client.state(&instance()).await {
                Ok(Some(state)) if state != T::default() => return state,
                _ => sleep(Duration::from_millis(20)).await,
            }
        }
    };
    timeout(Duration::from_secs(20), ran)
        .await
        .expect("the worker did not run it")
}

#[tokio::test(flavor = "multi_thread")]
async fn one_worker_runs_every_program_in_its_config() {
    let database = create_database().await;
    let numbers = Double {
        id: "numbers",
        add: |a: u32, b| a + b,
    };
    let texts = Double {
        id: "texts",
        add: |a: String, b| a + &b,
    };
    // Free again once the listener is dropped.
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let (number_client, text_client) = (client(&numbers, port), client(&texts, port));
    let programs = format!("[{}, {}]", serve(numbers).await, serve(texts).await);

    // Another worker finishes what a killed one has started.
    let mut worker = start_worker(&database, port, &programs);
    ask(&number_client, 21).await;
    worker.kill().await.unwrap();
    let mut worker = start_worker(&database, port, &programs);
    assert_eq!(result(&number_client).await, 42);

    // Asks it to stop, as Cloud Run does: it first finishes the command.
    ask(&text_client, "ha".into()).await;
    sleep(Duration::from_millis(100)).await;
    let pid = worker.id().unwrap().to_string();
    let kill = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(kill.await.unwrap().success());
    let ended = timeout(Duration::from_secs(20), worker.wait());
    assert!(ended.await.unwrap().unwrap().success());
    let _worker = start_worker(&database, port, &programs);
    assert_eq!(result(&text_client).await, "haha");
}
