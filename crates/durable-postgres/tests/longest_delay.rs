//! A command whose result starts a timer that never ends.

use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Task, UserId, Worker, WorkerOptions,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use uuid::Uuid;

struct Timer {
    /// Differs between runs, which share a database.
    id: ProgramId,
}

impl Program for Timer {
    type State = Vec<String>;
    type Event = String;
    type Command = String;

    fn id(&self) -> ProgramId {
        self.id.clone()
    }

    fn update(&self, event: String, mut state: Vec<String>) -> (Cmd<String>, Vec<String>) {
        let cmd = match event.as_str() {
            "start" => Cmd::run("pay".into()),
            "paid" => Cmd::run("remind".into()).after(Duration::MAX),
            _ => Cmd::none(),
        };
        state.push(event);
        (cmd, state)
    }

    fn failed(&self, command: String, failure: Failure) -> String {
        format!("{command} {failure:?}")
    }

    fn resumed(&self) -> String {
        unreachable!("nothing stops it")
    }
}

#[derive(Default)]
struct Pay {
    payments: Arc<AtomicU32>,
}

impl Handler<Timer> for Pay {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<String>, _: Task<String>) -> Result<(), Infallible> {
        self.payments.fetch_add(1, Ordering::Relaxed);
        ctx.dispatch("paid".into());
        Ok(())
    }
}

/// What came of a start.
#[derive(Debug, PartialEq)]
struct Report {
    state: Vec<String>,
    payments: u32,
}

/// A program of its own on Postgres.
struct Setup {
    engine: Engine<Timer, Postgres>,
}

impl Setup {
    async fn new() -> Self {
        let url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
        let limits = Limits {
            operation_timeout: Duration::from_secs(5),
            connection_timeout: Duration::from_secs(5),
            max_connections: 10,
        };
        let postgres = Postgres::new(&url, limits).unwrap();
        postgres.migrate().await.unwrap();
        let id = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
        let engine = Engine::new(Timer { id }, postgres);
        Self { engine }
    }

    async fn state(&self) -> Vec<String> {
        self.engine.state(&instance()).await.unwrap().unwrap()
    }

    /// Sends the event, and lets a worker run until there is one more.
    async fn execute(&self, event: &str) -> Report {
        let options = WorkerOptions::builder()
            .lease(Duration::from_secs(2))
            .poll_interval(Duration::from_millis(20))
            .store_timeout(Duration::from_secs(1))
            .max_attempts(NonZeroU32::new(3).unwrap())
            .build();
        let pay = Pay::default();
        let payments = pay.payments.clone();
        let sent = self.engine.send(&instance(), event.into()).await;
        sent.unwrap();

        let worker = Worker::new(self.engine.clone(), pay, options);
        let has_result = async {
            while self.state().await.len() < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), worker.run(has_result))
            .await
            .expect("the result was not stored");
        Report {
            state: self.state().await,
            payments: payments.load(Ordering::Relaxed),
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

#[tokio::test(flavor = "multi_thread")]
async fn a_result_can_start_the_longest_timer() {
    let setup = Setup::new().await;

    let actual = setup.execute("start").await;

    let expected = Report {
        state: vec!["start".into(), "paid".into()],
        payments: 1,
    };
    assert_eq!(actual, expected);
}
