//! A stop or resume whose caller has given up can still take effect, if its COMMIT was on
//! its way. Uses the Postgres of `TEST_DATABASE_URL`.

use std::future::Future;
use std::time::Duration;

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use durable::{
    Cmd, Engine, Failure, Instance, InstanceId, OrgId, Owner, Program, ProgramId, Storage, UserId,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 1,
};

/// Every event queues a command, except for the one of a resume.
struct Jobs(ProgramId);

impl Program for Jobs {
    type State = u32;
    type Event = u32;
    type Command = ();

    fn id(&self) -> ProgramId {
        self.0.clone()
    }

    fn update(&self, event: u32, state: u32) -> (Cmd<()>, u32) {
        let cmd = if event == 0 {
            Cmd::none()
        } else {
            Cmd::run(())
        };
        (cmd, state + event)
    }

    fn failed(&self, (): (), _: Failure) -> u32 {
        0
    }

    fn resumed(&self) -> u32 {
        0
    }
}

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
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

/// An engine with one instance, which has one task. The program id keeps it apart.
async fn start() -> Engine<Jobs, Postgres> {
    let storage = Postgres::new(&url(), LIMITS).unwrap();
    storage.migrate().await.unwrap();
    let program = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    let engine = Engine::new(Jobs(program), storage);
    engine.send(&instance(), 1).await.unwrap();
    engine
}

/// All that a stop or resume does before its COMMIT.
async fn begin(engine: &Engine<Jobs, Postgres>, is_stopped: bool) -> AsyncPgConnection {
    let program = engine.program().id();
    let program = program.as_str();
    let mut late = AsyncPgConnection::establish(&url()).await.unwrap();
    let statements = format!(
        "BEGIN;
        UPDATE durable.instances SET version = version + 1, is_stopped = {is_stopped}
            WHERE program = '{program}';
        UPDATE durable.tasks SET is_held = {is_stopped} WHERE program = '{program}';"
    );
    late.batch_execute(&statements).await.unwrap();
    late
}

/// Lets the COMMIT take effect once the call waits for it, or has returned without.
async fn commit_during<T>(call: impl Future<Output = T>, mut late: AsyncPgConnection) -> T {
    let waits = async {
        let waiting = "SELECT FROM pg_locks WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))";
        let query = || diesel::sql_query(waiting);
        while query().execute(&mut late).await.unwrap() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::pin!(call);
    let returned = tokio::select! {
        returned = &mut call => Some(returned),
        () = waits => None,
    };
    late.batch_execute("COMMIT").await.unwrap();
    match returned {
        Some(returned) => returned,
        None => call.await,
    }
}

/// Whether the instance is stopped, and how many of its tasks can be claimed.
async fn outcome(engine: &Engine<Jobs, Postgres>) -> (bool, usize) {
    let (storage, program) = (engine.storage(), engine.program().id());
    let snapshot = storage.load(&program, &instance()).await.unwrap();
    let claimed = storage.claim(&program, 10, 10, Duration::from_secs(60));
    (snapshot.unwrap().is_stopped, claimed.await.unwrap().len())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_instance_stays_stopped_after_a_stop_that_met_a_late_resume() {
    let engine = start().await;
    assert!(engine.stop(&instance()).await.unwrap());
    let late_resume = begin(&engine, false).await;

    let stopped = commit_during(engine.stop(&instance()), late_resume).await;

    assert!(stopped.unwrap());
    assert_eq!(outcome(&engine).await, (true, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_instance_goes_on_after_a_resume_that_met_a_late_stop() {
    let engine = start().await;
    let late_stop = begin(&engine, true).await;

    let resumed = commit_during(engine.resume(&instance()), late_stop).await;

    assert!(resumed.unwrap());
    assert_eq!(outcome(&engine).await, (false, 1));
}
