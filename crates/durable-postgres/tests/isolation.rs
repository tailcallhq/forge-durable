//! Concurrent calls on a database with any default isolation level. Uses the Postgres of
//! `TEST_DATABASE_URL`.

use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use durable::{
    AttemptUse, Cmd, Engine, Error, Failure, Instance, InstanceId, OrgId, Owner, Program,
    ProgramId, Storage, UserId,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use tokio::task::JoinSet;
use uuid::Uuid;

const LEVELS: [&str; 3] = ["read committed", "repeatable read", "serializable"];

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(10),
    connection_timeout: Duration::from_secs(10),
    max_connections: 5,
};

/// Counts its events, each of which queues a command.
#[derive(Clone)]
struct Counter(ProgramId);

impl Program for Counter {
    type State = u64;
    type Event = ();
    type Command = ();

    fn id(&self) -> ProgramId {
        self.0.clone()
    }

    fn update(&self, (): (), count: u64) -> (Cmd<()>, u64) {
        (Cmd::run(()), count + 1)
    }

    fn failed(&self, (): (), _: Failure) {}

    fn resumed(&self) {}
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("counter".into()).unwrap(),
    }
}

/// An engine whose connections have this default, as if the database or its user had it.
async fn start(level: &str) -> Engine<Counter, Postgres> {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let separator = if url.contains('?') { '&' } else { '?' };
    let level = level.replace(' ', "%5C%20");
    let option = format!("options=-c%20default_transaction_isolation%3D{level}");
    let storage = Postgres::new(&format!("{url}{separator}{option}"), LIMITS).unwrap();
    storage.migrate().await.unwrap();
    let program = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    Engine::new(Counter(program), storage)
}

/// Five tasks make five calls each. Returns the errors.
async fn call_at_once<E, F>(
    engine: &Engine<Counter, Postgres>,
    call: impl Fn(Engine<Counter, Postgres>) -> F + Clone + Send + 'static,
) -> Vec<String>
where
    E: Debug,
    F: Future<Output = Result<(), E>> + Send,
{
    let mut callers = JoinSet::new();
    for _ in 0..5 {
        let (engine, call) = (engine.clone(), call.clone());
        callers.spawn(async move {
            let mut errors = Vec::new();
            for _ in 0..5 {
                if let Err(error) = call(engine.clone()).await {
                    errors.push(format!("{error:?}"));
                }
            }
            errors
        });
    }
    callers.join_all().await.concat()
}

const NO_ERRORS: Vec<String> = Vec::new();

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_sends_are_all_stored_at_every_isolation_level() {
    for level in LEVELS {
        let engine = start(level).await;

        let errors = call_at_once(&engine, |engine| async move {
            engine.send_once(&instance(), Uuid::new_v4(), ()).await
        })
        .await;

        assert_eq!(errors, NO_ERRORS, "{level}");
        let count = engine.state(&instance()).await.unwrap();
        assert_eq!(count, Some(25), "{level}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_stops_and_resumes_succeed_at_every_isolation_level() {
    for level in LEVELS {
        let engine = start(level).await;
        engine.send(&instance(), ()).await.unwrap();

        let errors = call_at_once(&engine, |engine| async move {
            engine.stop(&instance()).await?;
            engine.resume(&instance()).await?;
            Ok::<_, Error<_>>(())
        })
        .await;

        assert_eq!(errors, NO_ERRORS, "{level}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_claims_succeed_at_every_isolation_level() {
    for level in LEVELS {
        let engine = start(level).await;
        for _ in 0..10 {
            engine.send(&instance(), ()).await.unwrap();
        }

        let errors = call_at_once(&engine, |engine| async move {
            let (storage, program) = (engine.storage(), engine.program().id());
            let lease = Duration::from_secs(60);
            for task in storage.claim(&program, 3, 3, lease).await? {
                let retry = storage.reschedule(task.lease(), Duration::ZERO, AttemptUse::Counts);
                assert!(retry.await?, "the lease is lost");
            }
            Ok::<_, durable_postgres::Error>(())
        })
        .await;

        assert_eq!(errors, NO_ERRORS, "{level}");
    }
}
