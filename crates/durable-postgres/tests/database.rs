//! Limits, errors and migrations. Uses the Postgres of `TEST_DATABASE_URL`.

use std::time::Duration;

use diesel::QueryableByName;
use diesel::sql_types::Text;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    AttemptUse, Cause, Commit, Instance, InstanceId, NewTask, OrgId, Outcome, Owner, ProgramId,
    Storage, UserId,
};
use durable_postgres::{Error, Limits, Postgres};
use pretty_assertions::assert_eq;
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 1,
};

fn program() -> ProgramId {
    ProgramId::new("test-database".into()).unwrap()
}

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
}

async fn claim(postgres: &Postgres) -> Result<(), Error> {
    let claimed = postgres.claim(&program(), 1, 1, Duration::ZERO).await?;
    assert_eq!(claimed, Vec::new());
    Ok(())
}

#[derive(Debug, PartialEq, QueryableByName)]
struct Name {
    #[diesel(sql_type = Text)]
    name: String,
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_keeps_to_its_own_schema() {
    let postgres = Postgres::new(&url(), LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    assert_eq!(postgres.migrate().await.unwrap(), Vec::<String>::new());

    let mut connection = AsyncPgConnection::establish(&url()).await.unwrap();
    let tables = diesel::sql_query(
        "SELECT schemaname || '.' || tablename AS name FROM pg_tables
        WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY name",
    );
    let tables: Vec<Name> = tables.load(&mut connection).await.unwrap();
    let names: Vec<_> = tables.into_iter().map(|table| table.name).collect();
    let expected = [
        "durable.__diesel_schema_migrations",
        "durable.events",
        "durable.instances",
        "durable.tasks",
    ];
    assert_eq!(names, expected);
}

#[tokio::test]
async fn an_unreachable_database_fails_on_use_not_on_creation() {
    // Port 1 is reserved and nothing listens on it.
    let postgres = Postgres::new("postgres://app:hunter2@127.0.0.1:1/app", LIMITS).unwrap();
    let error = claim(&postgres).await.unwrap_err();

    assert!(matches!(error, Error::Connection(_)));
    assert!(!format!("{error:?}").contains("hunter2"));
}

#[test]
fn an_invalid_url_is_rejected_without_quoting_it() {
    let error = Postgres::new("postgres://app:hunter2@localhost:port/app", LIMITS)
        .err()
        .unwrap();
    assert!(!format!("{error} {error:?}").contains("hunter2"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_operation_is_limited_and_its_connection_is_replaced() {
    let limits = Limits {
        operation_timeout: Duration::from_millis(500),
        ..LIMITS
    };
    let postgres = Postgres::new(&url(), limits).unwrap();
    postgres.migrate().await.unwrap();
    let id = Uuid::new_v4().to_string();

    // A commit that creates the same instance has to wait for this transaction.
    let mut other = AsyncPgConnection::establish(&url()).await.unwrap();
    let insert = format!(
        "INSERT INTO durable.instances (program, org_id, user_id, id, version, state)
        VALUES ('test-database', 'org', 'user', '{id}', 1, '0')"
    );
    for statement in ["BEGIN", &insert] {
        let query = diesel::sql_query(statement);
        query.execute(&mut other).await.unwrap();
    }
    let error = create(&postgres, &id).await.unwrap_err();
    assert!(matches!(error, Error::Timeout), "{error:?}");

    let rollback = diesel::sql_query("ROLLBACK");
    rollback.execute(&mut other).await.unwrap();
    // The only connection of the pool would still be in use.
    let outcome = create(&postgres, &id).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_can_be_renewed_while_the_result_waits_for_the_instance() {
    let limits = Limits {
        max_connections: 2,
        ..LIMITS
    };
    let postgres = Postgres::new(&url(), limits).unwrap();
    postgres.migrate().await.unwrap();
    let id = Uuid::new_v4().to_string();
    let program = ProgramId::new(format!("test-{id}")).unwrap();
    let task = NewTask {
        id: Uuid::new_v4(),
        command: "0".into(),
        delay: Duration::ZERO,
        max_attempts: None,
    };
    let commit = Commit {
        instance: instance(&id),
        base: None,
        state: "0".into(),
        tasks: vec![task],
        cause: Cause::Unnamed,
    };
    postgres.commit(&program, commit).await.unwrap();
    let minute = Duration::from_secs(60);
    let claimed = postgres.claim(&program, 1, 1, minute).await.unwrap();
    let lease = claimed[0].lease();

    let mut other = AsyncPgConnection::establish(&url()).await.unwrap();
    let lock = format!("SELECT FROM durable.instances WHERE id = '{id}' FOR UPDATE");
    for statement in ["BEGIN", &lock] {
        let query = diesel::sql_query(statement);
        query.execute(&mut other).await.unwrap();
    }
    let snapshot = postgres.load(&program, &instance(&id)).await.unwrap();
    let result = Commit {
        instance: instance(&id),
        base: Some(snapshot.unwrap().version),
        state: "1".into(),
        tasks: Vec::new(),
        cause: Cause::Task(lease),
    };
    let renew = async {
        // Long enough for the commit to wait for the lock.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let renewal = postgres.reschedule(lease, minute, AttemptUse::Continues);
        let renewed = tokio::time::timeout(Duration::from_secs(2), renewal).await;
        let rollback = diesel::sql_query("ROLLBACK");
        rollback.execute(&mut other).await.unwrap();
        renewed.expect("the renewal had to wait").unwrap()
    };
    let (outcome, renewed) = tokio::join!(postgres.commit(&program, result), renew);
    assert_eq!((outcome.unwrap(), renewed), (Outcome::Applied, true));
}

fn instance(id: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new(id.into()).unwrap(),
    }
}

async fn create(postgres: &Postgres, id: &str) -> Result<Outcome, Error> {
    let commit = Commit {
        instance: instance(id),
        base: None,
        state: "0".into(),
        tasks: Vec::new(),
        cause: Cause::Unnamed,
    };
    postgres.commit(&program(), commit).await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operation_can_have_no_time_limit() {
    let limits = Limits {
        operation_timeout: Duration::MAX,
        ..LIMITS
    };
    let postgres = Postgres::new(&url(), limits).unwrap();
    postgres.migrate().await.unwrap();
    let id = Uuid::new_v4().to_string();
    assert_eq!(create(&postgres, &id).await.unwrap(), Outcome::Applied);
}
