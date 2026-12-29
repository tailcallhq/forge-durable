//! Limits, errors and migrations. Uses the Postgres of `TEST_DATABASE_URL`.

use std::time::Duration;

use diesel::QueryableByName;
use diesel::sql_types::Text;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    Cause, Cmd, Commit, Driver, Failure, Instance, InstanceId, Json, OrgId, Outcome, Owner,
    Program, UserId,
};
use durable_postgres::{Error, Limits, Postgres};
use pretty_assertions::assert_eq;
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 1,
};

/// A program that does nothing, as drivers never look into states and commands.
struct TestDatabase;

impl Program for TestDatabase {
    type State = u32;
    type Event = ();
    type Command = u32;

    fn name(&self) -> &str {
        "test-database"
    }

    fn update(&self, (): (), state: u32) -> (Cmd<u32>, u32) {
        (Cmd::none(), state)
    }

    fn failed(&self, _: u32, _: Failure) {}
}

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
}

async fn claim(postgres: &Postgres) -> Result<(), Error> {
    let claimed = postgres.claim(&TestDatabase, 1, Duration::ZERO).await?;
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

async fn create(postgres: &Postgres, id: &str) -> Result<Outcome, Error> {
    let owner = Owner {
        org_id: OrgId::new("org".into()).unwrap(),
        user_id: UserId::new("user".into()).unwrap(),
    };
    let id = InstanceId::new(id.into()).unwrap();
    let commit = Commit {
        instance: Instance { owner, id },
        base: None,
        state: Json::from_stored("0".into()),
        tasks: Vec::new(),
        cause: Cause::Unnamed,
    };
    postgres.commit(&TestDatabase, commit).await
}
