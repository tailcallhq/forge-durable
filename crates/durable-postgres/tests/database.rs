//! Limits, errors and migrations. Uses the Postgres of `TEST_DATABASE_URL`.

use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use diesel::QueryableByName;
use diesel::sql_types::Text;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    AttemptUse, Cause, Commit, Instance, InstanceId, NewTask, OrgId, Outcome, Owner, ProgramId,
    Storage, UserId,
};
use durable_postgres::{Error, Limits, Postgres};
use pretty_assertions::{assert_eq, assert_ne};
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
        operation_timeout: Duration::from_secs(2),
        ..LIMITS
    };
    let postgres = Postgres::new(&url(), limits).unwrap();
    postgres.migrate().await.unwrap();
    // Leaves a connection in the pool, so that the time limit ends a query below.
    create_in_time(&postgres).await;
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

    // The only connection of the pool would still wait for the transaction.
    create_in_time(&postgres).await;
    let rollback = diesel::sql_query("ROLLBACK");
    rollback.execute(&mut other).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_connection_of_a_slow_operation_does_not_go_back_to_the_pool() {
    let limits = Limits {
        operation_timeout: Duration::from_secs(2),
        ..LIMITS
    };
    let id = Uuid::new_v4().to_string();
    // Names the connections of this pool, to find them in Postgres.
    let separator = if url().contains('?') { '&' } else { '?' };
    let named = format!("{}{separator}application_name={id}", url());
    let postgres = Postgres::new(&named, limits).unwrap();
    postgres.migrate().await.unwrap();
    create_in_time(&postgres).await;
    let mut other = begin(&insert(&id)).await;
    assert_ne!(count_connections(&mut other, &id).await, 0);

    let error = create(&postgres, &id).await.unwrap_err();
    assert!(matches!(error, Error::Timeout), "{error:?}");
    // Postgres notices a closed connection only once its statement ends.
    rollback(&mut other).await;

    // The pool is not used again, as it would then replace a broken connection itself.
    let closed = async {
        while count_connections(&mut other, &id).await > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let closed = tokio::time::timeout(Duration::from_secs(30), closed).await;
    closed.expect("the connection is still open");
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

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_commit_does_not_block_the_instance_for_others() {
    let ours = Postgres::new(&url(), LIMITS).unwrap();
    let theirs = Postgres::new(&url(), LIMITS).unwrap();
    ours.migrate().await.unwrap();
    let id = Uuid::new_v4().to_string();

    let mut other = begin(&insert(&id)).await;
    cancel_once_blocked(create(&ours, &id), &mut other).await;
    rollback(&mut other).await;

    // Another process, so another pool. `Conflict` is fine: then ours was stored.
    let outcome = create(&theirs, &id).await;
    assert!(
        matches!(outcome, Ok(Outcome::Applied | Outcome::Conflict)),
        "{outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_stop_does_not_block_the_instance_for_others() {
    let ours = Postgres::new(&url(), LIMITS).unwrap();
    let theirs = Postgres::new(&url(), LIMITS).unwrap();
    ours.migrate().await.unwrap();
    let id = Uuid::new_v4().to_string();
    create(&ours, &id).await.unwrap();

    let lock = format!("SELECT FROM durable.instances WHERE id = '{id}' FOR UPDATE");
    let mut other = begin(&lock).await;
    let (program, instance) = (program(), instance(&id));
    cancel_once_blocked(ours.stop(&program, &instance), &mut other).await;
    rollback(&mut other).await;

    // It never got to its COMMIT, so the instance still runs.
    assert!(theirs.stop(&program, &instance).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn many_cancelled_operations_do_not_use_up_the_pool() {
    let postgres = Postgres::new(&url(), LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    let id = Uuid::new_v4().to_string();

    let mut other = begin(&insert(&id)).await;
    // Some are cancelled while they connect, others while they wait for the lock.
    for millis in (0..100).step_by(5) {
        let limit = Duration::from_millis(millis);
        let cancelled = tokio::time::timeout(limit, create(&postgres, &id)).await;
        assert!(cancelled.is_err());
    }
    rollback(&mut other).await;

    let outcome = create(&postgres, &id).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);
}

/// Another transaction, which makes ours wait as any commit to the instance can.
async fn begin(statement: &str) -> AsyncPgConnection {
    let mut connection = AsyncPgConnection::establish(&url()).await.unwrap();
    for statement in ["BEGIN", statement] {
        let query = diesel::sql_query(statement);
        query.execute(&mut connection).await.unwrap();
    }
    connection
}

/// Drops the operation once it waits for the transaction of `other`.
async fn cancel_once_blocked<T: Debug>(
    operation: impl Future<Output = T>,
    other: &mut AsyncPgConnection,
) {
    let blocked = async {
        let waiting = "SELECT FROM pg_locks WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))";
        while diesel::sql_query(waiting).execute(other).await.unwrap() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        ended = operation => panic!("it did not wait: {ended:?}"),
        () = blocked => {}
    }
}

/// How many connections with this application name Postgres has.
async fn count_connections(connection: &mut AsyncPgConnection, name: &str) -> usize {
    let named = format!("SELECT FROM pg_stat_activity WHERE application_name = '{name}'");
    diesel::sql_query(named).execute(connection).await.unwrap()
}

async fn rollback(connection: &mut AsyncPgConnection) {
    let rollback = diesel::sql_query("ROLLBACK");
    rollback.execute(connection).await.unwrap();
}

fn insert(id: &str) -> String {
    format!(
        "INSERT INTO durable.instances (program, org_id, user_id, id, version, state)
        VALUES ('test-database', 'org', 'user', '{id}', 1, '0')"
    )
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

/// Creates an instance. Tries again after a timeout, as a busy machine can take longer
/// than a short time limit to connect.
async fn create_in_time(postgres: &Postgres) {
    let created = async {
        loop {
            match create(postgres, &Uuid::new_v4().to_string()).await {
                Err(Error::Timeout) => {}
                outcome => return outcome.unwrap(),
            }
        }
    };
    let outcome = tokio::time::timeout(Duration::from_secs(30), created).await;
    assert_eq!(
        outcome.expect("no operation ends in time"),
        Outcome::Applied
    );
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
