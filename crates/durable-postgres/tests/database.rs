//! Limits, errors and migrations. Uses the Postgres of `TEST_DATABASE_URL`.

use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use diesel::QueryableByName;
use diesel::sql_types::Text;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, InstanceId, NewTask, OrgId, Outcome, Owner,
    ProgramId, Storage, UserId,
};
use durable_postgres::{Error, Limits, Postgres};
use pretty_assertions::assert_eq;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const MINUTE: Duration = Duration::from_secs(60);

/// Nothing listens on this port, which is reserved.
const UNREACHABLE: &str = "postgres://app:hunter2@127.0.0.1:1/app";

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
}

/// A storage with one connection, and one instance that is not stored yet.
#[derive(Clone)]
struct Setup {
    url: String,
    limits: Limits,
}

impl Setup {
    fn new() -> Self {
        let limits = Limits {
            operation_timeout: Duration::from_secs(5),
            connection_timeout: Duration::from_secs(5),
            max_connections: 1,
        };
        Self { url: url(), limits }
    }

    fn url(mut self, url: &str) -> Self {
        self.url = url.into();
        self
    }

    /// Names the connections, to find them in Postgres.
    fn connection_name(mut self, name: &str) -> Self {
        let separator = if self.url.contains('?') { '&' } else { '?' };
        self.url = format!("{}{separator}application_name={name}", self.url);
        self
    }

    fn operation_timeout(mut self, timeout: Duration) -> Self {
        self.limits.operation_timeout = timeout;
        self
    }

    fn max_connections(mut self, max: usize) -> Self {
        self.limits.max_connections = max;
        self
    }

    fn connect(self) -> Database {
        let id = Uuid::new_v4().to_string();
        Database {
            postgres: Postgres::new(&self.url, self.limits).unwrap(),
            program: ProgramId::new(format!("test-{id}")).unwrap(),
            id,
            setup: self,
        }
    }

    async fn migrate(self) -> Database {
        let database = self.connect();
        database.postgres.migrate().await.unwrap();
        database
    }
}

struct Database {
    postgres: Postgres,
    /// Differs between tests, which share a database.
    program: ProgramId,
    /// Of the instance.
    id: String,
    setup: Setup,
}

impl Database {
    /// The same program and instance, with connections of their own.
    fn another_process(&self) -> Self {
        Self {
            program: self.program.clone(),
            id: self.id.clone(),
            ..self.setup.clone().connect()
        }
    }

    fn instance(&self) -> Instance {
        Instance {
            owner: Owner {
                org_id: OrgId::new("org".into()).unwrap(),
                user_id: UserId::new("user".into()).unwrap(),
            },
            id: InstanceId::new(self.id.clone()).unwrap(),
        }
    }

    fn commit(&self, base: Option<i64>, tasks: Vec<NewTask>, cause: Cause) -> Commit {
        Commit {
            instance: self.instance(),
            base,
            state: "0".into(),
            tasks,
            cause,
        }
    }

    /// Stores the instance.
    async fn create(&self) -> Result<Outcome, Error> {
        let commit = self.commit(None, Vec::new(), Cause::Unnamed);
        self.postgres.commit(&self.program, commit).await
    }

    /// Stores the instance while it is blocked, until the time limit ends that.
    async fn create_until_timeout(&self) {
        let outcome = self.create().await;
        assert!(matches!(outcome, Err(Error::Timeout)), "{outcome:?}");
    }

    /// Stores another instance. Tries again after a timeout, as a busy machine can take
    /// longer than a short time limit to connect.
    async fn create_another_in_time(&self) -> Outcome {
        let created = async {
            loop {
                let mut commit = self.commit(None, Vec::new(), Cause::Unnamed);
                commit.instance.id = InstanceId::new(Uuid::new_v4().to_string()).unwrap();
                match self.postgres.commit(&self.program, commit).await {
                    Err(Error::Timeout) => {}
                    outcome => return outcome.unwrap(),
                }
            }
        };
        let outcome = timeout(Duration::from_secs(30), created).await;
        outcome.expect("no operation ends in time")
    }

    async fn stop(&self) -> Result<bool, Error> {
        self.postgres.stop(&self.program, &self.instance()).await
    }

    /// Tries to store the instance while it is blocked, and gives up again and again: at
    /// first while it connects, and later while it waits for the other transaction.
    async fn give_up_creating_many_times(&self) {
        for millis in (0..100).step_by(5) {
            let limit = Duration::from_millis(millis);
            timeout(limit, self.create()).await.unwrap_err();
        }
    }

    /// Stores the instance with a task, and claims that.
    async fn create_and_claim(&self) -> ClaimedTask {
        let task = NewTask {
            id: Uuid::new_v4(),
            command: "0".into(),
            delay: Duration::ZERO,
            max_attempts: None,
        };
        let commit = self.commit(None, vec![task], Cause::Unnamed);
        let outcome = self.postgres.commit(&self.program, commit).await;
        outcome.unwrap();
        self.claim().await.unwrap().remove(0)
    }

    /// Starts many operations at once, and waits until all have failed.
    async fn create_many_until_timeout(&self) {
        let mut operations = JoinSet::new();
        for _ in 0..20 {
            let other = Self {
                postgres: self.postgres.clone(),
                ..self.another_process()
            };
            operations.spawn(async move { other.create_until_timeout().await });
        }
        operations.join_all().await;
    }

    async fn claim(&self) -> Result<Vec<ClaimedTask>, Error> {
        self.postgres.claim(&self.program, 1, 1, MINUTE).await
    }

    /// Stores the result of the task, and renews its lease meanwhile. Returns `None` for a
    /// renewal that has to wait.
    async fn complete_and_renew(
        &self,
        task: &ClaimedTask,
        transaction: Transaction,
    ) -> (Outcome, Option<bool>) {
        let instance = &task.instance;
        let snapshot = self.postgres.load(&self.program, instance).await.unwrap();
        let base = snapshot.map(|snapshot| snapshot.version);
        let result = self.commit(base, Vec::new(), Cause::Task(task.lease()));
        let renew = async {
            // Long enough for the commit to wait for the transaction.
            sleep(Duration::from_millis(300)).await;
            let continues = AttemptUse::Continues;
            let renewal = self.postgres.reschedule(task.lease(), MINUTE, continues);
            let renewed = timeout(Duration::from_secs(2), renewal).await;
            transaction.roll_back().await;
            renewed.ok().map(Result::unwrap)
        };
        let (outcome, renewed) = tokio::join!(self.postgres.commit(&self.program, result), renew);
        (outcome.unwrap(), renewed)
    }

    /// Another transaction that creates the same instance, which a commit has to wait for.
    async fn create_elsewhere(&self) -> Transaction {
        let (program, id) = (self.program.as_str(), &self.id);
        let insert = format!(
            "INSERT INTO durable.instances (program, org_id, user_id, id, version, state)
            VALUES ('{program}', 'org', 'user', '{id}', 1, '0')"
        );
        Transaction::begin(&insert).await
    }

    /// Another transaction that locks the instance.
    async fn lock_elsewhere(&self) -> Transaction {
        let id = &self.id;
        let lock = format!("SELECT FROM durable.instances WHERE id = '{id}' FOR UPDATE");
        Transaction::begin(&lock).await
    }
}

/// On a connection of its own.
struct Transaction {
    connection: AsyncPgConnection,
}

impl Transaction {
    async fn begin(statement: &str) -> Self {
        let mut connection = AsyncPgConnection::establish(&url()).await.unwrap();
        for statement in ["BEGIN", statement] {
            let query = diesel::sql_query(statement);
            query.execute(&mut connection).await.unwrap();
        }
        Self { connection }
    }

    /// Drops the operation once it waits for this transaction.
    async fn cancel_once_blocked<T: Debug>(&mut self, operation: impl Future<Output = T>) {
        let blocked = async {
            let waiting =
                "SELECT FROM pg_locks WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))";
            loop {
                let query = diesel::sql_query(waiting);
                if query.execute(&mut self.connection).await.unwrap() > 0 {
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            ended = operation => panic!("it did not wait: {ended:?}"),
            () = blocked => {}
        }
    }

    async fn roll_back(mut self) {
        let rollback = diesel::sql_query("ROLLBACK");
        rollback.execute(&mut self.connection).await.unwrap();
    }
}

/// Forwards connections to Postgres, each after a delay.
struct SlowProxy {
    url: String,
    /// The connections that it got so far.
    opened: Arc<AtomicUsize>,
}

impl SlowProxy {
    async fn start(delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap().to_string();
        let url = url();
        let (_, address) = url.split_once('@').unwrap();
        let (postgres, _) = address.split_once('/').unwrap();
        let (url, postgres) = (url.replacen(postgres, &proxy, 1), postgres.to_owned());
        let opened = Arc::new(AtomicUsize::new(0));
        let count = opened.clone();
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                count.fetch_add(1, Relaxed);
                let postgres = postgres.clone();
                tokio::spawn(async move {
                    sleep(delay).await;
                    let mut server = TcpStream::connect(postgres).await.unwrap();
                    // Fails if one side just goes away, which is fine.
                    let _ = copy_bidirectional(&mut client, &mut server).await;
                });
            }
        });
        Self { url, opened }
    }
}

/// An empty database, and a user of the same name who may not create schemas in it.
struct EmptyDatabase {
    name: String,
}

impl EmptyDatabase {
    async fn create() -> Self {
        let name = format!("test_{}", Uuid::new_v4().simple());
        execute(&url(), &format!("CREATE DATABASE {name}")).await;
        execute(&url(), &format!("CREATE ROLE {name} LOGIN PASSWORD 'user'")).await;
        Self { name }
    }

    /// Connects as the user.
    fn setup(&self) -> Setup {
        let (url, name) = (url(), &self.name);
        let (_, address) = url.split_once('@').unwrap();
        let (server, _) = address.split_once('/').unwrap();
        let mut setup = Setup::new().url(&format!("postgres://{name}:user@{server}/{name}"));
        // A busy machine can take long to open many connections at once.
        setup.limits.connection_timeout = MINUTE;
        setup
    }

    async fn allow_schemas(&self) {
        let name = &self.name;
        let grant = format!("GRANT CREATE ON DATABASE {name} TO {name}");
        execute(&url(), &grant).await;
    }

    async fn forbid_schemas(&self) {
        let name = &self.name;
        let revoke = format!("REVOKE CREATE ON DATABASE {name} FROM {name}");
        execute(&url(), &revoke).await;
    }

    /// Creates the schema for the user, as an administrator.
    async fn create_schema(&self) {
        let (url, name) = (url(), &self.name);
        let (server, _) = url.rsplit_once('/').unwrap();
        let schema = format!("CREATE SCHEMA durable AUTHORIZATION {name}");
        execute(&format!("{server}/{name}"), &schema).await;
    }

    async fn remove(self) {
        let name = self.name;
        execute(&url(), &format!("DROP DATABASE {name} WITH (FORCE)")).await;
        execute(&url(), &format!("DROP ROLE {name}")).await;
    }
}

async fn execute(url: &str, statement: &str) {
    let mut connection = AsyncPgConnection::establish(url).await.unwrap();
    connection.batch_execute(statement).await.unwrap();
}

/// Returns whether Postgres closes all connections with this name within 30 s.
async fn are_closed(name: &str) -> bool {
    let mut connection = AsyncPgConnection::establish(&url()).await.unwrap();
    let closed = async {
        while count_connections(&mut connection, name).await > 0 {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(30), closed).await.is_ok()
}

async fn count_connections(connection: &mut AsyncPgConnection, name: &str) -> usize {
    let named = format!("SELECT FROM pg_stat_activity WHERE application_name = '{name}'");
    diesel::sql_query(named).execute(connection).await.unwrap()
}

#[derive(QueryableByName)]
struct Name {
    #[diesel(sql_type = Text)]
    name: String,
}

/// Every table in the database, except those of Postgres itself.
async fn tables() -> Vec<String> {
    let mut connection = AsyncPgConnection::establish(&url()).await.unwrap();
    let tables = diesel::sql_query(
        "SELECT schemaname || '.' || tablename AS name FROM pg_tables
        WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY name",
    );
    let tables: Vec<Name> = tables.load(&mut connection).await.unwrap();
    tables.into_iter().map(|table| table.name).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_again_changes_nothing() {
    let setup = Setup::new().migrate().await;

    let actual = setup.postgres.migrate().await.unwrap();

    let expected = Vec::<String>::new();
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_again_does_not_need_the_privilege_to_create_schemas() {
    let database = EmptyDatabase::create().await;
    database.allow_schemas().await;
    let setup = database.setup().migrate().await;
    database.forbid_schemas().await;

    let actual = setup.postgres.migrate().await;

    database.remove().await;
    assert_eq!(actual.unwrap(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_can_use_a_schema_that_an_administrator_created() {
    let database = EmptyDatabase::create().await;
    database.create_schema().await;

    let actual = database.setup().connect().postgres.migrate().await;

    database.remove().await;
    assert!(!actual.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn only_one_of_several_first_runs_migrates() {
    let database = EmptyDatabase::create().await;
    database.allow_schemas().await;
    let mut runs = JoinSet::new();
    for _ in 0..8 {
        let setup = database.setup();
        runs.spawn(async move { setup.connect().postgres.migrate().await });
    }

    let results = runs.join_all().await;

    database.remove().await;
    let migrated = results.into_iter().map(Result::unwrap);
    let actual = migrated.filter(|applied| !applied.is_empty()).count();
    assert_eq!(actual, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_keeps_to_its_own_schema() {
    Setup::new().migrate().await;

    let actual = tables().await;

    let expected = [
        "durable.__diesel_schema_migrations",
        "durable.events",
        "durable.instances",
        "durable.tasks",
    ];
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn an_unreachable_database_fails_on_use_not_on_creation() {
    let setup = Setup::new().url(UNREACHABLE).connect();

    let actual = setup.claim().await;

    assert!(matches!(actual, Err(Error::Connection(_))), "{actual:?}");
}

#[tokio::test]
async fn an_unreachable_database_does_not_reveal_the_password() {
    let setup = Setup::new().url(UNREACHABLE).connect();

    let actual = format!("{:?}", setup.claim().await);

    assert!(!actual.contains("hunter2"), "{actual}");
}

#[test]
fn an_invalid_url_is_rejected_without_quoting_it() {
    let Setup { url, limits } = Setup::new().url("postgres://app:hunter2@localhost:port/app");

    let actual = Postgres::new(&url, limits).err().map(|e| e.to_string());

    let expected = Some("the database URL is not a valid Postgres connection string".into());
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_operation_is_limited() {
    let timeout = Duration::from_secs(2);
    let setup = Setup::new().operation_timeout(timeout).migrate().await;
    // Leaves a connection in the pool, so that the time limit ends a query below.
    setup.create_another_in_time().await;
    let _transaction = setup.create_elsewhere().await;

    let actual = setup.create().await;

    assert!(matches!(actual, Err(Error::Timeout)), "{actual:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_connection_of_a_slow_operation_is_replaced() {
    let timeout = Duration::from_secs(2);
    let setup = Setup::new().operation_timeout(timeout).migrate().await;
    setup.create_another_in_time().await;
    let _transaction = setup.create_elsewhere().await;
    setup.create_until_timeout().await;

    // The only connection of the pool would still wait for the transaction.
    let actual = setup.create_another_in_time().await;

    let expected = Outcome::Applied;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_connection_of_a_slow_operation_does_not_go_back_to_the_pool() {
    let name = Uuid::new_v4().to_string();
    let timeout = Duration::from_secs(2);
    let setup = Setup::new().connection_name(&name);
    let setup = setup.operation_timeout(timeout).migrate().await;
    setup.create_another_in_time().await;
    let mut transaction = setup.create_elsewhere().await;
    let open = count_connections(&mut transaction.connection, &name).await;
    setup.create_until_timeout().await;
    // Postgres notices a closed connection only once its statement ends.
    transaction.roll_back().await;

    // The pool is not used again, as it would then replace a broken connection itself.
    let closed = are_closed(&name).await;

    let actual = (open > 0, closed);
    let expected = (true, true);
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_can_be_renewed_while_the_result_waits_for_the_instance() {
    let setup = Setup::new().max_connections(2).migrate().await;
    let task = setup.create_and_claim().await;
    let transaction = setup.lock_elsewhere().await;

    let actual = setup.complete_and_renew(&task, transaction).await;

    let expected = (Outcome::Applied, Some(true));
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_commit_does_not_block_the_instance_for_others() {
    let setup = Setup::new().migrate().await;
    let mut transaction = setup.create_elsewhere().await;
    transaction.cancel_once_blocked(setup.create()).await;
    transaction.roll_back().await;

    let actual = setup.another_process().create().await;

    // A conflict is fine: then the cancelled commit was stored.
    let is_expected = matches!(actual, Ok(Outcome::Applied | Outcome::Conflict));
    assert!(is_expected, "{actual:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_stop_does_not_block_the_instance_for_others() {
    let setup = Setup::new().migrate().await;
    setup.create().await.unwrap();
    let mut transaction = setup.lock_elsewhere().await;
    transaction.cancel_once_blocked(setup.stop()).await;
    transaction.roll_back().await;

    let actual = setup.another_process().stop().await.unwrap();

    // The cancelled stop never got to its COMMIT, so the instance still ran.
    let expected = true;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn many_cancelled_operations_do_not_use_up_the_pool() {
    let setup = Setup::new().migrate().await;
    let transaction = setup.create_elsewhere().await;
    setup.give_up_creating_many_times().await;
    transaction.roll_back().await;

    let actual = setup.create().await.unwrap();

    let expected = Outcome::Applied;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operation_can_have_no_time_limit() {
    let setup = Setup::new().operation_timeout(Duration::MAX);
    let setup = setup.migrate().await;

    let actual = setup.create().await.unwrap();

    let expected = Outcome::Applied;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_opens_although_each_caller_gives_up_before() {
    Setup::new().migrate().await;
    let proxy = SlowProxy::start(Duration::from_secs(2)).await;
    let setup = Setup::new().url(&proxy.url);
    let setup = setup.operation_timeout(Duration::from_secs(1)).connect();

    let actual = setup.create_another_in_time().await;

    let expected = Outcome::Applied;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn callers_that_give_up_do_not_open_more_connections() {
    let proxy = SlowProxy::start(MINUTE).await;
    let setup = Setup::new().url(&proxy.url).max_connections(2);
    let setup = setup.operation_timeout(Duration::from_secs(1)).connect();
    setup.create_many_until_timeout().await;
    setup.create_until_timeout().await;

    let actual = proxy.opened.load(Relaxed);

    let expected = 2;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_does_not_wait_for_a_slow_connection_after_its_time_limit() {
    let proxy = SlowProxy::start(MINUTE).await;
    let setup = Setup::new().url(&proxy.url);
    let setup = setup.operation_timeout(Duration::from_secs(1)).connect();

    // Less than the time limit for connecting.
    let actual = timeout(Duration::from_secs(4), setup.create()).await;

    assert!(matches!(actual, Ok(Err(Error::Timeout))), "{actual:?}");
}
