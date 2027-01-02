use std::sync::Arc;
use std::time::Duration;

use deadpool::Runtime;
use diesel::sql_types::Text;
use diesel::{ConnectionError, ConnectionResult, QueryResult, sql_query};
use diesel_async::pooled_connection::deadpool::{Object, Pool, PoolError};
use diesel_async::pooled_connection::{AsyncDieselConnectionManager, ManagerConfig};
use diesel_async::{
    AsyncConnection, AsyncMigrationHarness, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection,
};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use scopeguard::{ScopeGuard, guard};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout};

use crate::error::{Error, InvalidDatabaseUrl};
use crate::limits::Limits;

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

#[derive(Clone)]
pub struct Database {
    /// Only used with one of the `places`, so it never makes anyone wait.
    pool: Pool<AsyncPgConnection>,
    /// One for each connection that may be open.
    places: Arc<Semaphore>,
    operation_timeout: Duration,
    connection_timeout: Duration,
}

impl Database {
    pub fn new(url: &str, limits: Limits) -> Result<Self, InvalidDatabaseUrl> {
        url.parse::<tokio_postgres::Config>()
            .map_err(|_| InvalidDatabaseUrl)?;

        let silence = limits.operation_timeout;
        let mut config = ManagerConfig::default();
        config.custom_setup = Box::new(move |url| Box::pin(open(url, silence)));
        let pool = Pool::builder(AsyncDieselConnectionManager::new_with_config(url, config))
            .runtime(Runtime::Tokio1)
            .max_size(limits.max_connections)
            .create_timeout(Some(limits.connection_timeout))
            .recycle_timeout(Some(limits.connection_timeout))
            .build()
            .expect("a pool with a runtime always builds");
        Ok(Self {
            pool,
            places: Arc::new(Semaphore::new(limits.max_connections)),
            operation_timeout: limits.operation_timeout,
            connection_timeout: limits.connection_timeout,
        })
    }

    pub async fn migrate(&self) -> Result<Vec<String>, Error> {
        let (connection, _place) = self.connect().await?;
        // Taken out of the pool so that it closes afterwards, on failure too, which
        // releases the lock and forgets the search path.
        let mut connection = Object::take(connection);
        connection
            .batch_execute(include_str!("../sql/prepare_migrations.sql"))
            .await
            .map_err(Error::Query)?;

        let applied = AsyncMigrationHarness::new(connection)
            .run_pending_migrations(MIGRATIONS)
            .map_err(|error| Error::Migration(error.to_string()))?
            .iter()
            .map(ToString::to_string)
            .collect();
        Ok(applied)
    }

    /// Runs the queries of one operation on a connection, within a time limit. After
    /// [`Error::Timeout`], or if the caller drops the future, the outcome is unknown:
    /// Postgres may still complete the statement, so a write may have been stored.
    pub async fn run<T>(
        &self,
        queries: impl AsyncFnOnce(&mut AsyncPgConnection) -> QueryResult<T>,
    ) -> Result<T, Error> {
        let started_at = Instant::now();
        let (connection, _place) = timeout(self.operation_timeout, self.connect())
            .await
            .map_err(|_| Error::Timeout)??;
        // Closed instead of reused if the queries do not end, also when the caller
        // drops this future: a statement may still run, or a transaction be open.
        let mut connection = guard(connection, |unfinished| drop(Object::take(unfinished)));

        let left = self.operation_timeout.saturating_sub(started_at.elapsed());
        let result = timeout(left, queries(&mut connection))
            .await
            .map_err(|_| Error::Timeout)?;
        drop(ScopeGuard::into_inner(connection)); // Back to the pool.
        result.map_err(Error::Query)
    }

    /// Takes a connection from the pool or opens one. Drop it before its place.
    async fn connect(&self) -> Result<(Object<AsyncPgConnection>, OwnedSemaphorePermit), Error> {
        let place = timeout(self.connection_timeout, self.places.clone().acquire_owned())
            .await
            .map_err(|_| Error::Timeout)?
            .expect("nothing closes the semaphore");

        // In a task of its own, which goes on if the caller gives up, and then leaves the
        // connection in the pool. Otherwise, callers with too little time left would each
        // start to connect from the beginning, and none would ever get a connection.
        let pool = self.pool.clone();
        let connecting = tokio::spawn(async move { Ok((pool.get().await?, place)) });
        // Only fails if the runtime is shutting down, or if the task panicked.
        connecting.await.map_err(|_| PoolError::Closed)?
    }
}

/// Opens a connection for the pool, which limits the time of all of it. Postgres ends a
/// transaction on it after this much silence. That never cuts off an operation with the
/// same time limit, as its caller has given up by then.
async fn open(url: &str, silence: Duration) -> ConnectionResult<AsyncPgConnection> {
    // Rounded up, as 0 would mean no limit. The longest limit is about 24 days.
    let millis = i32::try_from(silence.as_millis()).unwrap_or(i32::MAX);
    let millis = millis.saturating_add(1).to_string();

    let mut connection = AsyncPgConnection::establish(url).await?;
    sql_query(include_str!("../sql/limit_transactions.sql"))
        .bind::<Text, _>(millis)
        .execute(&mut connection)
        .await
        .map_err(ConnectionError::CouldntSetupConfiguration)?;
    Ok(connection)
}
