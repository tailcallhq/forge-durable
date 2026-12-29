use std::time::Duration;

use deadpool::Runtime;
use diesel::QueryResult;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::{Object, Pool};
use diesel_async::{AsyncMigrationHarness, AsyncPgConnection, SimpleAsyncConnection};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use tokio::time::{Instant, timeout_at};

use crate::error::{Error, InvalidDatabaseUrl};

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

/// The key of the lock is arbitrary; it makes a second migration run wait for the
/// first. The search path puts Diesel's list of migrations into the schema as well,
/// so that it cannot mix them up with the migrations of the application.
const PREPARE_MIGRATIONS: &str = "
    SELECT pg_advisory_lock(4097115283);
    CREATE SCHEMA IF NOT EXISTS durable;
    SET search_path TO durable;";

/// Of the connections of a [`crate::Postgres`].
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Of a whole operation: getting a connection plus the queries. Migrations do
    /// not have this limit.
    pub operation_timeout: Duration,
    /// Of each single step of getting a connection. It does not bound the
    /// total: the pool checks idle connections one after another.
    pub connection_timeout: Duration,
    pub max_connections: usize,
}

#[derive(Clone)]
pub struct Database {
    pool: Pool<AsyncPgConnection>,
    operation_timeout: Duration,
}

impl Database {
    pub fn new(url: &str, limits: Limits) -> Result<Self, InvalidDatabaseUrl> {
        url.parse::<tokio_postgres::Config>()
            .map_err(|_| InvalidDatabaseUrl)?;

        let pool = Pool::builder(AsyncDieselConnectionManager::new(url))
            .runtime(Runtime::Tokio1)
            .max_size(limits.max_connections)
            .wait_timeout(Some(limits.connection_timeout))
            .create_timeout(Some(limits.connection_timeout))
            .recycle_timeout(Some(limits.connection_timeout))
            .build()
            .expect("a pool with a runtime always builds");
        Ok(Self {
            pool,
            operation_timeout: limits.operation_timeout,
        })
    }

    pub async fn migrate(&self) -> Result<Vec<String>, Error> {
        let connection = self.pool.get().await?;
        // Taken out of the pool so that it closes afterwards, on failure too, which
        // releases the lock and forgets the search path.
        let mut connection = Object::take(connection);
        connection
            .batch_execute(PREPARE_MIGRATIONS)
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
    /// [`Error::Timeout`] the outcome is unknown: Postgres may still complete the
    /// statement, so a write may have been stored.
    pub async fn run<T>(
        &self,
        queries: impl AsyncFnOnce(&mut AsyncPgConnection) -> QueryResult<T>,
    ) -> Result<T, Error> {
        let deadline = Instant::now() + self.operation_timeout;
        let mut connection = timeout_at(deadline, self.pool.get())
            .await
            .map_err(|_| Error::Timeout)??;

        let outcome = timeout_at(deadline, queries(&mut connection)).await;
        let Ok(result) = outcome else {
            // Closed instead of reused: the statement may still be running on
            // it, and would hold up the next operation.
            drop(Object::take(connection));
            return Err(Error::Timeout);
        };
        result.map_err(Error::Query)
    }
}
