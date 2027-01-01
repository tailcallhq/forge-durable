use std::time::Duration;

use deadpool::Runtime;
use diesel::QueryResult;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::{Object, Pool};
use diesel_async::{AsyncMigrationHarness, AsyncPgConnection, SimpleAsyncConnection};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use scopeguard::{ScopeGuard, guard};
use tokio::time::{Instant, timeout};

use crate::error::{Error, InvalidDatabaseUrl};

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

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
        let connection = timeout(self.operation_timeout, self.pool.get())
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
}
