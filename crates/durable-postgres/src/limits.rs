use std::time::Duration;

/// Of the connections of a [`crate::Postgres`].
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Of a whole operation: getting a connection plus the queries. Migrations do
    /// not have this limit. Keep it at a third of `WorkerOptions::lease` or less, or a
    /// worker can lose a lease to a single slow call.
    pub operation_timeout: Duration,
    /// Of each single step of getting a connection, not of their total: the pool checks
    /// idle connections one after another. An attempt to connect gets this long even if
    /// its operation runs out of time, and then serves the next one.
    pub connection_timeout: Duration,
    pub max_connections: usize,
}
