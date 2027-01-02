use std::time::Duration;

/// Of the connections of a [`crate::Postgres`].
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Of a whole operation: getting a connection plus the queries. Migrations do
    /// not have this limit. Keep it at a third of `WorkerOptions::lease` or less, or a
    /// worker can lose a lease to a single slow call.
    pub operation_timeout: Duration,
    /// Of each single step of getting a connection, not of their total. An attempt to connect
    /// can keep its place in the pool for this long, also after its operation timed out. So use
    /// `operation_timeout` or less, or less than half to also survive a silent connection.
    pub connection_timeout: Duration,
    /// A running migration uses one of them. With only one, other operations wait for the
    /// migration, and can fail with [`crate::Error::Timeout`].
    pub max_connections: usize,
}
