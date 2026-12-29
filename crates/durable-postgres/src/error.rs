use diesel::ConnectionError;
use diesel_async::pooled_connection::deadpool::PoolError;
use uuid::Uuid;

/// Deliberately has no detail: the parser's message can quote the URL, and
/// the URL holds a password.
#[derive(Debug, thiserror::Error)]
#[error("the database URL is not a valid Postgres connection string")]
pub struct InvalidDatabaseUrl;

/// Why an operation on the database failed. Never includes the database URL.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The outcome is unknown: a write may still have been stored.
    #[error("the database did not answer in time")]
    Timeout,
    #[error("could not connect to the database")]
    Connection(#[source] ConnectionError),
    /// The pool failed for a reason of its own, for example because it is closed.
    #[error("could not connect to the database")]
    Pool(#[source] PoolError),
    #[error("the database query failed")]
    Query(#[source] diesel::result::Error),
    /// Only from [`crate::Postgres::migrate`]. Diesel erases the type of this
    /// error, so only its message is left.
    #[error("{0}")]
    Migration(String),
    /// The row breaks a rule that `durable` enforces.
    #[error("the stored task {0} is invalid")]
    InvalidStoredTask(Uuid),
}

/// Takes the cause out of the pool's errors, whose messages would repeat it.
impl From<PoolError> for Error {
    fn from(error: PoolError) -> Self {
        use diesel_async::pooled_connection::PoolError as ManagerError;

        match error {
            PoolError::Timeout(_) => Self::Timeout,
            PoolError::Backend(ManagerError::ConnectionError(cause)) => Self::Connection(cause),
            other => Self::Pool(other),
        }
    }
}
