/// Messages name a variable, but never include its value.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the environment variable {0} is missing")]
    Missing(String),
    #[error("the environment variable {0} is invalid")]
    Invalid(String),
    #[error(transparent)]
    DatabaseUrl(#[from] durable_postgres::InvalidDatabaseUrl),
    #[error(transparent)]
    Http(#[from] durable_http::Error),
    #[error("could not listen for the signal to stop")]
    Signal(#[source] std::io::Error),
}

/// Neither `google` nor `none`.
#[derive(Debug, thiserror::Error)]
#[error("unknown kind of identity")]
pub struct UnknownIdentity;
