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
    /// Names the program.
    #[error("the program {0} needs a caller, the service account that sends its events")]
    NoCaller(String),
    #[error("could not create or update the tables")]
    Migrate(#[source] durable_postgres::Error),
    #[error("could not listen for events")]
    Listen(#[source] std::io::Error),
    #[error("could not listen for the signal to stop")]
    Signal(#[source] std::io::Error),
}

/// Neither `google` nor `none`.
#[derive(Debug, thiserror::Error)]
#[error("unknown kind of identity")]
pub struct UnknownIdentity;

/// Not a JSON list of programs, or one with a repeated or unusable id or URL.
#[derive(Debug, thiserror::Error)]
#[error("invalid list of programs")]
pub struct InvalidPrograms;
