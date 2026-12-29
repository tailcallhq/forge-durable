#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("DATABASE_URL must name a Postgres database")]
    MissingDatabaseUrl(#[source] std::env::VarError),
    #[error(transparent)]
    InvalidDatabaseUrl(#[from] durable_postgres::InvalidDatabaseUrl),
    #[error("could not apply the migrations")]
    Migration(#[source] durable_postgres::Error),
    #[error("the email address must be 1 to 200 visible ASCII characters")]
    InvalidEmail,
    #[error(transparent)]
    Engine(#[from] durable::Error<durable_postgres::Error>),
}

#[derive(Debug, thiserror::Error)]
#[error("{address} does not accept mail")]
pub struct Rejected {
    pub address: String,
}
