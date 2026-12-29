#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the email address must be 1 to 200 visible ASCII characters")]
    InvalidEmail,
    #[error(transparent)]
    Engine(#[from] durable::Error<durable_json::Error>),
}

#[derive(Debug, thiserror::Error)]
#[error("{address} does not accept mail")]
pub struct Rejected {
    pub address: String,
}
