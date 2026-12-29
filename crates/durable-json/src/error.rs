use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// After a failed write the outcome is unknown: it may have been stored.
    #[error("could not read or write the JSON file")]
    Io(#[from] std::io::Error),
    #[error("the file does not hold what this library writes")]
    Decode(#[source] serde_json::Error),
    #[error("could not encode the content of the file")]
    Encode(#[source] serde_json::Error),
    /// A state or command of the commit.
    #[error("a state or command is not valid JSON")]
    NotJson(#[source] serde_json::Error),
    #[error("the stored task {0} has an invalid owner or instance id")]
    InvalidStoredTask(Uuid),
}
