/// `S` is the error of the [`crate::Storage`].
#[derive(Debug, thiserror::Error)]
pub enum Error<S: std::error::Error + 'static> {
    /// After a failed commit the outcome can be unknown: see [`crate::Engine::send`].
    #[error("the durable storage failed")]
    Storage(#[source] S),
    /// The event was not applied, as the instance is stopped: see
    /// [`crate::Engine::stop`].
    #[error("the instance is stopped")]
    Stopped,
    #[error("could not encode a state or command as JSON")]
    Encode(#[source] serde_json::Error),
    /// The program's types no longer fit what an earlier release stored.
    #[error("could not decode a stored state or command")]
    Decode(#[source] serde_json::Error),
}

/// Why a cron expression and a time zone make no [`crate::Schedule`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid schedule: {reason}")]
pub struct InvalidSchedule {
    pub reason: String,
}
