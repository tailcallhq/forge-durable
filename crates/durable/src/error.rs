/// `D` is the error of the [`crate::Driver`].
#[derive(Debug, thiserror::Error)]
pub enum Error<D: std::error::Error + 'static> {
    /// After a failed commit the outcome can be unknown: see [`crate::Engine::send`].
    #[error("the durable driver failed")]
    Driver(#[source] D),
    #[error("could not encode a state or command as JSON")]
    Encode(#[source] serde_json::Error),
    /// The program's types no longer fit what an earlier release stored.
    #[error("could not decode a stored state or command")]
    Decode(#[source] serde_json::Error),
}
