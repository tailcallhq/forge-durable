/// `B` is the error of the [`crate::Backend`].
#[derive(Debug, thiserror::Error)]
pub enum Error<B: std::error::Error + 'static> {
    /// After a failed commit the outcome can be unknown: see [`crate::Engine::send`].
    #[error("the durable backend failed")]
    Backend(#[source] B),
    #[error("could not encode a state or command as JSON")]
    Encode(#[source] serde_json::Error),
    /// The program's types no longer fit what an earlier release stored.
    #[error("could not decode a stored state or command")]
    Decode(#[source] serde_json::Error),
}
