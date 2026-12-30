/// `S` is the error of the [`crate::Storage`], and `R` that of the [`crate::Rules`].
#[derive(Debug, thiserror::Error)]
pub enum Error<S: std::error::Error + 'static, R: std::error::Error + 'static = serde_json::Error> {
    /// After a failed commit the outcome can be unknown: see [`crate::Engine::send`].
    #[error("the durable storage failed")]
    Storage(#[source] S),
    /// For a [`crate::Program`] in this process: its types do not fit JSON, or no longer
    /// fit what an earlier release stored.
    #[error("the program could not apply an event")]
    Rules(#[source] R),
    /// The program's types no longer fit what an earlier release stored.
    #[error("could not decode a stored state")]
    State(#[source] serde_json::Error),
}
