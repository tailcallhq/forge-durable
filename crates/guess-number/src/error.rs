/// Why the game could not run in two processes.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("usage: {0}")]
    Usage(&'static str),
    #[error(transparent)]
    Http(#[from] durable_http::Error),
    #[error("could not listen")]
    Listen(#[from] std::io::Error),
}
