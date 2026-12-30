use std::io;

/// Why the game could not run as a service.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("could not use the store")]
    Store(#[from] durable::Error<durable_json::Error>),
    #[error("could not serve")]
    Serve(#[from] io::Error),
}
