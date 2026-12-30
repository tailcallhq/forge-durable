use reqwest::StatusCode;

/// Why a delivery, or the setup for it, failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("could not set up an HTTP client")]
    Client(#[source] reqwest::Error),
    /// The program registered something else.
    #[error("the address of the program is not an http or https URL: {0:?}")]
    Address(Option<String>),
    #[error("could not get an ID token from the metadata server")]
    Identity(#[source] reqwest::Error),
    #[error("could not reach the service of the program")]
    Request(#[source] reqwest::Error),
    #[error("the service of the program answered {0}")]
    Status(StatusCode),
}
