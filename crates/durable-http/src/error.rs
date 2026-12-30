use reqwest::StatusCode;

/// Why a call to a service or to the worker, or the setup for it, failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("could not set up an HTTP client")]
    Client(#[source] reqwest::Error),
    #[error("could not get an ID token from the metadata server")]
    Identity(#[source] reqwest::Error),
    #[error("the HTTP request failed")]
    Request(#[source] reqwest::Error),
    #[error("the other side answered {0}")]
    Status(StatusCode),
    #[error("could not encode or decode JSON")]
    Json(#[source] serde_json::Error),
}

impl Error {
    /// Whether the other side certainly did not start on the request.
    pub fn is_refused(&self) -> bool {
        match self {
            Self::Client(_) | Self::Identity(_) => true,
            Self::Request(error) => error.is_connect(),
            // A server error is also what a proxy answers when it loses the service.
            Self::Status(status) => !status.is_server_error(),
            Self::Json(_) => false,
        }
    }
}
