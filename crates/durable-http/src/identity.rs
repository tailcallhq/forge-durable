use std::time::Duration;

use reqwest::{Client, Url};

use crate::Error;

/// How a worker and a service prove to each other who they are.
#[derive(Debug, Clone)]
pub enum Identity {
    /// It does not. Only for development: see [`crate::Access::Anyone`].
    Anonymous,
    Google(GoogleIdentity),
}

/// ID tokens of the service account that the process runs as on Google Cloud.
#[derive(Debug, Clone)]
pub struct GoogleIdentity {
    client: Client,
    metadata_url: Url,
}

/// Where Google Cloud gives a process its ID tokens.
pub const GOOGLE_METADATA_URL: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity";

impl GoogleIdentity {
    /// `metadata_url` is [`GOOGLE_METADATA_URL`], except in tests.
    pub fn new(metadata_url: Url, timeout: Duration) -> Result<Self, Error> {
        // A proxy would answer with its own identity.
        let client = Client::builder().no_proxy().timeout(timeout).build();
        Ok(Self {
            client: client.map_err(Error::Client)?,
            metadata_url,
        })
    }

    /// The metadata server keeps a token until shortly before it expires, so this does
    /// not need to.
    pub async fn token(&self, audience: &str) -> Result<String, Error> {
        let request = self
            .client
            .get(self.metadata_url.clone())
            .header("Metadata-Flavor", "Google")
            // Only the full format names the service account.
            .query(&[("audience", audience), ("format", "full")]);
        let answer = request.send().await.and_then(|a| a.error_for_status());
        let token = answer.map_err(Error::Identity)?.text().await;
        token.map_err(Error::Identity)
    }
}
