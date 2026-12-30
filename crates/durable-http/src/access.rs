use std::sync::Arc;
use std::time::Duration;

use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
// Only for its features: see the root Cargo.toml.
use jsonwebtoken as _;
use jwks_client_rs::JwksClient;
use jwks_client_rs::source::WebSource;
use reqwest::Url;
use serde::Deserialize;

use crate::Error;

/// Who may call: the worker in a service, and a service in the worker.
#[derive(Clone)]
pub enum Access {
    /// Whoever can reach it can run any command and send any event for any user. Only
    /// for development.
    Anyone,
    Google(GoogleAccess),
}

/// Only a process that runs as one service account of Google Cloud.
#[derive(Clone)]
pub struct GoogleAccess {
    keys: Arc<JwksClient<WebSource>>,
    audience: String,
    caller_email: String,
}

/// Every setting of [`GoogleAccess`], without defaults.
#[derive(Debug, Clone)]
pub struct GoogleAccessOptions {
    /// The URL that the caller uses, without its path, such as
    /// `https://harness-abc.run.app`.
    pub audience: String,
    /// The service account of the caller.
    pub caller_email: String,
    /// The keys of Google: [`GOOGLE_KEYS_URL`], except in tests.
    pub keys_url: Url,
    pub keys_timeout: Duration,
    /// How long it uses the keys before it fetches them again. For a new key it does so
    /// at once.
    pub keys_max_age: Duration,
}

/// Where Google publishes the keys that sign its ID tokens.
pub const GOOGLE_KEYS_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";

const GOOGLE_ISSUERS: [&str; 2] = ["https://accounts.google.com", "accounts.google.com"];

#[derive(Deserialize)]
struct Claims {
    iss: String,
    #[serde(default)]
    email: String,
    #[serde(default)]
    email_verified: bool,
}

impl GoogleAccess {
    pub fn new(options: GoogleAccessOptions) -> Result<Self, Error> {
        let source = WebSource::builder()
            .with_timeout(options.keys_timeout)
            .with_connect_timeout(options.keys_timeout)
            .build(options.keys_url)
            .map_err(Error::Client)?;
        let keys = JwksClient::builder()
            .time_to_live(options.keys_max_age)
            .build(source);
        Ok(Self {
            keys: Arc::new(keys),
            audience: options.audience,
            caller_email: options.caller_email,
        })
    }

    async fn allows(&self, token: &str) -> bool {
        // This checks the signature, the expiry and the audience.
        match self.keys.decode::<Claims>(token, &[&self.audience]).await {
            Ok(claims) => {
                GOOGLE_ISSUERS.contains(&claims.iss.as_str())
                    && claims.email_verified
                    && claims.email == self.caller_email
            }
            Err(error) => {
                tracing::warn!(?error, "could not verify the token of a caller");
                false
            }
        }
    }
}

impl Access {
    pub async fn allows(&self, headers: &HeaderMap) -> bool {
        let google = match self {
            Self::Anyone => return true,
            Self::Google(google) => google,
        };
        let header = headers.get(AUTHORIZATION).and_then(|h| h.to_str().ok());
        match header.and_then(|header| header.strip_prefix("Bearer ")) {
            Some(token) => google.allows(token).await,
            None => false,
        }
    }
}
