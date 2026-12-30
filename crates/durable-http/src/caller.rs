use std::time::Duration;

use reqwest::header::AUTHORIZATION;
use reqwest::redirect::Policy;
use reqwest::{Client, Response, StatusCode, Url};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Error, Identity};

/// Sends requests that prove who sends them.
#[derive(Debug, Clone)]
pub struct Caller {
    client: Client,
    identity: Identity,
}

impl Caller {
    pub fn new(identity: Identity, connect_timeout: Duration) -> Result<Self, Error> {
        let client = Client::builder()
            .connect_timeout(connect_timeout)
            // The token is only for this URL.
            .redirect(Policy::none())
            .build()
            .map_err(Error::Client)?;
        Ok(Self { client, identity })
    }

    /// The timeout includes reading the answer, which has the status 200 or 204.
    pub async fn post(
        &self,
        url: Url,
        body: &impl Serialize,
        timeout: Duration,
    ) -> Result<Response, Error> {
        let audience = url.origin().ascii_serialization();
        let mut request = self.client.post(url).timeout(timeout).json(body);
        if let Identity::Google(google) = &self.identity {
            let token = google.token(&audience).await?;
            // Cloud Run checks the second one if there is one, and then passes the first
            // one on with its signature, which the other side needs to check it too.
            request = request
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .header("X-Serverless-Authorization", format!("Bearer {token}"));
        }
        let answer = request.send().await.map_err(Error::Request)?;
        match answer.status() {
            StatusCode::OK | StatusCode::NO_CONTENT => Ok(answer),
            status => Err(Error::Status(status)),
        }
    }

    pub async fn ask<T: DeserializeOwned>(
        &self,
        url: Url,
        body: &impl Serialize,
        timeout: Duration,
    ) -> Result<T, Error> {
        let answer = self.post(url, body, timeout).await?;
        let answer = answer.bytes().await.map_err(Error::Request)?;
        serde_json::from_slice(&answer).map_err(Error::Json)
    }
}

/// The URL with one more part at the end of its path.
pub fn join(url: &Url, part: &str) -> Url {
    let mut joined = url.clone();
    let path = format!("{}/{part}", url.path().trim_end_matches('/'));
    joined.set_path(&path);
    joined
}
