use std::time::Duration;

use durable::{ClaimedTask, Delivery, Destination, ProgramId};
use reqwest::header::AUTHORIZATION;
use reqwest::redirect::Policy;
use reqwest::{Client, StatusCode, Url};

use crate::wire::Task;
use crate::{Error, Identity};

/// Every setting of [`Http`], without defaults.
#[derive(Debug, Clone, Copy)]
pub struct HttpOptions {
    pub connect_timeout: Duration,
    /// How long the worker waits for the outcome of a task. A command that takes longer
    /// goes on in its service, but no longer counts towards the concurrency of the worker.
    pub timeout: Duration,
}

/// Delivers the tasks of every registered program to the URL that it registered, where
/// [`crate::service`] takes them.
pub struct Http {
    client: Client,
    identity: Identity,
}

impl Http {
    pub fn new(identity: Identity, options: HttpOptions) -> Result<Self, Error> {
        let client = Client::builder()
            .connect_timeout(options.connect_timeout)
            .timeout(options.timeout)
            // The token is only for the registered service.
            .redirect(Policy::none())
            .build()
            .map_err(Error::Client)?;
        Ok(Self { client, identity })
    }
}

impl Destination for Http {
    type Error = Error;

    fn program(&self) -> Option<ProgramId> {
        None
    }

    async fn deliver(&self, task: ClaimedTask) -> Delivery<Error> {
        let Some(url) = task.address.as_deref().and_then(http_url) else {
            return Delivery::Refused(Error::Address(task.address));
        };
        let mut request = self.client.post(url.clone());
        if let Identity::Google(google) = &self.identity {
            let token = match google.token(&audience(&url)).await {
                Ok(token) => token,
                Err(error) => return Delivery::Refused(error),
            };
            // Cloud Run checks the second one if there is one, and then passes the first
            // one on with its signature, which the service needs to check it too.
            request = request
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .header("X-Serverless-Authorization", format!("Bearer {token}"));
        }
        match request.json(&Task::from(task)).send().await {
            Ok(answer) => match answer.status() {
                StatusCode::NO_CONTENT => Delivery::Handled,
                // Also what a proxy answers when it loses the service.
                status if status.is_server_error() => Delivery::Unknown(Error::Status(status)),
                status => Delivery::Refused(Error::Status(status)),
            },
            Err(error) if error.is_connect() => Delivery::Refused(Error::Request(error)),
            Err(error) => Delivery::Unknown(Error::Request(error)),
        }
    }
}

fn http_url(address: &str) -> Option<Url> {
    let url = Url::parse(address).ok()?;
    matches!(url.scheme(), "http" | "https").then_some(url)
}

/// The URL without its path, which is what Cloud Run expects in a token.
fn audience(url: &Url) -> String {
    url.origin().ascii_serialization()
}
