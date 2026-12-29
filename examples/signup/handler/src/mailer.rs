use std::future::Future;

use uuid::Uuid;

/// The service that delivers mail.
pub trait Mailer: Send + Sync + 'static {
    type Error: std::error::Error + Send;

    /// An error means that it is worth another try.
    fn deliver(&self, message: Message) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// The same when a message is sent again, for example after a crash. Mail services
    /// that accept such a key then deliver it once.
    pub idempotency_key: Uuid,
    pub to: String,
    pub subject: &'static str,
}
