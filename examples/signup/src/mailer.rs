use std::future::Future;

use uuid::Uuid;

use crate::error::Rejected;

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

/// Prints mail instead of sending it. Replace it with a client of your mail service.
pub struct Console;

impl Mailer for Console {
    type Error = Rejected;

    async fn deliver(&self, message: Message) -> Result<(), Rejected> {
        let Message { to, subject, .. } = message;
        // To show what happens when mail keeps failing.
        if to.ends_with("@bounce.example") {
            println!("mail to {to} failed: {subject}");
            return Err(Rejected { address: to });
        }
        println!("mail to {to}: {subject}");
        Ok(())
    }
}
