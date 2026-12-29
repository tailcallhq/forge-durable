use signup_handler::{Mailer, Message};

use crate::error::Rejected;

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
