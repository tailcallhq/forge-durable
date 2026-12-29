use durable::{Handler, Task};
use signup::{Command, Event, Mail, Signups};

use crate::{Mailer, Message};

pub struct SignupHandler<M> {
    mailer: M,
}

impl<M> SignupHandler<M> {
    pub fn new(mailer: M) -> Self {
        Self { mailer }
    }
}

impl<M: Mailer> Handler<Signups> for SignupHandler<M> {
    type Error = M::Error;

    async fn handle(&self, task: Task<Command>) -> Result<Option<Event>, M::Error> {
        match task.command {
            Command::Send { mail, to } => {
                let message = Message {
                    idempotency_key: task.id,
                    to,
                    subject: subject(mail),
                };
                self.mailer.deliver(message).await?;
                Ok(None)
            }
            // The engine did the waiting.
            Command::Remind => Ok(Some(Event::ReminderDue)),
            Command::Expire => Ok(Some(Event::ExpiryDue)),
        }
    }
}

fn subject(mail: Mail) -> &'static str {
    match mail {
        Mail::Confirmation => "Confirm your email address",
        Mail::Reminder => "Reminder: confirm your email address",
        Mail::Welcome => "Welcome!",
    }
}
