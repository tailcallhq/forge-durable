use std::time::Duration;

use durable::{Cmd, Failure, Program};
use serde::{Deserialize, Serialize};

/// Asks a new user to confirm an email address, reminds them once, and gives up if
/// they never do.
pub struct Signups {
    pub remind_after: Duration,
    pub expire_after: Duration,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum Signup {
    #[default]
    New,
    Waiting {
        email: String,
    },
    Confirmed {
        email: String,
    },
    Expired,
    Undeliverable {
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub enum Event {
    Requested { email: String },
    Confirmed,
    ReminderDue,
    ExpiryDue,
    NotSent { mail: Mail, reason: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Command {
    Send { mail: Mail, to: String },
    Remind,
    Expire,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Mail {
    Confirmation,
    Reminder,
    Welcome,
}

impl Program for Signups {
    type State = Signup;
    type Event = Event;
    type Command = Command;

    fn name(&self) -> &str {
        "signup"
    }

    fn update(&self, event: Event, state: Signup) -> (Cmd<Command>, Signup) {
        match (event, state) {
            (Event::Requested { email }, Signup::New) => {
                let cmd = Cmd::batch([
                    send(Mail::Confirmation, &email),
                    Cmd::run(Command::Remind).after(self.remind_after),
                    Cmd::run(Command::Expire).after(self.expire_after),
                ]);
                (cmd, Signup::Waiting { email })
            }
            (Event::Confirmed, Signup::Waiting { email }) => {
                (send(Mail::Welcome, &email), Signup::Confirmed { email })
            }
            (Event::ReminderDue, Signup::Waiting { email }) => {
                (send(Mail::Reminder, &email), Signup::Waiting { email })
            }
            (Event::ExpiryDue, Signup::Waiting { .. }) => (Cmd::none(), Signup::Expired),
            (
                Event::NotSent {
                    mail: Mail::Confirmation,
                    reason,
                },
                Signup::Waiting { .. },
            ) => (Cmd::none(), Signup::Undeliverable { reason }),
            // Such as a timer that ends after the confirmation: timers cannot be
            // cancelled. A lost reminder or welcome changes nothing either.
            (_, state) => (Cmd::none(), state),
        }
    }

    fn failed(&self, command: Command, failure: Failure) -> Event {
        match command {
            Command::Send { mail, .. } => Event::NotSent {
                mail,
                reason: match failure {
                    Failure::Failed(message) => message,
                    Failure::Interrupted => "interrupted".into(),
                },
            },
            // The time has come all the same.
            Command::Remind => Event::ReminderDue,
            Command::Expire => Event::ExpiryDue,
        }
    }
}

fn send(mail: Mail, to: &str) -> Cmd<Command> {
    Cmd::run(Command::Send {
        mail,
        to: to.into(),
    })
}
