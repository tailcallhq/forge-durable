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

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::{Cmd, Command, Duration, Event, Mail, Program, Signup, Signups};

    const SIGNUPS: Signups = Signups {
        remind_after: Duration::from_secs(1),
        expire_after: Duration::from_secs(2),
    };

    fn waiting() -> Signup {
        let email = "ada@example.com".into();
        Signup::Waiting { email }
    }

    fn send(mail: Mail) -> Cmd<Command> {
        let to = "ada@example.com".into();
        Cmd::run(Command::Send { mail, to })
    }

    #[test]
    fn a_request_sends_a_mail_and_starts_both_timers() {
        let email = "ada@example.com".into();
        let (cmd, state) = SIGNUPS.update(Event::Requested { email }, Signup::New);

        let expected = Cmd::batch([
            send(Mail::Confirmation),
            Cmd::run(Command::Remind).after(SIGNUPS.remind_after),
            Cmd::run(Command::Expire).after(SIGNUPS.expire_after),
        ]);
        assert_eq!((cmd, state), (expected, waiting()));
    }

    #[test]
    fn a_confirmation_sends_a_welcome() {
        let email = "ada@example.com".into();
        let expected = (send(Mail::Welcome), Signup::Confirmed { email });
        assert_eq!(SIGNUPS.update(Event::Confirmed, waiting()), expected);
    }

    #[test]
    fn a_confirmation_after_the_expiry_is_ignored() {
        let expected = (Cmd::none(), Signup::Expired);
        assert_eq!(SIGNUPS.update(Event::Confirmed, Signup::Expired), expected);
    }

    #[test]
    fn only_a_lost_confirmation_mail_ends_the_signup() {
        let not_sent = |mail| {
            let reason = "no such address".into();
            SIGNUPS.update(Event::NotSent { mail, reason }, waiting())
        };
        let reason = "no such address".into();
        let ended = (Cmd::none(), Signup::Undeliverable { reason });
        assert_eq!(not_sent(Mail::Confirmation), ended);
        assert_eq!(not_sent(Mail::Reminder), (Cmd::none(), waiting()));
    }
}
