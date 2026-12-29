use durable::{Handler, Task};

use crate::mailer::{Mailer, Message};
use crate::program::{Command, Event, Mail, Signups};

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

/// Whole sign-ups in memory. Time is paused, so days pass in about a second.
#[cfg(test)]
mod tests {
    use std::io;
    use std::num::{NonZeroU32, NonZeroUsize};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use durable::{
        Engine, Instance, InstanceId, Memory, OrgId, Owner, UserId, Worker, WorkerOptions,
    };
    use pretty_assertions::{assert_eq, assert_ne};
    use tokio::time::sleep;

    use super::SignupHandler;
    use crate::mailer::{Mailer, Message};
    use crate::program::{Event, Signup, Signups};

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    const OPTIONS: WorkerOptions = WorkerOptions {
        concurrency: NonZeroUsize::new(4).unwrap(),
        lease: Duration::from_secs(30),
        poll_interval: Duration::from_secs(60),
        max_attempts: NonZeroU32::new(3).unwrap(),
        min_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(60),
    };

    /// Records each attempt, and fails the first `failures` of them.
    #[derive(Clone, Default)]
    struct Recorder {
        failures: usize,
        attempts: Arc<Mutex<Vec<Message>>>,
    }

    impl Mailer for Recorder {
        type Error = io::Error;

        async fn deliver(&self, message: Message) -> io::Result<()> {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push(message);
            if attempts.len() <= self.failures {
                return Err(io::Error::other("mail server is down"));
            }
            Ok(())
        }
    }

    /// Requests a sign-up, confirms it after `confirm_after`, and returns what it is after
    /// ten days, with the subjects of all attempts to send mail.
    async fn run(mailer: Recorder, confirm_after: Option<Duration>) -> (Signup, Vec<&'static str>) {
        let signups = Signups {
            remind_after: DAY,
            expire_after: 7 * DAY,
        };
        let engine = Engine::new(signups, Memory::default());
        let instance = Instance {
            owner: Owner {
                org_id: OrgId::new("org".into()).unwrap(),
                user_id: UserId::new("user".into()).unwrap(),
            },
            id: InstanceId::new("ada".into()).unwrap(),
        };
        let email = "ada@example.com".into();
        let requested = Event::Requested { email };
        engine.send(&instance, requested).await.unwrap();

        let handler = SignupHandler::new(mailer.clone());
        let worker = Worker::new(engine.clone(), handler, OPTIONS);
        let confirm = async {
            if let Some(delay) = confirm_after {
                sleep(delay).await;
                engine.send(&instance, Event::Confirmed).await.unwrap();
            }
        };
        tokio::join!(worker.run(sleep(10 * DAY)), confirm);

        let state = engine.state(&instance).await.unwrap().unwrap();
        let attempts = mailer.attempts.lock().unwrap();
        (
            state,
            attempts.iter().map(|message| message.subject).collect(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_quick_confirmation_gets_a_welcome_and_no_reminder() {
        let (state, mail) = run(Recorder::default(), Some(DAY / 2)).await;

        let email = "ada@example.com".into();
        assert_eq!(state, Signup::Confirmed { email });
        assert_eq!(mail, ["Confirm your email address", "Welcome!"]);
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_confirmation_it_reminds_once_and_expires() {
        let (state, mail) = run(Recorder::default(), None).await;

        assert_eq!(state, Signup::Expired);
        let expected = [
            "Confirm your email address",
            "Reminder: confirm your email address",
        ];
        assert_eq!(mail, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_mail_is_sent_again_with_the_same_key() {
        let mailer = Recorder {
            failures: 1,
            ..Recorder::default()
        };
        run(mailer.clone(), Some(DAY / 2)).await;

        let attempts = mailer.attempts.lock().unwrap();
        assert_eq!(attempts.len(), 3);
        assert_eq!(attempts[0], attempts[1]);
        assert_ne!(attempts[1].idempotency_key, attempts[2].idempotency_key);
    }

    #[tokio::test(start_paused = true)]
    async fn it_ends_when_the_first_mail_cannot_be_sent() {
        let mailer = Recorder {
            failures: 3,
            ..Recorder::default()
        };
        let (state, mail) = run(mailer, None).await;

        let reason = "mail server is down".into();
        assert_eq!(state, Signup::Undeliverable { reason });
        assert_eq!(mail, ["Confirm your email address"; 3]);
    }
}
