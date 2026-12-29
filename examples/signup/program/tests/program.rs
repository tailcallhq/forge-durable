//! `update` is pure, so its tests need no runtime, worker or database.

use std::time::Duration;

use durable::{Cmd, Program};
use pretty_assertions::assert_eq;
use signup::{Command, Event, Mail, Signup, Signups};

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
