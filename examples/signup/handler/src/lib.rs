//! Performs the commands of a sign-up, through a [`Mailer`] of your choice.

mod handler;
mod mailer;

pub use handler::*;
pub use mailer::*;
