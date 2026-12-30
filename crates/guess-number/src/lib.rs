//! John De Goes's number guessing game as a durable program, for the binaries of this
//! crate. See ../README.md.

mod error;
mod handler;
mod program;

use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use durable::{Instance, InstanceId, OrgId, Owner, RunnerOptions, UserId};

pub use crate::error::*;
pub use crate::handler::*;
pub use crate::program::*;

/// Where the game is stored, in the current directory.
pub const FILE: &str = "guess-number.json";
pub const LOCK_RETRY: Duration = Duration::from_millis(2);

pub const RUNNER: RunnerOptions = RunnerOptions {
    // How long it takes to go on after a crash.
    lease: Duration::from_secs(1),
    lease_renewals: NonZeroU32::new(2).unwrap(),
    // You can leave the game and come back as often as you like.
    max_attempts: NonZeroU32::MAX,
    min_backoff: Duration::from_secs(1),
    backoff_factor: NonZeroU32::new(2).unwrap(),
    max_backoff: Duration::from_secs(10),
    unreadable_delay: Duration::from_secs(10),
    max_event_batch: NonZeroUsize::new(100).unwrap(),
    store_timeout: Duration::from_secs(1),
    store_retry_interval: Duration::from_millis(100),
};

/// There is only one game. A service would have one for each player.
pub fn game() -> Instance {
    let owner = Owner {
        org_id: OrgId::new("example".into()).expect("a valid id"),
        user_id: UserId::new("player".into()).expect("a valid id"),
    };
    let id = InstanceId::new("game".into()).expect("a valid id");
    Instance { owner, id }
}
