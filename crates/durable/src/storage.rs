use std::future::Future;
use std::num::NonZeroU32;
use std::time::Duration;

use uuid::Uuid;

use crate::{Instance, ProgramId};

/// Where instances and their tasks are stored, apart for each [`ProgramId`]. States
/// and commands are JSON text, which it returns as it was, and all times are durations
/// on its own clock.
pub trait Storage: Clone + Send + Sync + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Returns `None` for an instance that has had no event yet.
    fn load(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> impl Future<Output = Result<Option<Snapshot>, Self::Error>> + Send;

    /// Stores all of the commit, or nothing unless it is [`Outcome::Applied`]. If
    /// several other outcomes fit, it returns any of them.
    fn commit(
        &self,
        program: &ProgramId,
        commit: Commit,
    ) -> impl Future<Output = Result<Outcome, Self::Error>> + Send;

    /// Stores where the tasks of the program are delivered, instead of any earlier
    /// address.
    fn register(
        &self,
        program: &ProgramId,
        address: &str,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Leases up to `limit` due tasks of this program, or with `None` of every
    /// [registered](Self::register) one: longest due first, but up to `max_leftovers`
    /// [leftovers](ClaimedTask::leftover) before all others. Counts an attempt for each.
    fn claim(
        &self,
        program: Option<&ProgramId>,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> impl Future<Output = Result<Vec<ClaimedTask>, Self::Error>> + Send;

    /// Makes the task due this long from now: to renew the lease while the command
    /// runs, or to try again later. Like [`Self::finish`], it returns whether the lease
    /// was still held, and changes nothing if not.
    fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Removes the task, when it has no event to commit.
    fn finish(&self, lease: Lease) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// Differs for every commit to the instance.
    pub version: i64,
    pub state: String,
}

/// The effect of one event, or of several that are applied together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    pub instance: Instance,
    /// The version that the new state is based on: `None` if there was no instance.
    pub base: Option<i64>,
    pub state: String,
    pub tasks: Vec<NewTask>,
    pub cause: Cause,
}

/// Where an event comes from, which decides how a repeat is recognized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// A repeat is not recognized.
    Unnamed,
    /// The commit stores this id, and the instance takes no second event with it.
    Named(Uuid),
    /// The commit removes this task, which must still be leased.
    Task(Lease),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    /// The instance no longer has the version of [`Commit::base`].
    Conflict,
    /// The [`Cause`] no longer counts: the instance already had an event with this id,
    /// or the lease on the task is lost.
    Ignored,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTask {
    pub id: Uuid,
    pub command: String,
    pub delay: Duration,
    pub max_attempts: Option<NonZeroU32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedTask {
    pub id: Uuid,
    pub program: ProgramId,
    /// Of the program, if it is [registered](Storage::register).
    pub address: Option<String>,
    pub instance: Instance,
    pub command: String,
    /// Which attempt this is, starting at 1.
    pub attempt: u32,
    pub max_attempts: Option<NonZeroU32>,
    /// Whether an earlier lease on it ended, as after a crash or a deploy. A task that was
    /// rescheduled to try again later is not a leftover.
    pub leftover: bool,
}

impl ClaimedTask {
    pub fn lease(&self) -> Lease {
        Lease {
            task_id: self.id,
            attempt: self.attempt,
        }
    }
}

/// Held until the task is claimed again or removed, or its attempt is taken back. The
/// attempt tells the holder from an earlier one that is still running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub task_id: Uuid,
    pub attempt: u32,
}

/// What becomes of the current attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptUse {
    /// It goes on: this renews the lease. If that ends, the task is a
    /// [leftover](ClaimedTask::leftover).
    Continues,
    /// It is over, and counts towards the maximum.
    Counts,
    /// Takes the attempt back, as the command never started. This ends the lease.
    Unused,
}
