use std::future::Future;
use std::num::NonZeroU32;
use std::time::{Duration, SystemTime};

use uuid::Uuid;

use crate::{Instance, ProgramId};

/// Where instances and their tasks are stored, apart for each [`ProgramId`]. States
/// and commands are JSON text, which it returns as it was, and all times are durations
/// on its own clock.
pub trait Storage: Clone + Send + Sync + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    /// The time that a [`crate::Schedule`] counts from. Only a storage with a virtual
    /// clock, such as [`crate::Memory`], needs its own.
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    /// Returns `None` for an instance that has had no event yet.
    fn load(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> impl Future<Output = Result<Option<Snapshot>, Self::Error>> + Send;

    /// Stores all of the commit, or nothing unless it is [`Outcome::Applied`]. If
    /// several other outcomes fit, it returns any of them. With [`Cause::Resume`], the
    /// tasks that [`Self::stop`] holds can be claimed again.
    fn commit(
        &self,
        program: &ProgramId,
        commit: Commit,
    ) -> impl Future<Output = Result<Outcome, Self::Error>> + Send;

    /// Holds the tasks of the instance until a commit with [`Cause::Resume`]: no one can
    /// claim them. Leases end, and those tasks are due now. Returns `false` if there is no
    /// such instance or it is stopped already, but a repeat makes a new version too.
    fn stop(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Leases up to `limit` tasks that are due, longest due first, and counts an attempt
    /// for each. No one else gets them before the lease ends. Leftovers come before all
    /// others, but no more than `max_leftovers`: see [`ClaimedTask::leftover`].
    fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> impl Future<Output = Result<Vec<ClaimedTask>, Self::Error>> + Send;

    /// Makes the task due this long from now, to try again later or to renew the lease. A
    /// renewal may come late, so it never ends a lease sooner. Like [`Self::finish`], it
    /// returns whether the lease was still held, and changes nothing if not.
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
    /// Differs for every commit to the instance, and for every stop.
    pub version: i64,
    pub state: String,
    pub is_stopped: bool,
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
    /// This task must still be leased, and stays so: its command goes on.
    Running(Lease),
    /// The commit ends the stop of the instance. Every other one expects none, and the
    /// engine sees to both.
    Resume,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    /// The instance no longer has the version of [`Commit::base`].
    Conflict,
    /// The [`Cause`] no longer counts: the instance already had an event with this id,
    /// the lease on the task is lost, or the instance to resume is not stopped.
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

/// Held until the task is claimed again, rescheduled for another attempt, or removed, or
/// its instance is stopped. The attempt tells the holder from an earlier one that is still
/// running.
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
