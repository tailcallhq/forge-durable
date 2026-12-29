use std::future::Future;
use std::num::NonZeroU32;
use std::time::Duration;

use uuid::Uuid;

use crate::{Instance, Json, Program};

/// Where instances and their tasks are stored, apart for each [`Program::name`]. It
/// never looks into states and commands, and all times are durations on its own clock.
pub trait Driver: Clone + Send + Sync + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Returns `None` for an instance that has had no event yet.
    fn load<P: Program>(
        &self,
        program: &P,
        instance: &Instance,
    ) -> impl Future<Output = Result<Option<Snapshot<P::State>>, Self::Error>> + Send;

    /// Stores all of the commit, or nothing unless it is [`Outcome::Applied`]. If
    /// several other outcomes fit, it returns any of them.
    fn commit<P: Program>(
        &self,
        program: &P,
        commit: Commit<P::State, P::Command>,
    ) -> impl Future<Output = Result<Outcome, Self::Error>> + Send;

    /// Leases up to `limit` tasks that are due, longest due first, and counts an
    /// attempt for each. No one else gets them before the lease ends.
    fn claim<P: Program>(
        &self,
        program: &P,
        limit: usize,
        lease: Duration,
    ) -> impl Future<Output = Result<Vec<ClaimedTask<P::Command>>, Self::Error>> + Send;

    /// Whether any tasks are left, also delayed and leased ones: of this instance, or
    /// of the whole program if `None`.
    fn has_tasks<P: Program>(
        &self,
        program: &P,
        instance: Option<&Instance>,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Makes the lease end this long from now. Like the methods below, it returns
    /// whether the lease was still held, and changes nothing if not.
    fn renew(
        &self,
        lease: Lease,
        duration: Duration,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Ends the lease and keeps the task for another attempt after the delay.
    fn put_back(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Removes the task, when it has no event to commit.
    fn finish(&self, lease: Lease) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot<S> {
    /// Differs for every commit to the instance.
    pub version: i64,
    pub state: Json<S>,
}

/// The effect of one event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit<S, C> {
    pub instance: Instance,
    /// The version that the new state is based on: `None` if there was no instance.
    pub base: Option<i64>,
    pub state: Json<S>,
    pub tasks: Vec<NewTask<C>>,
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
    /// The instance already had an event with the id of [`Cause::Named`].
    Duplicate,
    /// Someone else has the task of [`Cause::Task`], or it is done.
    LeaseLost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTask<C> {
    pub id: Uuid,
    pub command: Json<C>,
    pub delay: Duration,
    pub max_attempts: Option<NonZeroU32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedTask<C> {
    pub id: Uuid,
    pub instance: Instance,
    pub command: Json<C>,
    /// Which attempt this is, starting at 1.
    pub attempt: u32,
    pub max_attempts: Option<NonZeroU32>,
}

impl<C> ClaimedTask<C> {
    pub fn lease(&self) -> Lease {
        Lease {
            task_id: self.id,
            attempt: self.attempt,
        }
    }
}

/// Held until the task is claimed again, put back or removed. The attempt tells the
/// holder from an earlier one that is still running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub task_id: Uuid,
    pub attempt: u32,
}

/// Whether an attempt that was put back counts towards the maximum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptUse {
    Counts,
    /// The command never started.
    Unused,
}
