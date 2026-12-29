use std::future::Future;

use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::{Cmd, Instance, ProgramId};

/// The pure half of a durable program, in the style of Elm. It does no I/O and reads
/// no clock: a [`Handler`] performs the commands.
pub trait Program: Send + Sync + 'static {
    /// The default is the state before the first event. Every event rewrites all of
    /// it, so keep large data elsewhere and only its id in here.
    type State: Default + Serialize + DeserializeOwned + Send + 'static;
    type Event: Clone + Send + Sync;
    type Command: Serialize + DeserializeOwned + Send + 'static;

    /// Separates the instances and tasks of this program from those of others in the
    /// same driver. Changing it abandons what the program has stored.
    fn id(&self) -> ProgramId;

    /// `(event, state) -> (command, state)`. May run more than once for one event,
    /// when another event changes the state first; only one outcome is stored.
    fn update(&self, event: Self::Event, state: Self::State) -> (Cmd<Self::Command>, Self::State);

    /// The event for a command that used up its attempts, so that no failure is lost
    /// without the program knowing.
    fn failed(&self, command: Self::Command, failure: Failure) -> Self::Event;
}

/// Why a command ran out of attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// The message of the last error of the [`Handler`].
    Failed(String),
    /// The last attempt never reported back, for example because its process stopped.
    /// Its side effects may or may not have happened.
    Interrupted,
}

/// The half of a durable program that performs its commands.
pub trait Handler<P: Program>: Send + Sync + 'static {
    /// Only for failures worth retrying. Report a permanent one as an event.
    type Error: std::error::Error + Send;

    /// Reports what happened through [`Context::dispatch`]. May run again for the same
    /// task unless it is limited to one attempt, so its side effects should be
    /// idempotent by [`Task::id`].
    fn handle(
        &self,
        task: Task<P::Command>,
        ctx: &mut Context<P::Event>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Collects the events of one attempt at a command. They are applied together once the
/// attempt succeeds: all of them exactly once, or none if it fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Context<E> {
    events: Vec<E>,
}

impl<E> Default for Context<E> {
    fn default() -> Self {
        Self { events: Vec::new() }
    }
}

impl<E> Context<E> {
    /// Adds an event for the instance of the task. Call it as often as needed, or not
    /// at all: the program gets the events in this order.
    pub fn dispatch(&mut self, event: E) {
        self.events.push(event);
    }

    pub fn events(&self) -> &[E] {
        &self.events
    }
}

/// One attempt at a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task<C> {
    /// The same for every attempt, so other services can recognize a repeat by it.
    pub id: Uuid,
    pub instance: Instance,
    /// Starts at 1.
    pub attempt: u32,
    pub command: C,
}
