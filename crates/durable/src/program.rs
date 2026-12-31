use std::future::Future;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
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
    /// same storage. Changing it abandons what the program has stored.
    fn id(&self) -> ProgramId;

    /// `(event, state) -> (command, state)`. May run more than once for one event,
    /// when another event changes the state first; only one outcome is stored.
    fn update(&self, event: Self::Event, state: Self::State) -> (Cmd<Self::Command>, Self::State);

    /// The event for a command that used up its attempts, so that no failure is lost
    /// without the program knowing.
    fn failed(&self, command: Self::Command, failure: Failure) -> Self::Event;

    /// The event that tells the program that it was interrupted, by
    /// [`crate::Engine::stop`], and goes on now. The commands from before the stop run
    /// again after it, so do not return them once more.
    fn resumed(&self) -> Self::Event;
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
        ctx: &Context<P::Event>,
        task: Task<P::Command>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Passes events from a running [`Handler`] to the program. Each is applied as soon as
/// possible, so it stays applied if the attempt fails later, and the next attempt may
/// dispatch it again.
#[derive(Debug)]
pub struct Context<E> {
    events: UnboundedSender<E>,
}

impl<E> Context<E> {
    /// The receiver gets the events that are dispatched. The worker creates one for
    /// each attempt, so you need this only to test a handler.
    pub fn channel() -> (Self, UnboundedReceiver<E>) {
        let (events, receiver) = unbounded_channel();
        (Self { events }, receiver)
    }

    /// Reports an event for the instance of the task, and does not wait until it is
    /// applied. The program gets the events of an attempt in this order.
    pub fn dispatch(&self, event: E) {
        // Fails only without a receiver: then nobody wants the event.
        let _ = self.events.send(event);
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
