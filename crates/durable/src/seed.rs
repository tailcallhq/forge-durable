use uuid::Uuid;

use crate::Instance;

/// An event from outside the program, which starts an execution: the update for it, and
/// every command and event that follows from that.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seed<E> {
    /// The instance takes no second event with this id. If the event can be read again,
    /// for example after a restart, give it the same id each time.
    pub id: Uuid,
    pub instance: Instance,
    pub event: E,
    pub execution: Execution,
}

/// When the worker reads the next event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Execution {
    /// Once this event is stored, so that the executions overlap.
    Parallel,
    /// Once the instance has no tasks left, also none that are delayed. It does not
    /// wait for other instances.
    Sequence,
}

impl<E> Seed<E> {
    /// An event with a new id, for [`Execution::Parallel`].
    pub fn parallel(instance: Instance, event: E) -> Self {
        Self::new(instance, event, Execution::Parallel)
    }

    /// An event with a new id, for [`Execution::Sequence`].
    pub fn sequence(instance: Instance, event: E) -> Self {
        Self::new(instance, event, Execution::Sequence)
    }

    fn new(instance: Instance, event: E, execution: Execution) -> Self {
        Self {
            id: Uuid::now_v7(),
            instance,
            event,
            execution,
        }
    }
}
