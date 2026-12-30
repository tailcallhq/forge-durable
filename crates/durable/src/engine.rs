use std::sync::Arc;

use tokio::sync::Notify;
use uuid::Uuid;

use crate::{Cause, Commit, Error, Instance, NewTask, Outcome, Rules, Snapshot, Storage};

/// Applies events to the instances of a program. Any number of processes can do so at
/// once. It runs no commands: for that, start a [`crate::Worker`].
pub struct Engine<P, S> {
    program: Arc<P>,
    storage: S,
    queued: Arc<Notify>,
}

impl<P, S: Clone> Clone for Engine<P, S> {
    fn clone(&self) -> Self {
        Self {
            program: self.program.clone(),
            storage: self.storage.clone(),
            queued: self.queued.clone(),
        }
    }
}

impl<P: Rules, S: Storage> Engine<P, S> {
    pub fn new(program: P, storage: S) -> Self {
        Self {
            program: Arc::new(program),
            storage,
            queued: Arc::new(Notify::new()),
        }
    }

    pub fn program(&self) -> &P {
        &self.program
    }

    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// Tells the workers on clones of this engine about new tasks, so that they need
    /// not wait for their next poll.
    pub fn queued(&self) -> &Notify {
        &self.queued
    }

    /// Returns `None` for an instance that has had no event yet.
    pub async fn state(
        &self,
        instance: &Instance,
    ) -> Result<Option<P::State>, Error<S::Error, P::Error>> {
        let snapshot = self.load(instance).await?;
        snapshot
            .map(|s| serde_json::from_str(&s.state).map_err(Error::State))
            .transpose()
    }

    /// Applies the event, and creates the instance if this is its first one. Returns
    /// once the outcome is stored. After an error it may be stored too, so to try
    /// again safely, use [`Self::send_once`].
    pub async fn send(
        &self,
        instance: &Instance,
        event: P::Event,
    ) -> Result<(), Error<S::Error, P::Error>> {
        self.apply(instance, &[event], Cause::Unnamed).await?;
        Ok(())
    }

    /// Like [`Self::send`], but does nothing if the instance already had an event with
    /// this id.
    pub async fn send_once(
        &self,
        instance: &Instance,
        event_id: Uuid,
        event: P::Event,
    ) -> Result<(), Error<S::Error, P::Error>> {
        let cause = Cause::Named(event_id);
        self.apply(instance, &[event], cause).await?;
        Ok(())
    }

    /// Applies the events in order and in one commit. Never returns
    /// [`Outcome::Conflict`]: it starts over from the new state. Each conflict means
    /// that another commit got through, so there is always progress.
    pub async fn apply(
        &self,
        instance: &Instance,
        events: &[P::Event],
        cause: Cause,
    ) -> Result<Outcome, Error<S::Error, P::Error>> {
        loop {
            let snapshot = self.load(instance).await?;
            let (base, state) = match &snapshot {
                Some(snapshot) => (Some(snapshot.version), Some(snapshot.state.as_str())),
                None => (None, None),
            };
            let next = self.program.next(state, events).await;
            let next = next.map_err(Error::Rules)?;
            let tasks: Vec<_> = next
                .calls
                .into_iter()
                .map(|call| NewTask {
                    id: Uuid::now_v7(),
                    command: call.command,
                    delay: call.after,
                    max_attempts: call.max_attempts,
                })
                .collect();
            let has_tasks = !tasks.is_empty();
            let commit = Commit {
                instance: instance.clone(),
                base,
                state: next.state,
                tasks,
                cause,
            };

            let outcome = self
                .storage
                .commit(&self.program.program_id(), commit)
                .await
                .map_err(Error::Storage)?;
            if outcome == Outcome::Conflict {
                continue;
            }
            if outcome == Outcome::Applied && has_tasks {
                self.queued.notify_waiters();
            }
            return Ok(outcome);
        }
    }

    async fn load(
        &self,
        instance: &Instance,
    ) -> Result<Option<Snapshot>, Error<S::Error, P::Error>> {
        self.storage
            .load(&self.program.program_id(), instance)
            .await
            .map_err(Error::Storage)
    }
}
