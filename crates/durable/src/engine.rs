use std::sync::Arc;

use tokio::sync::Notify;
use uuid::Uuid;

use crate::json::{decode, encode};
use crate::{Backend, Cause, Commit, Error, Instance, NewTask, Outcome, Program, Snapshot};

/// Applies events to the instances of a program. Any number of processes can do so at
/// once. It runs no commands: for that, start a [`crate::Worker`].
pub struct Engine<P, B> {
    program: Arc<P>,
    backend: B,
    queued: Arc<Notify>,
}

impl<P, B: Clone> Clone for Engine<P, B> {
    fn clone(&self) -> Self {
        Self {
            program: self.program.clone(),
            backend: self.backend.clone(),
            queued: self.queued.clone(),
        }
    }
}

impl<P: Program, B: Backend> Engine<P, B> {
    pub fn new(program: P, backend: B) -> Self {
        Self {
            program: Arc::new(program),
            backend,
            queued: Arc::new(Notify::new()),
        }
    }

    pub fn program(&self) -> &P {
        &self.program
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Tells the workers on clones of this engine about new tasks, so that they need
    /// not wait for their next poll.
    pub fn queued(&self) -> &Notify {
        &self.queued
    }

    /// Returns `None` for an instance that has had no event yet.
    pub async fn state(&self, instance: &Instance) -> Result<Option<P::State>, Error<B::Error>> {
        let snapshot = self.load(instance).await?;
        snapshot.map(|s| decode(&s.state)).transpose()
    }

    /// Applies the event, and creates the instance if this is its first one. Returns
    /// once the outcome is stored. After an error it may be stored too, so to try
    /// again safely, use [`Self::send_once`].
    pub async fn send(&self, instance: &Instance, event: P::Event) -> Result<(), Error<B::Error>> {
        self.apply(instance, event, Cause::Unnamed).await?;
        Ok(())
    }

    /// Like [`Self::send`], but does nothing if the instance already had an event with
    /// this id.
    pub async fn send_once(
        &self,
        instance: &Instance,
        event_id: Uuid,
        event: P::Event,
    ) -> Result<(), Error<B::Error>> {
        self.apply(instance, event, Cause::Named(event_id)).await?;
        Ok(())
    }

    /// Never returns [`Outcome::Conflict`]: it starts over from the new state. Each
    /// conflict means that another event got through, so there is always progress.
    pub async fn apply(
        &self,
        instance: &Instance,
        event: P::Event,
        cause: Cause,
    ) -> Result<Outcome, Error<B::Error>> {
        loop {
            let (base, state) = match self.load(instance).await? {
                Some(snapshot) => (Some(snapshot.version), decode(&snapshot.state)?),
                None => (None, P::State::default()),
            };
            let (cmd, state) = self.program.update(event.clone(), state);
            let tasks = cmd
                .calls()
                .iter()
                .map(|call| {
                    Ok(NewTask {
                        id: Uuid::now_v7(),
                        command: encode(&call.command)?,
                        delay: call.after,
                        max_attempts: call.max_attempts,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let has_tasks = !tasks.is_empty();
            let commit = Commit {
                instance: instance.clone(),
                base,
                state: encode(&state)?,
                tasks,
                cause,
            };

            let outcome = self
                .backend
                .commit(self.program.name(), commit)
                .await
                .map_err(Error::Backend)?;
            if outcome == Outcome::Conflict {
                continue;
            }
            if outcome == Outcome::Applied && has_tasks {
                self.queued.notify_waiters();
            }
            return Ok(outcome);
        }
    }

    async fn load(&self, instance: &Instance) -> Result<Option<Snapshot>, Error<B::Error>> {
        self.backend
            .load(self.program.name(), instance)
            .await
            .map_err(Error::Backend)
    }
}
