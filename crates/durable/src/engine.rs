use std::sync::Arc;

use tokio::sync::Notify;
use uuid::Uuid;

use crate::{Cause, Cmd, Commit, Error, Instance, NewTask, Outcome, Program, Snapshot, Storage};

/// Applies events to the instances of a program. Any number of processes can do so at
/// once. It runs no commands: that is the job of a [`crate::Runner`].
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

impl<P: Program, S: Storage> Engine<P, S> {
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

    /// Stores the address of the service with the [`crate::Runner`] of this program, so
    /// that a worker in another process can deliver its tasks. Do this whenever the
    /// service starts. The [`crate::Destination`] of the worker decides what an address is.
    pub async fn register(&self, address: &str) -> Result<(), Error<S::Error>> {
        let program = self.program.id();
        let registered = self.storage.register(&program, address);
        registered.await.map_err(Error::Storage)
    }

    /// Returns `None` for an instance that has had no event yet.
    pub async fn state(&self, instance: &Instance) -> Result<Option<P::State>, Error<S::Error>> {
        let snapshot = self.load(instance).await?;
        snapshot
            .map(|s| serde_json::from_str(&s.state).map_err(Error::Decode))
            .transpose()
    }

    /// Applies the event, and creates the instance if this is its first one. Returns
    /// once the outcome is stored. After an error it may be stored too, so to try
    /// again safely, use [`Self::send_once`].
    pub async fn send(&self, instance: &Instance, event: P::Event) -> Result<(), Error<S::Error>> {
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
    ) -> Result<(), Error<S::Error>> {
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
    ) -> Result<Outcome, Error<S::Error>> {
        loop {
            let (base, mut state) = match self.load(instance).await? {
                Some(snapshot) => {
                    let state = serde_json::from_str(&snapshot.state).map_err(Error::Decode)?;
                    (Some(snapshot.version), state)
                }
                None => (None, P::State::default()),
            };
            let mut cmds = Vec::new();
            for event in events {
                let (cmd, next) = self.program.update(event.clone(), state);
                cmds.push(cmd);
                state = next;
            }
            let tasks = Cmd::batch(cmds)
                .calls()
                .iter()
                .map(|call| {
                    Ok(NewTask {
                        id: Uuid::now_v7(),
                        command: serde_json::to_string(&call.command).map_err(Error::Encode)?,
                        delay: call.after,
                        max_attempts: call.max_attempts,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let has_tasks = !tasks.is_empty();
            let commit = Commit {
                instance: instance.clone(),
                base,
                state: serde_json::to_string(&state).map_err(Error::Encode)?,
                tasks,
                cause,
            };

            let outcome = self
                .storage
                .commit(&self.program.id(), commit)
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

    async fn load(&self, instance: &Instance) -> Result<Option<Snapshot>, Error<S::Error>> {
        self.storage
            .load(&self.program.id(), instance)
            .await
            .map_err(Error::Storage)
    }
}
