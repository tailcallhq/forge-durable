use std::sync::Arc;

use tokio::sync::{Notify, watch};
use uuid::Uuid;

use crate::{Cause, Cmd, Commit, Error, Instance, NewTask, Outcome, Program, Snapshot, Storage};

/// Applies events to the instances of a program. Any number of processes can do so at
/// once. It runs no commands: for that, start a [`crate::Worker`].
pub struct Engine<P, S> {
    program: Arc<P>,
    storage: S,
    queued: Arc<Notify>,
    stops: watch::Sender<()>,
}

impl<P, S: Clone> Clone for Engine<P, S> {
    fn clone(&self) -> Self {
        Self {
            program: self.program.clone(),
            storage: self.storage.clone(),
            queued: self.queued.clone(),
            stops: self.stops.clone(),
        }
    }
}

impl<P: Program, S: Storage> Engine<P, S> {
    pub fn new(program: P, storage: S) -> Self {
        Self {
            program: Arc::new(program),
            storage,
            queued: Arc::new(Notify::new()),
            stops: watch::Sender::new(()),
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

    /// Tells the workers on clones of this engine that an instance was stopped, so that
    /// they need not wait for the next renewal of a lease.
    pub fn stops(&self) -> watch::Receiver<()> {
        self.stops.subscribe()
    }

    /// Returns `None` for an instance that has had no event yet.
    pub async fn state(&self, instance: &Instance) -> Result<Option<P::State>, Error<S::Error>> {
        let snapshot = self.load(instance).await?;
        snapshot
            .map(|s| serde_json::from_str(&s.state).map_err(Error::Decode))
            .transpose()
    }

    /// Applies the event, creates the instance if this is its first one, and returns once
    /// that is stored. After an error it may be stored too, so to try again safely, use
    /// [`Self::send_once`]. A stopped instance refuses it with [`Error::Stopped`].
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

    /// Interrupts the instance until [`Self::resume`]: its commands neither run nor start,
    /// and it refuses events. The guide has the details. Returns `false` if there is no
    /// such instance or it is stopped already, so it is safe to try again after an error.
    pub async fn stop(&self, instance: &Instance) -> Result<bool, Error<S::Error>> {
        let stopped = self.storage.stop(&self.program.id(), instance).await;
        // Also after an error, or for a repeat: an earlier try may have stopped it.
        self.stops.send_replace(());
        stopped.map_err(Error::Storage)
    }

    /// Applies the event of [`Program::resumed`], and then lets the commands go on: those
    /// that ran at the stop start over, as a new attempt. Returns `false`, and applies no
    /// event, if the instance is not stopped, so it is safe to try again after an error.
    pub async fn resume(&self, instance: &Instance) -> Result<bool, Error<S::Error>> {
        let event = self.program.resumed();
        let outcome = self.apply(instance, &[event], Cause::Resume).await?;
        Ok(outcome == Outcome::Applied)
    }

    /// Applies the events in order and in one commit. Never returns
    /// [`Outcome::Conflict`]: it starts over from the new state. Each conflict means that
    /// another commit or a stop got through, so there is always progress.
    pub async fn apply(
        &self,
        instance: &Instance,
        events: &[P::Event],
        cause: Cause,
    ) -> Result<Outcome, Error<S::Error>> {
        loop {
            let snapshot = self.load(instance).await?;
            // A stop after this makes the commit conflict, as it changes the version.
            let is_stopped = snapshot.as_ref().is_some_and(|s| s.is_stopped);
            match cause {
                Cause::Resume if !is_stopped => {
                    if self.is_current(instance, snapshot).await? {
                        return Ok(Outcome::Ignored);
                    }
                    continue;
                }
                Cause::Resume => {}
                _ if is_stopped => return Err(Error::Stopped),
                _ => {}
            }
            let (base, mut state) = match snapshot {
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
            let cmd = Cmd::batch(cmds);
            let now = self.storage.now();
            let tasks = cmd
                .calls()
                .iter()
                .map(|call| {
                    Ok(NewTask {
                        id: Uuid::now_v7(),
                        command: serde_json::to_string(&call.command).map_err(Error::Encode)?,
                        delay: call.delay(now),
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
            let has_due_tasks = has_tasks || cause == Cause::Resume;
            if outcome == Outcome::Applied && has_due_tasks {
                self.queued.notify_waiters();
            }
            return Ok(outcome);
        }
    }

    /// Whether the instance still is as it was loaded. A load can miss a stop that is under
    /// way, whose caller may have given up. A commit cannot, so this makes one that changes
    /// nothing but the version.
    async fn is_current(
        &self,
        instance: &Instance,
        snapshot: Option<Snapshot>,
    ) -> Result<bool, Error<S::Error>> {
        // Without an instance, there is nothing to stop.
        let Some(snapshot) = snapshot else {
            return Ok(true);
        };
        let unchanged = Commit {
            instance: instance.clone(),
            base: Some(snapshot.version),
            state: snapshot.state,
            tasks: Vec::new(),
            cause: Cause::Unnamed,
        };
        let outcome = self
            .storage
            .commit(&self.program.id(), unchanged)
            .await
            .map_err(Error::Storage)?;
        Ok(outcome == Outcome::Applied)
    }

    async fn load(&self, instance: &Instance) -> Result<Option<Snapshot>, Error<S::Error>> {
        self.storage
            .load(&self.program.id(), instance)
            .await
            .map_err(Error::Storage)
    }
}
