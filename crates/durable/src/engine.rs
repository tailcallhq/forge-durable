use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout_at};
use uuid::Uuid;

use crate::{
    AttemptUse, Cause, ClaimedTask, Commit, Driver, EngineOptions, Error, Failure, Handler,
    Instance, Lease, NewTask, Outcome, Program, Snapshot, Task,
};

/// Runs a program: its state is in the driver, and the handler performs its commands.
/// Any number of processes can do so at once. Clones share everything.
pub struct Engine<P, H, D> {
    program: Arc<P>,
    handler: Arc<H>,
    driver: D,
    options: EngineOptions,
    /// Wakes [`Self::run`] on the clones of this engine, ahead of the next poll.
    queued: Arc<Notify>,
}

impl<P, H, D: Clone> Clone for Engine<P, H, D> {
    fn clone(&self) -> Self {
        Self {
            program: self.program.clone(),
            handler: self.handler.clone(),
            driver: self.driver.clone(),
            options: self.options,
            queued: self.queued.clone(),
        }
    }
}

impl<P: Program, H: Handler<P>, D: Driver> Engine<P, H, D> {
    pub fn new(program: P, handler: H, driver: D, options: EngineOptions) -> Self {
        Self {
            program: Arc::new(program),
            handler: Arc::new(handler),
            driver,
            options,
            queued: Arc::new(Notify::new()),
        }
    }

    /// Returns `None` for an instance that has had no event yet.
    pub async fn state(&self, instance: &Instance) -> Result<Option<P::State>, Error<D::Error>> {
        let snapshot = self.load(instance).await?;
        snapshot
            .map(|s| serde_json::from_str(&s.state).map_err(Error::Decode))
            .transpose()
    }

    /// Applies the event, and creates the instance if this is its first one. Returns
    /// once the outcome is stored. After an error it may be stored too, so to try
    /// again safely, use [`Self::send_once`].
    pub async fn send(&self, instance: &Instance, event: P::Event) -> Result<(), Error<D::Error>> {
        self.apply(instance, event, Cause::Unnamed).await
    }

    /// Like [`Self::send`], but does nothing if the instance already had an event with
    /// this id.
    pub async fn send_once(
        &self,
        instance: &Instance,
        event_id: Uuid,
        event: P::Event,
    ) -> Result<(), Error<D::Error>> {
        self.apply(instance, event, Cause::Named(event_id)).await
    }

    /// Sends the event, and then performs the commands of every instance of the program
    /// until it is dropped. That stops the running ones too: they are due again when
    /// their leases end. Returns only if the event could not be sent.
    pub async fn run(
        &self,
        instance: &Instance,
        event: P::Event,
    ) -> Result<Infallible, Error<D::Error>> {
        self.send(instance, event).await?;
        let mut running = JoinSet::new();
        loop {
            // Created before the claim, so that it also sees a task queued during it.
            let queued = self.queued.notified();
            let free = self.options.concurrency.get() - running.len();
            if free > 0 {
                self.start(free, &mut running).await;
            }
            let has_room = running.len() < self.options.concurrency.get();
            tokio::select! {
                Some(ended) = running.join_next() => log_panic(ended),
                () = queued, if has_room => {}
                () = sleep(self.options.poll_interval), if has_room => {}
            }
        }
    }

    /// Starts over from the new state after an [`Outcome::Conflict`]. Each conflict means
    /// that another event got through, so there is always progress.
    async fn apply(
        &self,
        instance: &Instance,
        event: P::Event,
        cause: Cause,
    ) -> Result<(), Error<D::Error>> {
        loop {
            let (base, state) = match self.load(instance).await? {
                Some(snapshot) => {
                    let state = serde_json::from_str(&snapshot.state).map_err(Error::Decode)?;
                    (Some(snapshot.version), state)
                }
                None => (None, P::State::default()),
            };
            let (cmd, state) = self.program.update(event.clone(), state);
            let tasks = cmd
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
                .driver
                .commit(&self.program.id(), commit)
                .await
                .map_err(Error::Driver)?;
            if outcome == Outcome::Conflict {
                continue;
            }
            if outcome == Outcome::Applied && has_tasks {
                self.queued.notify_waiters();
            }
            return Ok(());
        }
    }

    async fn load(&self, instance: &Instance) -> Result<Option<Snapshot>, Error<D::Error>> {
        self.driver
            .load(&self.program.id(), instance)
            .await
            .map_err(Error::Driver)
    }

    async fn start(&self, limit: usize, running: &mut JoinSet<()>) {
        let program = self.program.id();
        let lease_end = Instant::now() + self.options.lease;
        let claim = self.driver.claim(&program, limit, self.options.lease);
        match claim.await {
            Ok(tasks) => {
                for task in tasks {
                    let engine = self.clone();
                    running.spawn(async move {
                        if let Err(error) = engine.process(&task, lease_end).await {
                            log_error(&task, &error, "could not store the result of a task");
                        }
                    });
                }
            }
            Err(error) => {
                tracing::error!(program = program.as_str(), ?error, "could not claim tasks")
            }
        }
    }

    async fn process(&self, task: &ClaimedTask, lease_end: Instant) -> Result<(), Error<D::Error>> {
        let command = match serde_json::from_str(&task.command) {
            Ok(command) => command,
            // Probably queued by a newer release. This process will not learn to
            // read it, but one of that release can.
            Err(error) => {
                log_error(task, &error, "left a task for another release");
                let delay = self.options.max_backoff;
                return self.reschedule(task, delay, AttemptUse::Unused).await;
            }
        };
        let max_attempts = task.max_attempts.unwrap_or(self.options.max_attempts).get();
        if task.attempt > max_attempts {
            let event = self.program.failed(command, Failure::Interrupted);
            return self.finish(task, Some(event)).await;
        }

        let handled = self.handler.handle(Task {
            id: task.id,
            instance: task.instance.clone(),
            attempt: task.attempt,
            command,
        });
        let result = tokio::select! {
            biased;
            result = handled => result,
            () = self.hold(task.lease(), lease_end) => {
                tracing::warn!(task = %task.id, "stopped a task whose lease was lost");
                return Ok(());
            }
        };
        match result {
            Ok(event) => self.finish(task, event).await,
            Err(error) => {
                log_error(task, &error, "an attempt at a task failed");
                if task.attempt < max_attempts {
                    let delay = self.backoff(task.attempt);
                    return self.reschedule(task, delay, AttemptUse::Counts).await;
                }
                let failure = Failure::Failed(error.to_string());
                let command = serde_json::from_str(&task.command).map_err(Error::Decode)?;
                let event = self.program.failed(command, failure);
                self.finish(task, Some(event)).await
            }
        }
    }

    /// Renews the lease for as long as it is polled. Returns when it is lost, or when
    /// it may be, because the driver has not answered for too long.
    async fn hold(&self, lease: Lease, mut lease_end: Instant) {
        loop {
            sleep(self.options.lease / 3).await;
            let renewed_at = Instant::now();
            let renewal = self
                .driver
                .reschedule(lease, self.options.lease, AttemptUse::Counts);
            match timeout_at(lease_end, renewal).await {
                Ok(Ok(true)) => lease_end = renewed_at + self.options.lease,
                Ok(Ok(false)) | Err(_) => return,
                Ok(Err(_)) if Instant::now() >= lease_end => return,
                Ok(Err(error)) => {
                    tracing::warn!(task = %lease.task_id, ?error, "could not renew a lease");
                }
            }
        }
    }

    /// Tries for the length of a lease, so that a short outage does not throw away
    /// work that is done. Repeating is safe, as a stored result ends the lease.
    async fn finish(
        &self,
        task: &ClaimedTask,
        event: Option<P::Event>,
    ) -> Result<(), Error<D::Error>> {
        let deadline = Instant::now() + self.options.lease;
        loop {
            let result = match &event {
                Some(event) => {
                    let cause = Cause::Task(task.lease());
                    let applied = self.apply(&task.instance, event.clone(), cause);
                    applied.await
                }
                None => {
                    let finished = self.driver.finish(task.lease());
                    finished.await.map(|_| ()).map_err(Error::Driver)
                }
            };
            match result {
                Err(error) if Instant::now() < deadline => {
                    log_error(task, &error, "will try again to store the result of a task");
                    sleep(self.options.poll_interval).await;
                }
                result => return result,
            }
        }
    }

    async fn reschedule(
        &self,
        task: &ClaimedTask,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<(), Error<D::Error>> {
        let rescheduled = self.driver.reschedule(task.lease(), delay, attempt);
        rescheduled.await.map_err(Error::Driver)?;
        Ok(())
    }

    fn backoff(&self, attempt: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempt - 1);
        let backoff = self.options.min_backoff.saturating_mul(factor);
        backoff.min(self.options.max_backoff)
    }
}

/// The task of a panicked handler stays leased, so it is tried again once that ends.
fn log_panic(ended: Result<(), tokio::task::JoinError>) {
    if let Err(error) = ended {
        tracing::error!(%error, "a task panicked");
    }
}

fn log_error(task: &ClaimedTask, error: &impl std::error::Error, message: &str) {
    tracing::warn!(task = %task.id, attempt = task.attempt, ?error, "{message}");
}
