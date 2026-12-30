use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{Instant, sleep, timeout_at};

use crate::{
    AttemptUse, Cause, ClaimedTask, Context, Delivery, Destination, Engine, Error, Failure,
    Handler, Lease, Program, ProgramId, Storage, Task,
};

/// Every setting of a [`Runner`], without defaults: the binary fills them in from its
/// config.
#[derive(Debug, Clone, Copy)]
pub struct RunnerOptions {
    /// How long after a crash the command starts again. While it runs, the runner keeps
    /// renewing the lease, so it can take longer than this.
    pub lease: Duration,
    /// How many times it renews a lease in the time that the lease lasts. With more, it
    /// keeps its tasks through more failed renewals.
    pub lease_renewals: NonZeroU32,
    /// Of a command that sets no maximum of its own.
    pub max_attempts: NonZeroU32,
    /// The wait after the first failed attempt.
    pub min_backoff: Duration,
    /// Multiplies the wait after each further failed attempt. With 1, it stays the same.
    pub backoff_factor: NonZeroU32,
    pub max_backoff: Duration,
    /// The wait before it looks again at a command that it cannot read, probably of a
    /// newer release.
    pub unreadable_delay: Duration,
    /// How many events it applies in one commit while their handler still runs.
    pub max_event_batch: NonZeroUsize,
    /// How long it tries to store the result of a task. Once the lease has ended, the
    /// task may be repeated anyway.
    pub store_timeout: Duration,
    /// The wait before it tries again to store a result.
    pub store_retry_interval: Duration,
}

/// Runs the commands of one program and applies the events that come out. A
/// [`crate::Worker`] brings it the tasks, from this process or from another one.
pub struct Runner<P, S, H> {
    engine: Engine<P, S>,
    handler: Arc<H>,
    options: RunnerOptions,
}

impl<P, S: Clone, H> Clone for Runner<P, S, H> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            handler: self.handler.clone(),
            options: self.options,
        }
    }
}

impl<P: Program, S: Storage, H: Handler<P>> Destination for Runner<P, S, H> {
    type Error = Error<S::Error>;

    fn program(&self) -> Option<ProgramId> {
        Some(self.engine.program().id())
    }

    fn queued(&self) -> impl Future<Output = ()> + Send {
        self.engine.queued().notified()
    }

    async fn deliver(&self, task: ClaimedTask) -> Delivery<Self::Error> {
        match self.run(&task).await {
            Ok(()) => Delivery::Handled,
            Err(error) => Delivery::Unknown(error),
        }
    }
}

impl<P: Program, S: Storage, H: Handler<P>> Runner<P, S, H> {
    /// The handler can keep a clone of the engine, to send events while it runs.
    pub fn new(engine: Engine<P, S>, handler: H, options: RunnerOptions) -> Self {
        Self {
            engine,
            handler: Arc::new(handler),
            options,
        }
    }

    /// Returns once the outcome is stored.
    async fn run(&self, task: &ClaimedTask) -> Result<(), Error<S::Error>> {
        // It can take a while until a task arrives here, so make sure that nobody else
        // has it by now.
        let lease_end = Instant::now() + self.options.lease;
        if !self.renew(task.lease()).await.map_err(Error::Storage)? {
            tracing::warn!(task = %task.id, "did not start a task whose lease was lost");
            return Ok(());
        }

        let command = match serde_json::from_str(&task.command) {
            Ok(command) => command,
            // Probably queued by a newer release. This one will not learn to read
            // it, but one of that release can.
            Err(error) => {
                log_error(task, &error, "left a task for another release");
                let delay = self.options.unreadable_delay;
                return self.reschedule(task, delay, AttemptUse::Unused).await;
            }
        };
        let max_attempts = task.max_attempts.unwrap_or(self.options.max_attempts).get();
        if task.attempt > max_attempts {
            let event = self.engine.program().failed(command, Failure::Interrupted);
            return self.finish(task, &[event]).await;
        }

        let (ctx, events) = Context::channel();
        let attempt = Task {
            id: task.id,
            instance: task.instance.clone(),
            attempt: task.attempt,
            command,
        };
        let handled = self.handler.handle(&ctx, attempt);
        let (result, last_events) = tokio::select! {
            biased;
            performed = self.perform(task, handled, events) => performed?,
            () = self.hold(task.lease(), lease_end) => {
                tracing::warn!(task = %task.id, "stopped a task whose lease was lost");
                return Ok(());
            }
        };
        match result {
            Ok(()) => self.finish(task, &last_events).await,
            Err(error) => {
                log_error(task, &error, "an attempt at a task failed");
                if task.attempt < max_attempts {
                    let delay = self.backoff(task.attempt);
                    return self.reschedule(task, delay, AttemptUse::Counts).await;
                }
                let failure = Failure::Failed(error.to_string());
                let command = serde_json::from_str(&task.command).map_err(Error::Decode)?;
                let event = self.engine.program().failed(command, failure);
                self.finish(task, &[event]).await
            }
        }
    }

    /// Applies the events of a handler while it runs. Returns its result with the events
    /// that are left, which the commit that removes the task can apply. After an error
    /// none are left, as the task may stay.
    async fn perform(
        &self,
        task: &ClaimedTask,
        handled: impl Future<Output = Result<(), H::Error>>,
        mut events: UnboundedReceiver<P::Event>,
    ) -> Result<(Result<(), H::Error>, Vec<P::Event>), Error<S::Error>> {
        let max_batch = self.options.max_event_batch.get();
        let mut handled = pin!(handled);
        let result = loop {
            let mut batch = Vec::new();
            // Looks at the handler first: if it is done, its last events are left.
            tokio::select! {
                biased;
                result = &mut handled => break result,
                _ = events.recv_many(&mut batch, max_batch) => {}
            }
            let mut stored = pin!(self.store(task, &batch, Cause::Unnamed));
            tokio::select! {
                biased;
                result = &mut handled => {
                    stored.await?;
                    break result;
                }
                stored = &mut stored => stored?,
            }
        };

        let mut left = Vec::new();
        while let Ok(event) = events.try_recv() {
            left.push(event);
        }
        if result.is_err() && !left.is_empty() {
            self.store(task, &left, Cause::Unnamed).await?;
            left.clear();
        }
        Ok((result, left))
    }

    /// Renews the lease for as long as it is polled. Returns when it is lost, or when
    /// it may be, because the storage has not answered for too long.
    async fn hold(&self, lease: Lease, mut lease_end: Instant) {
        // One more, so that the last renewal comes before the end of the lease.
        let parts = self.options.lease_renewals.saturating_add(1);
        loop {
            sleep(self.options.lease / parts.get()).await;
            let renewed_at = Instant::now();
            match timeout_at(lease_end, self.renew(lease)).await {
                Ok(Ok(true)) => lease_end = renewed_at + self.options.lease,
                Ok(Ok(false)) | Err(_) => return,
                Ok(Err(_)) if Instant::now() >= lease_end => return,
                Ok(Err(error)) => {
                    tracing::warn!(task = %lease.task_id, ?error, "could not renew a lease");
                }
            }
        }
    }

    async fn renew(&self, lease: Lease) -> Result<bool, S::Error> {
        let storage = self.engine.storage();
        let renewal = storage.reschedule(lease, self.options.lease, AttemptUse::Continues);
        renewal.await
    }

    /// Applies the events and removes the task. Repeating is safe, as a stored result
    /// ends the lease.
    async fn finish(&self, task: &ClaimedTask, events: &[P::Event]) -> Result<(), Error<S::Error>> {
        self.store(task, events, Cause::Task(task.lease())).await
    }

    /// Tries for a while, so that a short outage does not throw away work that is done.
    /// Without events, it only removes the task.
    async fn store(
        &self,
        task: &ClaimedTask,
        events: &[P::Event],
        cause: Cause,
    ) -> Result<(), Error<S::Error>> {
        let deadline = Instant::now() + self.options.store_timeout;
        loop {
            let result = if events.is_empty() {
                let finished = self.engine.storage().finish(task.lease());
                finished.await.map(|_| ()).map_err(Error::Storage)
            } else {
                let applied = self.engine.apply(&task.instance, events, cause);
                applied.await.map(|_| ())
            };
            match result {
                Err(error) if Instant::now() < deadline => {
                    log_error(task, &error, "will try again to store the result of a task");
                    sleep(self.options.store_retry_interval).await;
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
    ) -> Result<(), Error<S::Error>> {
        let storage = self.engine.storage();
        let rescheduled = storage.reschedule(task.lease(), delay, attempt);
        rescheduled.await.map_err(Error::Storage)?;
        Ok(())
    }

    fn backoff(&self, attempt: u32) -> Duration {
        let factor = self.options.backoff_factor.saturating_pow(attempt - 1);
        let backoff = self.options.min_backoff.saturating_mul(factor.get());
        backoff.min(self.options.max_backoff)
    }
}

fn log_error(task: &ClaimedTask, error: &impl std::error::Error, message: &str) {
    tracing::warn!(task = %task.id, attempt = task.attempt, ?error, "{message}");
}
