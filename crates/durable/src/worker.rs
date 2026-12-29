use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout_at};

use crate::json::decode;
use crate::{
    AttemptUse, Backend, Cause, ClaimedTask, Engine, Error, Failure, Handler, Lease, Program, Task,
};

/// The binary fills these in from its config.
#[derive(Debug, Clone, Copy)]
pub struct WorkerOptions {
    /// How many commands this worker runs at once.
    pub concurrency: NonZeroUsize,
    /// How long after a crash another worker takes over. A running command keeps
    /// renewing its lease, so it can take longer than this.
    pub lease: Duration,
    /// The longest wait before it notices a task that was queued by another process,
    /// or whose delay is over.
    pub poll_interval: Duration,
    /// Of a command that sets no maximum of its own.
    pub max_attempts: NonZeroU32,
    /// The wait after the first failed attempt. It doubles with each further one.
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

/// Runs the queued commands of a program and applies the events that come out. Run as
/// many as you like, in any process.
pub struct Worker<P, B, H> {
    engine: Engine<P, B>,
    handler: Arc<H>,
    options: WorkerOptions,
}

impl<P, B: Clone, H> Clone for Worker<P, B, H> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            handler: self.handler.clone(),
            options: self.options,
        }
    }
}

impl<P: Program, B: Backend, H: Handler<P>> Worker<P, B, H> {
    /// The handler can keep a clone of the engine, to send events while it runs.
    pub fn new(engine: Engine<P, B>, handler: H, options: WorkerOptions) -> Self {
        Self {
            engine,
            handler: Arc::new(handler),
            options,
        }
    }

    /// Works until `shutdown` completes, and then finishes what it has started. To
    /// stop at once, drop the future: other workers take over when the leases end.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        let mut shutdown = pin!(shutdown);
        let mut running = JoinSet::new();
        loop {
            // Created before the claim, so that it also sees a task queued during it.
            let queued = self.engine.queued().notified();
            let free = self.options.concurrency.get() - running.len();
            if free > 0 {
                self.start(free, &mut running).await;
            }
            let has_room = running.len() < self.options.concurrency.get();
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                Some(ended) = running.join_next() => log_panic(ended),
                () = queued, if has_room => {}
                () = sleep(self.options.poll_interval), if has_room => {}
            }
        }
        while let Some(ended) = running.join_next().await {
            log_panic(ended);
        }
    }

    async fn start(&self, limit: usize, running: &mut JoinSet<()>) {
        let program = self.engine.program().name();
        let lease_end = Instant::now() + self.options.lease;
        let claim = self
            .engine
            .backend()
            .claim(program, limit, self.options.lease);
        match claim.await {
            Ok(tasks) => {
                for task in tasks {
                    let worker = self.clone();
                    running.spawn(async move {
                        if let Err(error) = worker.process(&task, lease_end).await {
                            log_error(&task, &error, "could not store the result of a task");
                        }
                    });
                }
            }
            Err(error) => tracing::error!(program, ?error, "could not claim tasks"),
        }
    }

    async fn process(&self, task: &ClaimedTask, lease_end: Instant) -> Result<(), Error<B::Error>> {
        let command = match decode::<P::Command, B::Error>(&task.command) {
            Ok(command) => command,
            // Probably queued by a newer release. This worker will not learn to read
            // it, but one of that release can.
            Err(error) => {
                log_error(task, &error, "left a task for another release");
                let delay = self.options.max_backoff;
                return self.put_back(task, delay, AttemptUse::Unused).await;
            }
        };
        let max_attempts = task.max_attempts.unwrap_or(self.options.max_attempts).get();
        if task.attempt > max_attempts {
            let event = self.engine.program().failed(command, Failure::Interrupted);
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
                    return self.put_back(task, delay, AttemptUse::Counts).await;
                }
                let failure = Failure::Failed(error.to_string());
                let event = self
                    .engine
                    .program()
                    .failed(decode(&task.command)?, failure);
                self.finish(task, Some(event)).await
            }
        }
    }

    /// Renews the lease for as long as it is polled. Returns when it is lost, or when
    /// it may be, because the backend has not answered for too long.
    async fn hold(&self, lease: Lease, mut lease_end: Instant) {
        loop {
            sleep(self.options.lease / 3).await;
            let renewed_at = Instant::now();
            let renewal = self.engine.backend().renew(lease, self.options.lease);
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
    ) -> Result<(), Error<B::Error>> {
        let deadline = Instant::now() + self.options.lease;
        loop {
            let result = match &event {
                Some(event) => {
                    let cause = Cause::Task(task.lease());
                    let applied = self.engine.apply(&task.instance, event.clone(), cause);
                    applied.await.map(|_| ())
                }
                None => {
                    let finished = self.engine.backend().finish(task.lease());
                    finished.await.map(|_| ()).map_err(Error::Backend)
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

    async fn put_back(
        &self,
        task: &ClaimedTask,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<(), Error<B::Error>> {
        let put_back = self.engine.backend().put_back(task.lease(), delay, attempt);
        put_back.await.map_err(Error::Backend)?;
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
