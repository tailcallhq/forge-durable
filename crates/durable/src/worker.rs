use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bon::Builder;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout_at};

use crate::{
    AttemptUse, Cause, ClaimedTask, Context, Engine, Error, Failure, Handler, Lease, Program,
    Storage, Task,
};

/// Every setting of a [`Worker`]. The builder has a default for each of them.
#[derive(Debug, Clone, Copy, Builder)]
#[builder(const)]
pub struct WorkerOptions {
    /// How many commands this worker runs at once.
    #[builder(default = NonZeroUsize::new(10).unwrap())]
    pub concurrency: NonZeroUsize,
    /// How long after a crash another worker takes over. A command keeps renewing its
    /// lease until its result is stored, so it can take longer than this.
    #[builder(default = Duration::from_secs(30))]
    pub lease: Duration,
    /// How many times it renews a lease in the time that the lease lasts. With more, it
    /// keeps its tasks through more failed renewals.
    #[builder(default = NonZeroU32::new(2).unwrap())]
    pub lease_renewals: NonZeroU32,
    /// The longest wait before it notices a task that was queued by another process,
    /// or whose delay is over.
    #[builder(default = Duration::from_secs(1))]
    pub poll_interval: Duration,
    /// The shortest wait between two tasks that this worker takes over because their
    /// lease ended, so that a restart does not start them all at once. It takes one at a
    /// time, and other tasks do not wait for them. Zero turns this and the jitter off.
    #[builder(default = Duration::from_millis(100))]
    pub takeover_interval: Duration,
    /// The most that it adds to each of these waits, at random.
    #[builder(default = Duration::from_millis(100))]
    pub takeover_jitter: Duration,
    /// Of a command that sets no maximum of its own.
    #[builder(default = NonZeroU32::new(5).unwrap())]
    pub max_attempts: NonZeroU32,
    /// The wait after the first failed attempt.
    #[builder(default = Duration::from_secs(1))]
    pub min_backoff: Duration,
    /// Multiplies the wait after each further failed attempt. With 1, it stays the same.
    #[builder(default = NonZeroU32::new(2).unwrap())]
    pub backoff_factor: NonZeroU32,
    #[builder(default = Duration::from_secs(300))]
    pub max_backoff: Duration,
    /// The wait before it looks again at a command that it cannot read, probably of a
    /// newer release.
    #[builder(default = Duration::from_secs(60))]
    pub unreadable_delay: Duration,
    /// How many events it applies in one commit while their handler still runs.
    #[builder(default = NonZeroUsize::new(100).unwrap())]
    pub max_event_batch: NonZeroUsize,
    /// How long it tries to store the result of a task. If it cannot renew the lease
    /// meanwhile, another worker may repeat the task anyway.
    #[builder(default = Duration::from_secs(30))]
    pub store_timeout: Duration,
    /// The wait before it tries again to store a result.
    #[builder(default = Duration::from_secs(1))]
    pub store_retry_interval: Duration,
}

/// Runs the queued commands of a program and applies the events that come out. Run as
/// many as you like, in any process.
pub struct Worker<P, S, H> {
    engine: Engine<P, S>,
    handler: Arc<H>,
    options: WorkerOptions,
}

impl<P, S: Clone, H> Clone for Worker<P, S, H> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            handler: self.handler.clone(),
            options: self.options,
        }
    }
}

impl<P: Program, S: Storage, H: Handler<P>> Worker<P, S, H> {
    /// The handler can keep a clone of the engine, to send events while it runs.
    pub fn new(engine: Engine<P, S>, handler: H, options: WorkerOptions) -> Self {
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
        // Since when and how long it takes over no leftover task. `None` allows one now.
        let mut takeover_wait: Option<(Instant, Duration)> = None;
        loop {
            // Created before the claim, so that it also sees a task queued during it.
            let queued = self.engine.queued().notified();
            let free = self.options.concurrency.get() - running.len();
            if free > 0 {
                self.start(free, &mut takeover_wait, &mut running).await;
            }
            let has_room = running.len() < self.options.concurrency.get();
            let next_look = takeover_wait.map_or(self.options.poll_interval, |(since, wait)| {
                let left = wait.saturating_sub(since.elapsed());
                left.min(self.options.poll_interval)
            });
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                Some(ended) = running.join_next() => log_panic(ended),
                () = queued, if has_room => {}
                () = sleep(next_look), if has_room => {}
            }
        }
        while let Some(ended) = running.join_next().await {
            log_panic(ended);
        }
    }

    async fn start(
        &self,
        limit: usize,
        takeover_wait: &mut Option<(Instant, Duration)>,
        running: &mut JoinSet<()>,
    ) {
        takeover_wait.take_if(|(since, wait)| since.elapsed() >= *wait);
        let is_paced = !self.options.takeover_interval.is_zero();
        let max_leftovers = match takeover_wait {
            Some(_) => 0,
            None if is_paced => 1,
            None => limit,
        };
        let program = self.engine.program().id();
        let lease_end = Instant::now() + self.options.lease;
        let storage = self.engine.storage();
        let claim = storage.claim(&program, limit, max_leftovers, self.options.lease);
        match claim.await {
            Ok(tasks) => {
                if is_paced && tasks.iter().any(|task| task.leftover) {
                    *takeover_wait = Some((Instant::now(), self.takeover_wait()));
                }
                for task in tasks {
                    let worker = self.clone();
                    running.spawn(async move {
                        if let Err(error) = worker.process(&task, lease_end).await {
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

    async fn process(&self, task: &ClaimedTask, lease_end: Instant) -> Result<(), Error<S::Error>> {
        let command = match serde_json::from_str(&task.command) {
            Ok(command) => command,
            // Probably queued by a newer release. This worker will not learn to read
            // it, but one of that release can.
            Err(error) => {
                log_error(task, &error, "left a task for another release");
                let delay = self.options.unreadable_delay;
                return self.reschedule(task, delay, AttemptUse::Unused).await;
            }
        };
        let mut held = Box::pin(self.hold(task.lease(), lease_end));
        let max_attempts = task.max_attempts.unwrap_or(self.options.max_attempts).get();
        if task.attempt > max_attempts {
            let event = self.engine.program().failed(command, Failure::Interrupted);
            return self.finish(task, &[event], held).await;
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
            () = &mut held => {
                tracing::warn!(task = %task.id, "stopped a task whose lease was lost");
                return Ok(());
            }
        };
        match result {
            Ok(()) => self.finish(task, &last_events, held).await,
            Err(error) => {
                log_error(task, &error, "an attempt at a task failed");
                if task.attempt < max_attempts {
                    // A renewal must not wait with a connection that this needs.
                    drop(held);
                    let delay = self.backoff(task.attempt);
                    return self.reschedule(task, delay, AttemptUse::Counts).await;
                }
                let failure = Failure::Failed(error.to_string());
                let command = serde_json::from_str(&task.command).map_err(Error::Decode)?;
                let event = self.engine.program().failed(command, failure);
                self.finish(task, &[event], held).await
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
            let storage = self.engine.storage();
            let renewal = storage.reschedule(lease, self.options.lease, AttemptUse::Continues);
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

    /// Applies the events and removes the task. Repeating is safe, as a stored result
    /// ends the lease. Keeps the lease meanwhile, or another worker repeats a command
    /// that is done. Goes on without it, as maybe no one has claimed the task yet.
    async fn finish(
        &self,
        task: &ClaimedTask,
        events: &[P::Event],
        held: impl Future<Output = ()>,
    ) -> Result<(), Error<S::Error>> {
        let mut stored = pin!(self.store(task, events, Cause::Task(task.lease())));
        tokio::select! {
            biased;
            stored = &mut stored => return stored,
            () = held => {}
        }
        stored.await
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

    fn takeover_wait(&self) -> Duration {
        let jitter = rand::random_range(Duration::ZERO..=self.options.takeover_jitter);
        self.options.takeover_interval.saturating_add(jitter)
    }

    fn backoff(&self, attempt: u32) -> Duration {
        let factor = self.options.backoff_factor.saturating_pow(attempt - 1);
        let backoff = self.options.min_backoff.saturating_mul(factor.get());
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
