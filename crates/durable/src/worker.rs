use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bon::Builder;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::task::{JoinSet, unconstrained};
use tokio::time::{Instant, sleep, timeout};

use crate::{
    AttemptUse, Cause, ClaimedTask, Context, Engine, Error, Failure, Handler, Lease, Outcome,
    Program, Storage, Task,
};

/// Every setting of a [`Worker`]. The builder has a default for each of them.
#[derive(Debug, Clone, Copy, Builder)]
#[builder(const)]
pub struct WorkerOptions {
    /// How many commands this worker runs at once.
    #[builder(default = NonZeroUsize::new(10).unwrap())]
    pub concurrency: NonZeroUsize,
    /// How long after a crash another worker takes over. A command renews it until its
    /// result is stored, so it can take longer, but must not block its thread for that
    /// long. Limit storage calls to much less: see "How long a lease lasts" in the guide.
    #[builder(default = Duration::from_secs(30))]
    pub lease: Duration,
    /// How many times it renews a lease in the time that the lease lasts. With more, it
    /// keeps its tasks through more failed renewals, and notices sooner that another
    /// process stopped the instance. If they fail, it adds a few more just before the end.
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
    /// The wait before it looks again at a command that it cannot read, or whose instance
    /// has a state that it cannot read, probably of a newer release.
    #[builder(default = Duration::from_secs(60))]
    pub unreadable_delay: Duration,
    /// How many events it applies in one commit while their handler still runs.
    #[builder(default = NonZeroUsize::new(100).unwrap())]
    pub max_event_batch: NonZeroUsize,
    /// How long it tries to store the result of a task, or to read the state before it
    /// starts one. If it cannot renew the lease meanwhile, another worker may take over.
    /// Also the longest wait until attempts are given back after a slow claim.
    #[builder(default = Duration::from_secs(30))]
    pub store_timeout: Duration,
    /// The wait before it tries again to store a result or to read the state.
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
        // Attempts of a claim that took longer than the lease.
        let mut giving_back = JoinSet::new();
        // Since when and how long it takes over no leftover task. `None` allows one now.
        let mut takeover_wait: Option<(Instant, Duration)> = None;
        loop {
            // Created before the claim, so that it also sees a task queued during it.
            let queued = self.engine.queued().notified();
            let free = self.options.concurrency.get() - running.len();
            if free > 0 {
                self.start(free, &mut takeover_wait, &mut running, &mut giving_back)
                    .await;
            }
            // Before the next claim, which could otherwise take over some of these tasks, as
            // their leases are over. Then their attempts would count. A shutdown waits too.
            while !giving_back.is_empty() {
                tokio::select! {
                    biased;
                    Some(ended) = running.join_next() => log_panic(ended),
                    Some(ended) = giving_back.join_next() => log_panic(ended),
                }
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
        giving_back: &mut JoinSet<()>,
    ) {
        takeover_wait.take_if(|(since, wait)| since.elapsed() >= *wait);
        let is_paced = !self.options.takeover_interval.is_zero();
        let max_leftovers = match takeover_wait {
            Some(_) => 0,
            None if is_paced => 1,
            None => limit,
        };
        let program = self.engine.program().id();
        let leased_at = Instant::now();
        // From before the claim, so that it also sees a stop right after it.
        let stops = self.engine.stops();
        let storage = self.engine.storage();
        let claim = storage.claim(&program, limit, max_leftovers, self.options.lease);
        match claim.await {
            Ok(tasks) => {
                if is_paced && tasks.iter().any(|task| task.leftover) {
                    *takeover_wait = Some((Instant::now(), self.takeover_wait()));
                }
                let claim = leased_at.elapsed();
                // Never after `hold` has sent a renewal: one that arrives late could renew
                // the lease of the next claim, which gets the same attempt number.
                if claim >= self.options.lease {
                    for task in tasks {
                        let worker = self.clone();
                        giving_back.spawn(async move { worker.give_back(&task, claim).await });
                    }
                    return;
                }
                for task in tasks {
                    let worker = self.clone();
                    let stops = stops.clone();
                    running.spawn(async move {
                        if let Err(error) = worker.process(&task, leased_at, stops).await {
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

    async fn process(
        &self,
        task: &ClaimedTask,
        leased_at: Instant,
        stops: watch::Receiver<()>,
    ) -> Result<(), Error<S::Error>> {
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
        // A handler that always has work ready uses up the budget that Tokio gives a task
        // for each poll. What runs beside it must go on without one.
        let mut held = Box::pin(unconstrained(self.hold(task.lease(), leased_at, stops)));
        let readable = tokio::select! {
            biased;
            // First, as the lease can be over already after a slow claim. The attempt counts,
            // as a renewal may be on its way: see `start`.
            () = &mut held => {
                tracing::warn!(task = %task.id, "dropped a task before its command started");
                return Ok(());
            }
            readable = self.check_state(task) => readable,
        };
        if let Err(error) = readable {
            log_error(task, &error, "left a task, as it cannot read the state");
            // A renewal must not wait with a connection that this needs.
            drop(held);
            let delay = self.options.unreadable_delay;
            return self.reschedule(task, delay, AttemptUse::Unused).await;
        }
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
        let performed = tokio::select! {
            biased;
            performed = self.perform(task, handled, events) => performed?,
            () = &mut held => None,
        };
        let Some((result, last_events)) = performed else {
            tracing::warn!(task = %task.id, "dropped a task that was stopped or lost its lease");
            return Ok(());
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

    /// Fails if this release cannot read the state of the instance, so that it could not
    /// store the result of the command either. Waits for the end of a short outage.
    async fn check_state(&self, task: &ClaimedTask) -> Result<(), Error<S::Error>> {
        let started_at = Instant::now();
        loop {
            match self.engine.state(&task.instance).await {
                Err(error @ Error::Storage(_))
                    if started_at.elapsed() < self.options.store_timeout =>
                {
                    log_error(task, &error, "will try again to read the state");
                    sleep(self.options.store_retry_interval).await;
                }
                result => return result.map(|_| ()),
            }
        }
    }

    /// Applies the events of a handler while it runs. Returns its result with the events
    /// that are left for the commit that removes the task: none after an error, as the
    /// task may stay. Returns `None` once an event is refused because the lease is lost.
    async fn perform(
        &self,
        task: &ClaimedTask,
        handled: impl Future<Output = Result<(), H::Error>>,
        mut events: UnboundedReceiver<P::Event>,
    ) -> Result<Option<Performed<P, H>>, Error<S::Error>> {
        let cause = Cause::Running(task.lease());
        let max_batch = self.options.max_event_batch.get();
        let mut handled = pin!(handled);
        let result = loop {
            let mut batch = Vec::new();
            // Looks at the handler first: if it is done, its last events are left. It may
            // have used up the budget, so the rest needs none, as in `process`.
            tokio::select! {
                biased;
                result = &mut handled => break result,
                _ = unconstrained(events.recv_many(&mut batch, max_batch)) => {}
            }
            let mut stored = pin!(unconstrained(self.store(task, &batch, cause)));
            let (is_held, result) = tokio::select! {
                biased;
                result = &mut handled => (stored.await?, Some(result)),
                stored = &mut stored => (stored?, None),
            };
            if !is_held {
                return Ok(None);
            }
            if let Some(result) = result {
                break result;
            }
        };

        let mut left = Vec::new();
        while let Ok(event) = events.try_recv() {
            left.push(event);
        }
        if result.is_err() && !left.is_empty() {
            if !self.store(task, &left, cause).await? {
                return Ok(None);
            }
            left.clear();
        }
        Ok(Some((result, left)))
    }

    /// Renews the lease for as long as it is polled. Returns when it is lost, or when
    /// it may be, because the storage has not answered for too long. After any stop, it
    /// renews at once to find out whether the lease was lost by it.
    async fn hold(&self, lease: Lease, mut leased_at: Instant, mut stops: watch::Receiver<()>) {
        // One more, so that the last renewal comes before the end of the lease.
        let part = self.options.lease / self.options.lease_renewals.get().saturating_add(1);
        // Tokio's timer is no finer. A wait of zero would try again without a pause.
        let part = part.max(Duration::from_millis(1));
        // Whether it has sent a renewal of this lease, without those after a stop.
        let mut tried = false;
        loop {
            // Not the time of its end, which can be too far away for an `Instant`.
            let left = self.options.lease.saturating_sub(leased_at.elapsed());
            if left.is_zero() {
                return;
            }
            // Less than a part is left after failed renewals or a slow claim. Each try then
            // comes sooner than the one before, but at most three of them fit in.
            let wait = if left > part { part } else { left / 2 };
            let renewal = async {
                tokio::select! {
                    () = sleep(wait), if !tried || wait >= part / 10 => tried = true,
                    // Never fails, as this worker keeps the sender in its engine.
                    _ = stops.changed() => {}
                }
                let renewed_at = Instant::now();
                let storage = self.engine.storage();
                let renewed = storage.reschedule(lease, self.options.lease, AttemptUse::Continues);
                (renewed_at, renewed.await)
            };
            // Includes the sleep, as the lease can end during it after a failed renewal.
            match timeout(left, renewal).await {
                Ok((renewed_at, Ok(true))) => (leased_at, tried) = (renewed_at, false),
                Ok((_, Ok(false))) | Err(_) => return,
                Ok((_, Err(error))) => {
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
            stored = &mut stored => return stored.map(|_| ()),
            () = held => {}
        }
        stored.await.map(|_| ())
    }

    /// Tries for a while, so that a short outage does not throw away work that is done. An
    /// error of the JSON would stay, so it is returned at once. Without events, it only
    /// removes the task. Returns whether the lease was still held: if not, nothing is stored.
    async fn store(
        &self,
        task: &ClaimedTask,
        events: &[P::Event],
        cause: Cause,
    ) -> Result<bool, Error<S::Error>> {
        let started_at = Instant::now();
        loop {
            let result = if events.is_empty() {
                let finished = self.engine.storage().finish(task.lease());
                finished.await.map_err(Error::Storage)
            } else {
                let applied = self.engine.apply(&task.instance, events, cause);
                applied.await.map(|outcome| outcome == Outcome::Applied)
            };
            match result {
                Err(Error::Stopped) => return Ok(false),
                Err(error @ Error::Storage(_))
                    if started_at.elapsed() < self.options.store_timeout =>
                {
                    log_error(task, &error, "will try again to store the result of a task");
                    sleep(self.options.store_retry_interval).await;
                }
                result => return result,
            }
        }
    }

    /// After a claim that took longer than the lease. One call that is not repeated: a late
    /// one could take back the attempt of the next claim.
    async fn give_back(&self, task: &ClaimedTask, claim: Duration) {
        tracing::warn!(
            task = %task.id,
            attempt = task.attempt,
            lease = ?self.options.lease,
            ?claim,
            "did not start a command, as the claim took longer than the lease",
        );
        let storage = self.engine.storage();
        let given_back = storage.reschedule(task.lease(), Duration::ZERO, AttemptUse::Unused);
        let (task, attempt) = (task.id, task.attempt);
        match timeout(self.options.store_timeout, given_back).await {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => tracing::warn!(
                %task,
                attempt,
                "an attempt counts although its command did not start, as the lease was lost",
            ),
            Ok(Err(error)) => tracing::warn!(
                %task,
                attempt,
                ?error,
                "an attempt may count although its command did not start, as giving it back failed",
            ),
            Err(_) => tracing::warn!(
                %task,
                attempt,
                "an attempt may count although its command did not start, as giving it back took too long",
            ),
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

/// The result of a handler, with the events that are not applied yet.
type Performed<P, H> = (
    Result<(), <H as Handler<P>>::Error>,
    Vec<<P as Program>::Event>,
);

/// The task of a panicked handler stays leased, so it is tried again once that ends.
fn log_panic(ended: Result<(), tokio::task::JoinError>) {
    if let Err(error) = ended {
        tracing::error!(%error, "a task panicked");
    }
}

fn log_error(task: &ClaimedTask, error: &impl std::error::Error, message: &str) {
    tracing::warn!(task = %task.id, attempt = task.attempt, ?error, "{message}");
}
