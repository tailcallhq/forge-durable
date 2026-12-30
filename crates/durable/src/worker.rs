use std::future::{Future, pending};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use crate::{AttemptUse, ClaimedTask, ProgramId, Storage};

/// Every setting of a [`Worker`], without defaults: the binary fills them in from its
/// config.
#[derive(Debug, Clone, Copy)]
pub struct WorkerOptions {
    /// How many tasks of all programs together are out for delivery at once.
    pub concurrency: NonZeroUsize,
    /// How long the destination has to start a task, for example while its service is
    /// still booting. After that another worker may take the task. Once it has started,
    /// [`crate::RunnerOptions::lease`] counts.
    pub lease: Duration,
    /// The longest wait before it notices a task that was queued by another process,
    /// or whose delay is over.
    pub poll_interval: Duration,
    /// The shortest wait between two tasks that this worker takes over because their
    /// lease ended, so that a restart does not start them all at once. It takes one at a
    /// time, and other tasks do not wait for them. Zero turns this and the jitter off.
    pub takeover_interval: Duration,
    /// The most that it adds to each of these waits, at random.
    pub takeover_jitter: Duration,
    /// The wait before it delivers a task again that the destination did not take, for
    /// example because the service of the program is down.
    pub refused_delay: Duration,
}

/// Where a [`Worker`] brings the tasks that it claims: a [`crate::Runner`] in the same
/// process, or something that reaches the runners of other processes.
pub trait Destination: Send + Sync + 'static {
    type Error: std::error::Error + Send;

    /// Whose tasks it takes: those of one program, or with `None` those of every
    /// [registered](crate::Engine::register) one.
    fn program(&self) -> Option<ProgramId>;

    /// Completes when a task may have been queued after this call, so that the worker
    /// does not wait for its next poll. The default does not notice any.
    fn queued(&self) -> impl Future<Output = ()> + Send {
        pending()
    }

    /// Returns once the task needs nothing more from the worker.
    fn deliver(&self, task: ClaimedTask) -> impl Future<Output = Delivery<Self::Error>> + Send;
}

/// What a [`Destination`] did with a task.
#[derive(Debug)]
pub enum Delivery<E> {
    /// It has stored what became of the task.
    Handled,
    /// It did not start the task, so this does not count as an attempt.
    Refused(E),
    /// Nobody knows, and the task may still be running. If not, its lease ends.
    Unknown(E),
}

/// Claims the tasks that are due and delivers them. It knows no program, so it stays the
/// same when programs change or new ones appear. Run as many as you like, in any process.
pub struct Worker<S, T> {
    storage: S,
    destination: Arc<T>,
    options: WorkerOptions,
}

impl<S: Clone, T> Clone for Worker<S, T> {
    fn clone(&self) -> Self {
        Self {
            storage: self.storage.clone(),
            destination: self.destination.clone(),
            options: self.options,
        }
    }
}

impl<S: Storage, T: Destination> Worker<S, T> {
    pub fn new(storage: S, destination: T, options: WorkerOptions) -> Self {
        Self {
            storage,
            destination: Arc::new(destination),
            options,
        }
    }

    /// Works until `shutdown` completes, and then finishes what it has started. To
    /// stop at once, drop the future: tasks that run in another process go on there, and
    /// other workers take over the rest when the leases end.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        let mut shutdown = pin!(shutdown);
        let mut running = JoinSet::new();
        // Since when and how long it takes over no leftover task. `None` allows one now.
        let mut takeover_wait: Option<(Instant, Duration)> = None;
        loop {
            // Created before the claim, so that it also sees a task queued during it.
            let mut queued = pin!(self.destination.queued());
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
                () = &mut queued, if has_room => {}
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
        let program = self.destination.program();
        let (storage, lease) = (&self.storage, self.options.lease);
        let claim = storage.claim(program.as_ref(), limit, max_leftovers, lease);
        match claim.await {
            Ok(tasks) => {
                if is_paced && tasks.iter().any(|task| task.leftover) {
                    *takeover_wait = Some((Instant::now(), self.takeover_wait()));
                }
                for task in tasks {
                    let worker = self.clone();
                    running.spawn(async move { worker.deliver(task).await });
                }
            }
            Err(error) => tracing::error!(?error, "could not claim tasks"),
        }
    }

    async fn deliver(&self, task: ClaimedTask) {
        let (id, program, lease) = (task.id, task.program.clone(), task.lease());
        let program = program.as_str();
        match self.destination.deliver(task).await {
            Delivery::Handled => {}
            Delivery::Refused(error) => {
                tracing::warn!(task = %id, program, ?error, "a task was refused");
                let delay = self.options.refused_delay;
                let rescheduled = self.storage.reschedule(lease, delay, AttemptUse::Unused);
                if let Err(error) = rescheduled.await {
                    tracing::warn!(task = %id, program, ?error, "could not give a task back");
                }
            }
            Delivery::Unknown(error) => {
                tracing::warn!(task = %id, program, ?error, "a task has an unknown outcome");
            }
        }
    }

    fn takeover_wait(&self) -> Duration {
        let jitter = rand::random_range(Duration::ZERO..=self.options.takeover_jitter);
        self.options.takeover_interval.saturating_add(jitter)
    }
}

/// The task of a panicked delivery stays leased, so it is tried again once that ends.
fn log_panic(ended: Result<(), tokio::task::JoinError>) {
    if let Err(error) = ended {
        tracing::error!(%error, "the delivery of a task panicked");
    }
}
