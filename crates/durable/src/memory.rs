use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::mem;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, Lease, Outcome, ProgramId, Snapshot, Storage,
};

/// A [`Storage`] for tests, which forgets everything when the last clone is dropped.
/// Its clock starts at 1970-01-01 00:00 UTC, a Thursday, and follows Tokio's clock: a test
/// can pause that, and move it with `tokio::time::advance`.
#[derive(Clone)]
pub struct Memory {
    created_at: Instant,
    tables: Arc<Mutex<Tables>>,
}

#[derive(Default)]
struct Tables {
    /// By program and instance.
    instances: HashMap<(ProgramId, Instance), StoredInstance>,
    tasks: HashMap<Uuid, StoredTask>,
}

#[derive(Default)]
struct StoredInstance {
    version: i64,
    state: String,
    is_stopped: bool,
    event_ids: HashSet<Uuid>,
}

struct StoredTask {
    program: ProgramId,
    instance: Instance,
    command: String,
    attempts: u32,
    max_attempts: Option<NonZeroU32>,
    /// How long after the start of the clock.
    due_at: Duration,
    /// Whether `due_at` is the end of a lease.
    leased: bool,
    /// Whether its instance is stopped, so that no one can claim it.
    is_held: bool,
}

impl Default for Memory {
    fn default() -> Self {
        Self {
            created_at: Instant::now(),
            tables: Arc::default(),
        }
    }
}

impl Memory {
    /// The time after this delay, or the latest possible one if that is too far away.
    fn time_after(&self, delay: Duration) -> Duration {
        self.created_at.elapsed().saturating_add(delay)
    }

    fn tables(&self) -> MutexGuard<'_, Tables> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Tables {
    fn leased(&mut self, lease: Lease) -> Option<&mut StoredTask> {
        let task = self.tasks.get_mut(&lease.task_id)?;
        (task.leased && task.attempts == lease.attempt).then_some(task)
    }

    fn of_instance(
        &mut self,
        program: &ProgramId,
        instance: &Instance,
    ) -> impl Iterator<Item = &mut StoredTask> {
        let tasks = self.tasks.values_mut();
        tasks.filter(move |task| task.program == *program && task.instance == *instance)
    }
}

impl Storage for Memory {
    type Error = Infallible;

    fn now(&self) -> SystemTime {
        UNIX_EPOCH + self.created_at.elapsed()
    }

    async fn load(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> Result<Option<Snapshot>, Infallible> {
        let key = (program.clone(), instance.clone());
        let tables = self.tables();
        let stored = tables.instances.get(&key);
        Ok(stored.map(|stored| Snapshot {
            version: stored.version,
            state: stored.state.clone(),
            is_stopped: stored.is_stopped,
        }))
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> Result<Outcome, Infallible> {
        let key = (program.clone(), commit.instance.clone());
        let mut tables = self.tables();
        let stored = tables.instances.get(&key);
        let version = stored.map(|instance| instance.version);
        let refused = match commit.cause {
            Cause::Named(id) if stored.is_some_and(|i| i.event_ids.contains(&id)) => {
                Some(Outcome::Ignored)
            }
            Cause::Task(lease) | Cause::Running(lease) if tables.leased(lease).is_none() => {
                Some(Outcome::Ignored)
            }
            _ => (version != commit.base).then_some(Outcome::Conflict),
        };
        if let Some(outcome) = refused {
            return Ok(outcome);
        }

        let stored = tables.instances.entry(key).or_default();
        stored.version += 1;
        stored.state = commit.state;
        match commit.cause {
            Cause::Unnamed | Cause::Running(_) => {}
            Cause::Named(id) => {
                stored.event_ids.insert(id);
            }
            Cause::Task(lease) => {
                tables.tasks.remove(&lease.task_id);
            }
            Cause::Resume => {
                stored.is_stopped = false;
                for task in tables.of_instance(program, &commit.instance) {
                    task.is_held = false;
                }
            }
        }
        for task in commit.tasks {
            let stored = StoredTask {
                program: program.clone(),
                instance: commit.instance.clone(),
                command: task.command,
                attempts: 0,
                max_attempts: task.max_attempts,
                due_at: self.time_after(task.delay),
                leased: false,
                is_held: false,
            };
            tables.tasks.insert(task.id, stored);
        }
        Ok(Outcome::Applied)
    }

    async fn stop(&self, program: &ProgramId, instance: &Instance) -> Result<bool, Infallible> {
        let key = (program.clone(), instance.clone());
        let mut tables = self.tables();
        let Some(stored) = tables.instances.get_mut(&key) else {
            return Ok(false);
        };
        stored.version += 1;
        if mem::replace(&mut stored.is_stopped, true) {
            return Ok(false);
        }
        for task in tables.of_instance(program, instance) {
            task.is_held = true;
            if mem::take(&mut task.leased) {
                task.due_at = self.time_after(Duration::ZERO);
            }
        }
        Ok(true)
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Infallible> {
        let now = self.time_after(Duration::ZERO);
        let mut tables = self.tables();
        let mut due: Vec<_> = tables
            .tasks
            .iter_mut()
            .filter(|(_, task)| task.program == *program && !task.is_held && task.due_at <= now)
            .collect();
        due.sort_by_key(|(id, task)| (task.due_at, **id));
        let (leftovers, others): (Vec<_>, Vec<_>) =
            due.into_iter().partition(|(_, task)| task.leased);
        let due = leftovers.into_iter().take(max_leftovers).chain(others);
        let claimed = due.take(limit).map(|(id, task)| {
            let leftover = mem::replace(&mut task.leased, true);
            task.attempts += 1;
            task.due_at = now.saturating_add(lease);
            ClaimedTask {
                id: *id,
                instance: task.instance.clone(),
                command: task.command.clone(),
                attempt: task.attempts,
                max_attempts: task.max_attempts,
                leftover,
            }
        });
        Ok(claimed.collect())
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<bool, Infallible> {
        let mut tables = self.tables();
        let Some(task) = tables.leased(lease) else {
            return Ok(false);
        };
        let due_at = self.time_after(delay);
        task.leased = attempt == AttemptUse::Continues;
        task.due_at = if task.leased {
            task.due_at.max(due_at)
        } else {
            due_at
        };
        if attempt == AttemptUse::Unused {
            task.attempts -= 1;
        }
        Ok(true)
    }

    async fn finish(&self, lease: Lease) -> Result<bool, Infallible> {
        let mut tables = self.tables();
        let held = tables.leased(lease).is_some();
        if held {
            tables.tasks.remove(&lease.task_id);
        }
        Ok(held)
    }
}
