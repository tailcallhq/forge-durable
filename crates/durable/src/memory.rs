use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    AttemptUse, Cause, ClaimedTask, Commit, Driver, Instance, Json, Lease, Outcome, Program,
    Snapshot,
};

/// A [`Driver`] for tests, which forgets everything when the last clone is dropped.
/// It follows Tokio's clock, so tests can pause time.
#[derive(Clone, Default)]
pub struct Memory {
    tables: Arc<Mutex<Tables>>,
}

#[derive(Default)]
struct Tables {
    /// By program and instance.
    instances: HashMap<(String, Instance), StoredInstance>,
    tasks: HashMap<Uuid, StoredTask>,
}

#[derive(Default)]
struct StoredInstance {
    version: i64,
    state: String,
    event_ids: HashSet<Uuid>,
}

struct StoredTask {
    program: String,
    instance: Instance,
    command: String,
    attempts: u32,
    max_attempts: Option<NonZeroU32>,
    due_at: Instant,
}

impl Memory {
    fn tables(&self) -> MutexGuard<'_, Tables> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Tables {
    fn leased(&mut self, lease: Lease) -> Option<&mut StoredTask> {
        let task = self.tasks.get_mut(&lease.task_id)?;
        (task.attempts == lease.attempt).then_some(task)
    }
}

impl Driver for Memory {
    type Error = Infallible;

    async fn load<P: Program>(
        &self,
        program: &P,
        instance: &Instance,
    ) -> Result<Option<Snapshot<P::State>>, Infallible> {
        let key = (program.name().to_owned(), instance.clone());
        let tables = self.tables();
        let stored = tables.instances.get(&key);
        Ok(stored.map(|stored| Snapshot {
            version: stored.version,
            state: Json::from_stored(stored.state.clone()),
        }))
    }

    async fn commit<P: Program>(
        &self,
        program: &P,
        commit: Commit<P::State, P::Command>,
    ) -> Result<Outcome, Infallible> {
        let key = (program.name().to_owned(), commit.instance.clone());
        let mut tables = self.tables();
        let stored = tables.instances.get(&key);
        let version = stored.map(|instance| instance.version);
        let refused = match commit.cause {
            Cause::Named(id) if stored.is_some_and(|i| i.event_ids.contains(&id)) => {
                Some(Outcome::Duplicate)
            }
            Cause::Task(lease) if tables.leased(lease).is_none() => Some(Outcome::LeaseLost),
            _ => (version != commit.base).then_some(Outcome::Conflict),
        };
        if let Some(outcome) = refused {
            return Ok(outcome);
        }

        let stored = tables.instances.entry(key).or_default();
        stored.version += 1;
        stored.state = commit.state.into_string();
        match commit.cause {
            Cause::Unnamed => {}
            Cause::Named(id) => {
                stored.event_ids.insert(id);
            }
            Cause::Task(lease) => {
                tables.tasks.remove(&lease.task_id);
            }
        }
        for task in commit.tasks {
            let stored = StoredTask {
                program: program.name().to_owned(),
                instance: commit.instance.clone(),
                command: task.command.into_string(),
                attempts: 0,
                max_attempts: task.max_attempts,
                due_at: Instant::now() + task.delay,
            };
            tables.tasks.insert(task.id, stored);
        }
        Ok(Outcome::Applied)
    }

    async fn claim<P: Program>(
        &self,
        program: &P,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask<P::Command>>, Infallible> {
        let now = Instant::now();
        let mut tables = self.tables();
        let mut due: Vec<_> = tables
            .tasks
            .iter_mut()
            .filter(|(_, task)| task.program == program.name() && task.due_at <= now)
            .collect();
        due.sort_by_key(|(id, task)| (task.due_at, **id));
        let claimed = due.into_iter().take(limit).map(|(id, task)| {
            task.attempts += 1;
            task.due_at = now + lease;
            ClaimedTask {
                id: *id,
                instance: task.instance.clone(),
                command: Json::from_stored(task.command.clone()),
                attempt: task.attempts,
                max_attempts: task.max_attempts,
            }
        });
        Ok(claimed.collect())
    }

    async fn has_tasks<P: Program>(
        &self,
        program: &P,
        instance: Option<&Instance>,
    ) -> Result<bool, Infallible> {
        let has_tasks = self.tables().tasks.values().any(|task| {
            task.program == program.name() && instance.is_none_or(|i| task.instance == *i)
        });
        Ok(has_tasks)
    }

    async fn renew(&self, lease: Lease, duration: Duration) -> Result<bool, Infallible> {
        let mut tables = self.tables();
        let task = tables.leased(lease);
        Ok(task
            .map(|task| task.due_at = Instant::now() + duration)
            .is_some())
    }

    async fn put_back(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<bool, Infallible> {
        let mut tables = self.tables();
        let Some(task) = tables.leased(lease) else {
            return Ok(false);
        };
        task.due_at = Instant::now() + delay;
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
