use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::{AttemptUse, Backend, Cause, ClaimedTask, Commit, Instance, Lease, Outcome, Snapshot};

/// A [`Backend`] for tests, which forgets everything when the last clone is dropped.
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

struct StoredInstance {
    snapshot: Snapshot,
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

impl Backend for Memory {
    type Error = Infallible;

    async fn load(
        &self,
        program: &str,
        instance: &Instance,
    ) -> Result<Option<Snapshot>, Infallible> {
        let key = (program.to_owned(), instance.clone());
        let tables = self.tables();
        Ok(tables.instances.get(&key).map(|i| i.snapshot.clone()))
    }

    async fn commit(&self, program: &str, commit: Commit) -> Result<Outcome, Infallible> {
        let key = (program.to_owned(), commit.instance.clone());
        let mut tables = self.tables();
        let stored = tables.instances.get(&key);
        let version = stored.map(|instance| instance.snapshot.version);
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

        let snapshot = Snapshot {
            version: version.unwrap_or(0) + 1,
            state: commit.state,
        };
        let stored = tables
            .instances
            .entry(key)
            .or_insert_with(|| StoredInstance {
                snapshot: snapshot.clone(),
                event_ids: HashSet::new(),
            });
        stored.snapshot = snapshot;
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
                program: program.to_owned(),
                instance: commit.instance.clone(),
                command: task.command,
                attempts: 0,
                max_attempts: task.max_attempts,
                due_at: Instant::now() + task.delay,
            };
            tables.tasks.insert(task.id, stored);
        }
        Ok(Outcome::Applied)
    }

    async fn claim(
        &self,
        program: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Infallible> {
        let now = Instant::now();
        let mut tables = self.tables();
        let mut due: Vec<_> = tables
            .tasks
            .iter_mut()
            .filter(|(_, task)| task.program == program && task.due_at <= now)
            .collect();
        due.sort_by_key(|(id, task)| (task.due_at, **id));
        let claimed = due.into_iter().take(limit).map(|(id, task)| {
            task.attempts += 1;
            task.due_at = now + lease;
            ClaimedTask {
                id: *id,
                instance: task.instance.clone(),
                command: task.command.clone(),
                attempt: task.attempts,
                max_attempts: task.max_attempts,
            }
        });
        Ok(claimed.collect())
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
