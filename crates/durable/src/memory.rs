use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::mem;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, Lease, Outcome, ProgramId, Snapshot, Storage,
};

/// A [`Storage`] for tests, which forgets everything when the last clone is dropped.
/// It follows Tokio's clock, so tests can pause time.
#[derive(Clone, Default)]
pub struct Memory {
    tables: Arc<Mutex<Tables>>,
}

#[derive(Default)]
struct Tables {
    /// By program and instance.
    instances: HashMap<(ProgramId, Instance), StoredInstance>,
    tasks: HashMap<Uuid, StoredTask>,
    addresses: HashMap<ProgramId, String>,
}

#[derive(Default)]
struct StoredInstance {
    version: i64,
    state: String,
    event_ids: HashSet<Uuid>,
}

struct StoredTask {
    program: ProgramId,
    instance: Instance,
    command: String,
    attempts: u32,
    max_attempts: Option<NonZeroU32>,
    due_at: Instant,
    /// Whether `due_at` is the end of a lease.
    leased: bool,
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

impl Storage for Memory {
    type Error = Infallible;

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
            Cause::Task(lease) if tables.leased(lease).is_none() => Some(Outcome::Ignored),
            _ => (version != commit.base).then_some(Outcome::Conflict),
        };
        if let Some(outcome) = refused {
            return Ok(outcome);
        }

        let stored = tables.instances.entry(key).or_default();
        stored.version += 1;
        stored.state = commit.state;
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
                program: program.clone(),
                instance: commit.instance.clone(),
                command: task.command,
                attempts: 0,
                max_attempts: task.max_attempts,
                due_at: Instant::now() + task.delay,
                leased: false,
            };
            tables.tasks.insert(task.id, stored);
        }
        Ok(Outcome::Applied)
    }

    async fn register(&self, program: &ProgramId, address: &str) -> Result<(), Infallible> {
        let addresses = &mut self.tables().addresses;
        addresses.insert(program.clone(), address.to_owned());
        Ok(())
    }

    async fn claim(
        &self,
        program: Option<&ProgramId>,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Infallible> {
        let now = Instant::now();
        let mut tables = self.tables();
        let Tables {
            tasks, addresses, ..
        } = &mut *tables;
        let is_wanted = |task: &StoredTask| match program {
            Some(program) => task.program == *program,
            None => addresses.contains_key(&task.program),
        };
        let mut due: Vec<_> = tasks
            .iter_mut()
            .filter(|(_, task)| is_wanted(task) && task.due_at <= now)
            .collect();
        due.sort_by_key(|(id, task)| (task.due_at, **id));
        let (leftovers, others): (Vec<_>, Vec<_>) =
            due.into_iter().partition(|(_, task)| task.leased);
        let due = leftovers.into_iter().take(max_leftovers).chain(others);
        let claimed = due.take(limit).map(|(id, task)| {
            let leftover = mem::replace(&mut task.leased, true);
            task.attempts += 1;
            task.due_at = now + lease;
            ClaimedTask {
                id: *id,
                program: task.program.clone(),
                address: addresses.get(&task.program).cloned(),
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
        task.due_at = Instant::now() + delay;
        task.leased = attempt == AttemptUse::Continues;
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
