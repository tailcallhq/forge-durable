use std::mem;
use std::num::NonZeroU32;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, InstanceId, Lease, OrgId, Outcome, Owner,
    ProgramId, Snapshot, UserId,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::error::Error;

/// The content of the file.
#[derive(Default, Serialize, Deserialize)]
pub struct Tables {
    instances: Vec<StoredInstance>,
    tasks: Vec<StoredTask>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Key {
    program: String,
    org_id: String,
    user_id: String,
    id: String,
}

#[derive(Serialize, Deserialize)]
struct StoredInstance {
    key: Key,
    version: i64,
    state: Box<RawValue>,
    /// Older files do not say.
    #[serde(default)]
    is_stopped: bool,
    /// Of the events that it must not take twice.
    event_ids: Vec<Uuid>,
}

#[derive(Serialize, Deserialize)]
struct StoredTask {
    id: Uuid,
    instance: Key,
    command: Box<RawValue>,
    attempts: u32,
    max_attempts: Option<NonZeroU32>,
    /// When it may be claimed, in milliseconds since 1970: after its delay, or once
    /// the current lease ends.
    due_at: u64,
    /// Whether `due_at` is the end of a lease. Older files do not say.
    #[serde(default)]
    leased: bool,
    /// Whether its instance is stopped, so that no one can claim it. Older files do not
    /// say.
    #[serde(default)]
    is_held: bool,
}

impl Tables {
    pub fn load(&self, program: &ProgramId, instance: &Instance) -> Option<Snapshot> {
        let key = Key::new(program, instance);
        let stored = self.instances.iter().find(|stored| stored.key == key)?;
        Some(Snapshot {
            version: stored.version,
            state: stored.state.get().to_owned(),
            is_stopped: stored.is_stopped,
        })
    }

    /// Checks everything before it changes anything.
    pub fn commit(&mut self, program: &ProgramId, commit: Commit) -> Result<Outcome, Error> {
        let key = Key::new(program, &commit.instance);
        let index = self.instances.iter().position(|stored| stored.key == key);
        let stored = index.map(|index| &self.instances[index]);
        match commit.cause {
            Cause::Named(id) if stored.is_some_and(|s| s.event_ids.contains(&id)) => {
                return Ok(Outcome::Ignored);
            }
            Cause::Task(lease) | Cause::Running(lease) if self.leased(lease).is_none() => {
                return Ok(Outcome::Ignored);
            }
            _ => {}
        }
        if stored.map(|stored| stored.version) != commit.base {
            return Ok(Outcome::Conflict);
        }
        let state = raw(commit.state)?;
        let tasks = commit
            .tasks
            .into_iter()
            .map(|task| {
                Ok(StoredTask {
                    id: task.id,
                    instance: key.clone(),
                    command: raw(task.command)?,
                    attempts: 0,
                    max_attempts: task.max_attempts,
                    due_at: from_now(task.delay),
                    leased: false,
                    is_held: false,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;

        let event_id = match commit.cause {
            Cause::Named(id) => Some(id),
            Cause::Unnamed | Cause::Task(_) | Cause::Running(_) | Cause::Resume => None,
        };
        if let Cause::Task(lease) = commit.cause {
            self.finish(lease);
        }
        if commit.cause == Cause::Resume {
            for task in self.tasks.iter_mut().filter(|task| task.instance == key) {
                task.is_held = false;
            }
        }
        match index {
            Some(index) => {
                let stored = &mut self.instances[index];
                stored.version += 1;
                stored.state = state;
                stored.is_stopped = false;
                stored.event_ids.extend(event_id);
            }
            None => self.instances.push(StoredInstance {
                key,
                version: 1,
                state,
                is_stopped: false,
                event_ids: event_id.into_iter().collect(),
            }),
        }
        self.tasks.extend(tasks);
        Ok(Outcome::Applied)
    }

    pub fn stop(&mut self, program: &ProgramId, instance: &Instance) -> bool {
        let key = Key::new(program, instance);
        let mut instances = self.instances.iter_mut();
        let Some(stored) = instances.find(|stored| stored.key == key) else {
            return false;
        };
        stored.version += 1;
        if mem::replace(&mut stored.is_stopped, true) {
            return false;
        }
        for task in self.tasks.iter_mut().filter(|task| task.instance == key) {
            task.is_held = true;
            if mem::take(&mut task.leased) {
                task.due_at = from_now(Duration::ZERO);
            }
        }
        true
    }

    pub fn claim(
        &mut self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Error> {
        let now = from_now(Duration::ZERO);
        let mut due: Vec<_> = self
            .tasks
            .iter_mut()
            .filter(|task| task.instance.program == program.as_str())
            .filter(|task| !task.is_held && task.due_at <= now)
            .collect();
        due.sort_by_key(|task| (task.due_at, task.id));
        let (leftovers, others): (Vec<_>, Vec<_>) = due.into_iter().partition(|task| task.leased);
        let due = leftovers.into_iter().take(max_leftovers).chain(others);
        due.take(limit)
            .map(|task| {
                let leftover = mem::replace(&mut task.leased, true);
                task.attempts += 1;
                task.due_at = from_now(lease);
                Ok(ClaimedTask {
                    id: task.id,
                    instance: task
                        .instance
                        .instance()
                        .ok_or(Error::InvalidStoredTask(task.id))?,
                    command: task.command.get().to_owned(),
                    attempt: task.attempts,
                    max_attempts: task.max_attempts,
                    leftover,
                })
            })
            .collect()
    }

    pub fn reschedule(&mut self, lease: Lease, delay: Duration, attempt: AttemptUse) -> bool {
        let Some(index) = self.leased(lease) else {
            return false;
        };
        let task = &mut self.tasks[index];
        let due_at = from_now(delay);
        task.leased = attempt == AttemptUse::Continues;
        task.due_at = if task.leased {
            task.due_at.max(due_at)
        } else {
            due_at
        };
        if attempt == AttemptUse::Unused {
            task.attempts -= 1;
        }
        true
    }

    pub fn finish(&mut self, lease: Lease) -> bool {
        let index = self.leased(lease);
        index.map(|index| self.tasks.remove(index)).is_some()
    }

    /// The index of the task, if the lease is still held.
    fn leased(&self, lease: Lease) -> Option<usize> {
        self.tasks.iter().position(|task| {
            task.id == lease.task_id && task.leased && task.attempts == lease.attempt
        })
    }
}

impl Key {
    fn new(program: &ProgramId, instance: &Instance) -> Self {
        Self {
            program: program.as_str().into(),
            org_id: instance.owner.org_id.as_str().into(),
            user_id: instance.owner.user_id.as_str().into(),
            id: instance.id.as_str().into(),
        }
    }

    fn instance(&self) -> Option<Instance> {
        let owner = Owner {
            org_id: OrgId::new(self.org_id.clone())?,
            user_id: UserId::new(self.user_id.clone())?,
        };
        let id = InstanceId::new(self.id.clone())?;
        Some(Instance { owner, id })
    }
}

fn raw(json: String) -> Result<Box<RawValue>, Error> {
    RawValue::from_string(json).map_err(Error::NotJson)
}

/// By the clock of the system, which goes on while no process runs.
fn from_now(delay: Duration) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(now.saturating_add(delay).as_millis()).unwrap_or(u64::MAX)
}
