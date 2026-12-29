use std::num::NonZeroU32;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, InstanceId, Json, Lease, OrgId, Outcome,
    Owner, Snapshot, UserId,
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
}

impl Tables {
    pub fn load<S>(&self, program: &str, instance: &Instance) -> Option<Snapshot<S>> {
        let key = Key::new(program, instance);
        let stored = self.instances.iter().find(|stored| stored.key == key)?;
        Some(Snapshot {
            version: stored.version,
            state: Json::from_stored(stored.state.get().to_owned()),
        })
    }

    /// Checks everything before it changes anything.
    pub fn commit<S, C>(&mut self, program: &str, commit: Commit<S, C>) -> Result<Outcome, Error> {
        let key = Key::new(program, &commit.instance);
        let index = self.instances.iter().position(|stored| stored.key == key);
        let stored = index.map(|index| &self.instances[index]);
        match commit.cause {
            Cause::Named(id) if stored.is_some_and(|s| s.event_ids.contains(&id)) => {
                return Ok(Outcome::Duplicate);
            }
            Cause::Task(lease) if self.leased(lease).is_none() => return Ok(Outcome::LeaseLost),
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
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;

        let event_id = match commit.cause {
            Cause::Named(id) => Some(id),
            Cause::Unnamed | Cause::Task(_) => None,
        };
        if let Cause::Task(lease) = commit.cause {
            self.finish(lease);
        }
        match index {
            Some(index) => {
                let stored = &mut self.instances[index];
                stored.version += 1;
                stored.state = state;
                stored.event_ids.extend(event_id);
            }
            None => self.instances.push(StoredInstance {
                key,
                version: 1,
                state,
                event_ids: event_id.into_iter().collect(),
            }),
        }
        self.tasks.extend(tasks);
        Ok(Outcome::Applied)
    }

    pub fn claim<C>(
        &mut self,
        program: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask<C>>, Error> {
        let now = from_now(Duration::ZERO);
        let mut due: Vec<_> = self
            .tasks
            .iter_mut()
            .filter(|task| task.instance.program == program && task.due_at <= now)
            .collect();
        due.sort_by_key(|task| (task.due_at, task.id));
        due.into_iter()
            .take(limit)
            .map(|task| {
                task.attempts += 1;
                task.due_at = from_now(lease);
                Ok(ClaimedTask {
                    id: task.id,
                    instance: task
                        .instance
                        .instance()
                        .ok_or(Error::InvalidStoredTask(task.id))?,
                    command: Json::from_stored(task.command.get().to_owned()),
                    attempt: task.attempts,
                    max_attempts: task.max_attempts,
                })
            })
            .collect()
    }

    pub fn has_tasks(&self, program: &str, instance: Option<&Instance>) -> bool {
        match instance.map(|instance| Key::new(program, instance)) {
            Some(key) => self.tasks.iter().any(|task| task.instance == key),
            None => self.tasks.iter().any(|t| t.instance.program == program),
        }
    }

    pub fn put_back(&mut self, lease: Lease, delay: Duration, attempt: AttemptUse) -> bool {
        let Some(index) = self.leased(lease) else {
            return false;
        };
        let task = &mut self.tasks[index];
        task.due_at = from_now(delay);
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
        self.tasks
            .iter()
            .position(|task| task.id == lease.task_id && task.attempts == lease.attempt)
    }
}

impl Key {
    fn new(program: &str, instance: &Instance) -> Self {
        Self {
            program: program.into(),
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

fn raw<T>(json: Json<T>) -> Result<Box<RawValue>, Error> {
    RawValue::from_string(json.into_string()).map_err(Error::NotJson)
}

/// By the clock of the system, which goes on while no process runs.
fn from_now(delay: Duration) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(now.saturating_add(delay).as_millis()).unwrap_or(u64::MAX)
}
