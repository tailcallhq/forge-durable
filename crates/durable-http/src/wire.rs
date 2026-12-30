//! The JSON of every request and answer. Services and workers are deployed at different
//! times, so a new field needs a default.

use std::num::NonZeroU32;
use std::time::Duration;

use durable::{Attempt, Call, InstanceId, OrgId, Owner, UserId};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
pub struct Instance {
    org_id: String,
    user_id: String,
    id: String,
}

impl From<&durable::Instance> for Instance {
    fn from(instance: &durable::Instance) -> Self {
        Self {
            org_id: instance.owner.org_id.as_str().into(),
            user_id: instance.owner.user_id.as_str().into(),
            id: instance.id.as_str().into(),
        }
    }
}

impl Instance {
    /// `None` if an id is invalid.
    pub fn read(self) -> Option<durable::Instance> {
        let owner = Owner {
            org_id: OrgId::new(self.org_id)?,
            user_id: UserId::new(self.user_id)?,
        };
        let id = InstanceId::new(self.id)?;
        Some(durable::Instance { owner, id })
    }
}

/// From the worker to `/update` of a service.
#[derive(Serialize, Deserialize)]
pub struct UpdateRequest<E> {
    /// So that a wrong URL in the config of the worker cannot mix up two programs.
    pub program: String,
    /// Missing before the first event.
    pub state: Option<Box<RawValue>>,
    pub events: Vec<E>,
}

#[derive(Serialize, Deserialize)]
pub struct UpdateAnswer {
    pub state: Box<RawValue>,
    pub commands: Vec<Command>,
}

#[derive(Serialize, Deserialize)]
pub struct Command {
    command: Box<RawValue>,
    #[serde(default)]
    after_ms: u64,
    #[serde(default)]
    max_attempts: Option<NonZeroU32>,
}

impl TryFrom<Call<String>> for Command {
    type Error = serde_json::Error;

    fn try_from(call: Call<String>) -> Result<Self, serde_json::Error> {
        Ok(Self {
            command: RawValue::from_string(call.command)?,
            after_ms: call.after.as_millis().try_into().unwrap_or(u64::MAX),
            max_attempts: call.max_attempts,
        })
    }
}

impl From<Command> for Call<String> {
    fn from(command: Command) -> Self {
        Self {
            command: command.command.get().into(),
            after: Duration::from_millis(command.after_ms),
            max_attempts: command.max_attempts,
        }
    }
}

/// From the worker to `/run` of a service. The answer is a [`RunLine`] in each line.
#[derive(Serialize, Deserialize)]
pub struct RunRequest {
    pub program: String,
    pub task_id: Uuid,
    pub instance: Instance,
    pub attempt: u32,
    pub command: Box<RawValue>,
}

/// Any number of events, and then one of the others.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunLine<E> {
    Event(E),
    Done {},
    Failed(String),
    Refused(String),
}

impl<E> RunLine<E> {
    /// The last line. A lost attempt has none.
    pub fn end(attempt: Attempt) -> Option<Self> {
        match attempt {
            Attempt::Done => Some(Self::Done {}),
            Attempt::Failed(error) => Some(Self::Failed(error)),
            Attempt::Refused(reason) => Some(Self::Refused(reason)),
            Attempt::Lost(_) => None,
        }
    }
}

/// From the worker to `/failed` of a service, which answers with an event.
#[derive(Serialize, Deserialize)]
pub struct FailedRequest {
    pub program: String,
    pub command: Box<RawValue>,
    pub failure: Failure,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure {
    Failed(String),
    Interrupted {},
}

impl From<durable::Failure> for Failure {
    fn from(failure: durable::Failure) -> Self {
        match failure {
            durable::Failure::Failed(error) => Self::Failed(error),
            durable::Failure::Interrupted => Self::Interrupted {},
        }
    }
}

impl From<Failure> for durable::Failure {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Failed(error) => Self::Failed(error),
            Failure::Interrupted {} => Self::Interrupted,
        }
    }
}

/// From a service to `/send` of the worker.
#[derive(Serialize, Deserialize)]
pub struct SendRequest<E> {
    pub instance: Instance,
    /// Makes a repeat do nothing.
    #[serde(default)]
    pub event_id: Option<Uuid>,
    pub event: E,
}

/// From a service to `/state` of the worker.
#[derive(Serialize, Deserialize)]
pub struct StateRequest {
    pub instance: Instance,
}

#[derive(Serialize, Deserialize)]
pub struct StateAnswer<S> {
    /// Missing for an instance that has had no event yet.
    pub state: Option<S>,
}
