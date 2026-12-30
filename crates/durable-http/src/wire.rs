use std::num::NonZeroU32;

use durable::{ClaimedTask, Instance, InstanceId, OrgId, Owner, ProgramId, UserId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The body of a delivery. Services and workers are deployed at different times, so a
/// new field needs a default.
#[derive(Serialize, Deserialize)]
pub struct Task {
    id: Uuid,
    program: String,
    org_id: String,
    user_id: String,
    instance_id: String,
    /// JSON text, which arrives as it was stored.
    command: String,
    attempt: u32,
    max_attempts: Option<NonZeroU32>,
}

impl From<ClaimedTask> for Task {
    fn from(task: ClaimedTask) -> Self {
        let Instance { owner, id } = task.instance;
        Self {
            id: task.id,
            program: task.program.as_str().into(),
            org_id: owner.org_id.as_str().into(),
            user_id: owner.user_id.as_str().into(),
            instance_id: id.as_str().into(),
            command: task.command,
            attempt: task.attempt,
            max_attempts: task.max_attempts,
        }
    }
}

impl Task {
    /// Returns `None` if one of the ids is invalid.
    pub fn claimed(self) -> Option<ClaimedTask> {
        let owner = Owner {
            org_id: OrgId::new(self.org_id)?,
            user_id: UserId::new(self.user_id)?,
        };
        let id = InstanceId::new(self.instance_id)?;
        Some(ClaimedTask {
            id: self.id,
            program: ProgramId::new(self.program)?,
            // Only the worker needs these two.
            address: None,
            leftover: false,
            instance: Instance { owner, id },
            command: self.command,
            attempt: self.attempt,
            max_attempts: self.max_attempts,
        })
    }
}
