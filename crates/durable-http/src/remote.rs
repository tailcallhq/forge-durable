use std::time::Duration;

use durable::{Attempt, Context, Failure, Next, ProgramId, Rules, Runner, Task};
use reqwest::Url;
use serde_json::value::RawValue;

use crate::caller::{Caller, join};
use crate::wire::{FailedRequest, RunLine, RunRequest, UpdateAnswer, UpdateRequest};
use crate::{Error, Identity};

/// A program in another service, which has its [`crate::service`] at this URL. For a
/// worker, it is both the program and the handler.
#[derive(Debug, Clone)]
pub struct Remote {
    program: ProgramId,
    url: Url,
    caller: Caller,
    options: RemoteOptions,
}

/// Every setting of a [`Remote`], without defaults.
#[derive(Debug, Clone, Copy)]
pub struct RemoteOptions {
    pub connect_timeout: Duration,
    /// How long the service has to apply events.
    pub update_timeout: Duration,
    /// How long a command can take. After that it is stopped, and tried again.
    pub run_timeout: Duration,
}

impl Remote {
    pub fn new(
        program: ProgramId,
        url: Url,
        identity: Identity,
        options: RemoteOptions,
    ) -> Result<Self, Error> {
        let caller = Caller::new(identity, options.connect_timeout)?;
        Ok(Self {
            program,
            url,
            caller,
            options,
        })
    }

    async fn stream(
        &self,
        ctx: &Context<Box<RawValue>>,
        task: &Task<String>,
    ) -> Result<Attempt, Error> {
        let request = RunRequest {
            program: self.program.as_str().into(),
            task_id: task.id,
            instance: (&task.instance).into(),
            attempt: task.attempt,
            command: raw(&task.command)?,
        };
        let url = join(&self.url, "run");
        let answer = self.caller.post(url, &request, self.options.run_timeout);
        let mut answer = answer.await?;
        let mut received = Vec::new();
        while let Some(chunk) = answer.chunk().await.map_err(Error::Request)? {
            let searched = received.len();
            received.extend_from_slice(&chunk);
            let Some(last) = received[searched..].iter().rposition(|b| *b == b'\n') else {
                continue;
            };
            let rest = received.split_off(searched + last + 1);
            for line in received.split(|byte| *byte == b'\n') {
                if line.is_empty() {
                    continue;
                }
                match serde_json::from_slice(line).map_err(Error::Json)? {
                    RunLine::Event(event) => ctx.dispatch(event),
                    RunLine::Done {} => return Ok(Attempt::Done),
                    RunLine::Failed(error) => return Ok(Attempt::Failed(error)),
                    RunLine::Refused(reason) => return Ok(Attempt::Refused(reason)),
                }
            }
            received = rest;
        }
        Ok(Attempt::Lost("the service stopped in the middle".into()))
    }
}

impl Rules for Remote {
    type State = Box<RawValue>;
    type Event = Box<RawValue>;
    type Error = Error;

    fn program_id(&self) -> ProgramId {
        self.program.clone()
    }

    async fn next(&self, state: Option<&str>, events: &[Box<RawValue>]) -> Result<Next, Error> {
        let request = UpdateRequest {
            program: self.program.as_str().into(),
            state: state.map(raw).transpose()?,
            events: events.to_vec(),
        };
        let url = join(&self.url, "update");
        let timeout = self.options.update_timeout;
        let answer: UpdateAnswer = self.caller.ask(url, &request, timeout).await?;
        Ok(Next {
            state: answer.state.get().into(),
            calls: answer.commands.into_iter().map(Into::into).collect(),
        })
    }

    async fn failure(&self, command: &str, failure: Failure) -> Result<Box<RawValue>, Error> {
        let request = FailedRequest {
            program: self.program.as_str().into(),
            command: raw(command)?,
            failure: failure.into(),
        };
        let url = join(&self.url, "failed");
        let timeout = self.options.update_timeout;
        self.caller.ask(url, &request, timeout).await
    }
}

impl Runner<Self> for Remote {
    async fn run(&self, ctx: &Context<Box<RawValue>>, task: Task<String>) -> Attempt {
        match self.stream(ctx, &task).await {
            Ok(attempt) => attempt,
            Err(error) if error.is_refused() => Attempt::Refused(format!("{error:?}")),
            Err(error) => Attempt::Lost(format!("{error:?}")),
        }
    }
}

fn raw(json: &str) -> Result<Box<RawValue>, Error> {
    RawValue::from_string(json.into()).map_err(Error::Json)
}
