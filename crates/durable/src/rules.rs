use std::future::Future;

use serde::de::DeserializeOwned;

use crate::{Call, Context, Failure, Handler, Program, ProgramId, Task};

/// What an [`crate::Engine`] needs from a program. Every [`Program`] has it. Something
/// that calls a program in another process can have it too, so states and commands are
/// JSON text here.
pub trait Rules: Send + Sync + 'static {
    type State: DeserializeOwned + Send;
    type Event: Clone + Send + Sync;
    type Error: std::error::Error + Send + Sync + 'static;

    fn program_id(&self) -> ProgramId;

    /// [`Program::update`] for each of the events in order. The state is `None` before
    /// the first event.
    fn next(
        &self,
        state: Option<&str>,
        events: &[Self::Event],
    ) -> impl Future<Output = Result<Next, Self::Error>> + Send;

    /// [`Program::failed`].
    fn failure(
        &self,
        command: &str,
        failure: Failure,
    ) -> impl Future<Output = Result<Self::Event, Self::Error>> + Send;
}

/// What the events lead to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Next {
    pub state: String,
    pub calls: Vec<Call<String>>,
}

/// What a [`crate::Worker`] needs to run the commands of a program. Every [`Handler`]
/// has it.
pub trait Runner<R: Rules>: Send + Sync + 'static {
    /// Makes one attempt. Dropping the future stops it.
    fn run(
        &self,
        ctx: &Context<R::Event>,
        task: Task<String>,
    ) -> impl Future<Output = Attempt> + Send;
}

/// How an attempt at a command ended. The texts are for the log and [`Failure::Failed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attempt {
    Done,
    /// The [`Handler`] returned an error.
    Failed(String),
    /// The command did not start, so this does not count as an attempt. For example, its
    /// service is down, or the command is from a newer release.
    Refused(String),
    /// Nobody knows how far it got. It is repeated once its lease ends.
    Lost(String),
}

impl<P: Program> Rules for P {
    type State = P::State;
    type Event = P::Event;
    type Error = serde_json::Error;

    fn program_id(&self) -> ProgramId {
        self.id()
    }

    async fn next(
        &self,
        state: Option<&str>,
        events: &[P::Event],
    ) -> Result<Next, serde_json::Error> {
        let mut state = match state {
            Some(state) => serde_json::from_str(state)?,
            None => P::State::default(),
        };
        let mut calls = Vec::new();
        for event in events {
            let (cmd, next) = self.update(event.clone(), state);
            state = next;
            for call in cmd.calls() {
                calls.push(Call {
                    command: serde_json::to_string(&call.command)?,
                    after: call.after,
                    max_attempts: call.max_attempts,
                });
            }
        }
        let state = serde_json::to_string(&state)?;
        Ok(Next { state, calls })
    }

    async fn failure(
        &self,
        command: &str,
        failure: Failure,
    ) -> Result<P::Event, serde_json::Error> {
        let command = serde_json::from_str(command)?;
        Ok(self.failed(command, failure))
    }
}

impl<P: Program, H: Handler<P>> Runner<P> for H {
    async fn run(&self, ctx: &Context<P::Event>, task: Task<String>) -> Attempt {
        let command = match serde_json::from_str(&task.command) {
            Ok(command) => command,
            // Probably queued by a newer release. This one will not learn to read it, but
            // one of that release can.
            Err(error) => return Attempt::Refused(format!("cannot read the command: {error}")),
        };
        let task = Task {
            id: task.id,
            instance: task.instance,
            attempt: task.attempt,
            command,
        };
        match self.handle(ctx, task).await {
            Ok(()) => Attempt::Done,
            Err(error) => Attempt::Failed(error.to_string()),
        }
    }
}
