use std::marker::PhantomData;
use std::time::Duration;

use durable::{Instance, Program, ProgramId};
use reqwest::Url;
use serde::Serialize;
use uuid::Uuid;

use crate::caller::{Caller, join};
use crate::wire::{SendRequest, StateAnswer, StateRequest};
use crate::{Error, Identity};

/// Sends events to a program, and reads its states, through the worker that runs it. So
/// the sender needs neither the storage nor the code of the program, only its types.
pub struct WorkerClient<P> {
    url: Url,
    caller: Caller,
    timeout: Duration,
    program: PhantomData<fn() -> P>,
}

impl<P> Clone for WorkerClient<P> {
    fn clone(&self) -> Self {
        Self {
            url: self.url.clone(),
            caller: self.caller.clone(),
            timeout: self.timeout,
            program: PhantomData,
        }
    }
}

/// Every setting of a [`WorkerClient`], without defaults.
#[derive(Debug, Clone, Copy)]
pub struct WorkerClientOptions {
    pub connect_timeout: Duration,
    /// How long the worker has to answer, which includes a call to the service of the
    /// program.
    pub timeout: Duration,
}

/// The path of a program at the worker.
pub fn events_path(program: &ProgramId) -> String {
    format!("/programs/{}", program.as_str())
}

impl<P: Program> WorkerClient<P> {
    /// `worker` is the URL of the worker, without the path of the program.
    pub fn new(
        program: &ProgramId,
        worker: &Url,
        identity: Identity,
        options: WorkerClientOptions,
    ) -> Result<Self, Error> {
        Ok(Self {
            url: join(worker, events_path(program).trim_start_matches('/')),
            caller: Caller::new(identity, options.connect_timeout)?,
            timeout: options.timeout,
            program: PhantomData,
        })
    }

    /// Returns once the outcome is stored, as [`durable::Engine::send`] does.
    pub async fn send(&self, instance: &Instance, event: &P::Event) -> Result<(), Error>
    where
        P::Event: Serialize,
    {
        self.post(instance, None, event).await
    }

    /// Does nothing if the instance already had an event with this id, so it is safe to
    /// try again.
    pub async fn send_once(
        &self,
        instance: &Instance,
        event_id: Uuid,
        event: &P::Event,
    ) -> Result<(), Error>
    where
        P::Event: Serialize,
    {
        self.post(instance, Some(event_id), event).await
    }

    /// Returns `None` for an instance that has had no event yet.
    pub async fn state(&self, instance: &Instance) -> Result<Option<P::State>, Error> {
        let instance = instance.into();
        let url = join(&self.url, "state");
        let request = StateRequest { instance };
        let answer = self.caller.ask(url, &request, self.timeout);
        let StateAnswer { state } = answer.await?;
        Ok(state)
    }

    async fn post(
        &self,
        instance: &Instance,
        event_id: Option<Uuid>,
        event: &P::Event,
    ) -> Result<(), Error>
    where
        P::Event: Serialize,
    {
        let request = SendRequest {
            instance: instance.into(),
            event_id,
            event,
        };
        let url = join(&self.url, "send");
        self.caller.post(url, &request, self.timeout).await?;
        Ok(())
    }
}
