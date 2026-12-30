use std::io;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::StatusCode;
use axum::middleware::{Next, from_fn_with_state};
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router};
use durable::{Context, Handler, Program, Rules, Runner, Task};
use futures_util::stream;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use tokio::task::JoinSet;

use crate::Access;
use crate::wire::{FailedRequest, RunLine, RunRequest, UpdateAnswer, UpdateRequest};

struct Service<P, H> {
    program: P,
    handler: H,
}

/// The callbacks of a program, for a worker in another process. Nest them at a path of
/// their own, and put the URL of that path in the config of the worker.
pub fn service<P, H>(program: P, handler: H, access: Access) -> Router
where
    P: Program<Event: Serialize + DeserializeOwned>,
    H: Handler<P>,
{
    let service = Arc::new(Service { program, handler });
    let routes = Router::new()
        .route("/update", post(update::<P, H>))
        .route("/run", post(run::<P, H>))
        .route("/failed", post(failed::<P, H>))
        .with_state(service);
    protect(routes, access)
}

/// Lets only this caller in, who may then send a body of any size.
pub fn protect(routes: Router, access: Access) -> Router {
    routes
        .layer(DefaultBodyLimit::disable())
        .layer(from_fn_with_state(access, authorize))
}

async fn authorize(
    State(access): State<Access>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    if !access.allows(request.headers()).await {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

impl<P: Program, H> Service<P, H> {
    fn check(&self, program: &str) -> Result<(), StatusCode> {
        if self.program.id().as_str() == program {
            Ok(())
        } else {
            Err(StatusCode::NOT_FOUND)
        }
    }
}

async fn update<P, H>(
    State(service): State<Arc<Service<P, H>>>,
    Json(request): Json<UpdateRequest<P::Event>>,
) -> Result<Json<UpdateAnswer>, StatusCode>
where
    P: Program<Event: DeserializeOwned>,
    H: Handler<P>,
{
    service.check(&request.program)?;
    let state = request.state.as_ref().map(|state| state.get());
    let next = service.program.next(state, &request.events).await;
    let next = next.map_err(|error| unprocessable(&error))?;
    let commands: Result<_, serde_json::Error> =
        next.calls.into_iter().map(TryInto::try_into).collect();
    Ok(Json(UpdateAnswer {
        state: RawValue::from_string(next.state).map_err(|e| unprocessable(&e))?,
        commands: commands.map_err(|error| unprocessable(&error))?,
    }))
}

async fn failed<P, H>(
    State(service): State<Arc<Service<P, H>>>,
    Json(request): Json<FailedRequest>,
) -> Result<Json<P::Event>, StatusCode>
where
    P: Program<Event: Serialize>,
    H: Handler<P>,
{
    service.check(&request.program)?;
    let failure = request.failure.into();
    let event = service
        .program
        .failure(request.command.get(), failure)
        .await;
    event.map(Json).map_err(|error| unprocessable(&error))
}

fn unprocessable(error: &impl std::error::Error) -> StatusCode {
    tracing::error!(?error, "could not answer the worker");
    StatusCode::UNPROCESSABLE_ENTITY
}

/// Streams the events while the handler runs. If the worker goes away, the stream is
/// dropped, which stops the handler.
async fn run<P, H>(
    State(service): State<Arc<Service<P, H>>>,
    Json(request): Json<RunRequest>,
) -> Result<Body, StatusCode>
where
    P: Program<Event: Serialize>,
    H: Handler<P>,
{
    service.check(&request.program)?;
    let task = Task {
        id: request.task_id,
        instance: request.instance.read().ok_or(StatusCode::BAD_REQUEST)?,
        attempt: request.attempt,
        command: request.command.get().to_owned(),
    };
    let (ctx, events) = Context::channel();
    // A task of its own, so that a panic does not break the other requests of the
    // connection. The set stops it when it is dropped.
    let mut handler = JoinSet::new();
    handler.spawn(async move { service.handler.run(&ctx, task).await });

    let lines = stream::unfold((events, handler), async |(mut events, mut handler)| {
        // Ends once the handler has returned, as that drops the context.
        let line = match events.recv().await {
            Some(event) => RunLine::Event(event),
            None => match handler.join_next().await? {
                Ok(attempt) => RunLine::end(attempt)?,
                Err(error) => {
                    tracing::error!(%error, "a task panicked");
                    return None;
                }
            },
        };
        let line = serde_json::to_string(&line).map(|line| line + "\n");
        Some((line.map_err(io::Error::from), (events, handler)))
    });
    Ok(Body::from_stream(lines))
}
