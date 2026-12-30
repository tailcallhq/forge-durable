use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use durable::{Engine, Storage};
use serde_json::value::RawValue;

use crate::service::protect;
use crate::wire::{SendRequest, StateAnswer, StateRequest};
use crate::{Access, Remote};

/// Where services send events for this program and read its states, with a
/// [`crate::WorkerClient`]. Serve it in the process of the worker, nested at
/// [`crate::events_path`].
pub fn events<S: Storage>(engine: Engine<Remote, S>, access: Access) -> Router {
    let routes = Router::new()
        .route("/send", post(send::<S>))
        .route("/state", post(state::<S>))
        .with_state(engine);
    protect(routes, access)
}

async fn send<S: Storage>(
    State(engine): State<Engine<Remote, S>>,
    Json(request): Json<SendRequest<Box<RawValue>>>,
) -> Result<StatusCode, StatusCode> {
    let instance = request.instance.read().ok_or(StatusCode::BAD_REQUEST)?;
    let sent = match request.event_id {
        Some(id) => engine.send_once(&instance, id, request.event).await,
        None => engine.send(&instance, request.event).await,
    };
    sent.map_err(|error| unavailable(&error))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn state<S: Storage>(
    State(engine): State<Engine<Remote, S>>,
    Json(request): Json<StateRequest>,
) -> Result<Json<StateAnswer<Box<RawValue>>>, StatusCode> {
    let instance = request.instance.read().ok_or(StatusCode::BAD_REQUEST)?;
    let state = engine.state(&instance).await;
    let state = state.map_err(|error| unavailable(&error))?;
    Ok(Json(StateAnswer { state }))
}

fn unavailable(error: &impl std::error::Error) -> StatusCode {
    tracing::error!(?error, "could not answer a service");
    StatusCode::SERVICE_UNAVAILABLE
}
