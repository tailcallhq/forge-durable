use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::StatusCode;
use axum::middleware::{Next, from_fn_with_state};
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router};
use durable::{Delivery, Destination, Handler, Program, Runner, Storage};

use crate::Access;
use crate::wire::Task;

/// Takes tasks from the workers and runs them. Nest it at a path of its own, and
/// [register](durable::Engine::register) the URL of that path.
pub fn service<P: Program, S: Storage, H: Handler<P>>(
    runner: Runner<P, S, H>,
    access: Access,
) -> Router {
    Router::new()
        .route("/", post(run))
        .with_state(runner)
        // A command can have any size, as the worker is trusted.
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

/// Answers 4xx only if it did not start the task: the worker relies on that.
async fn run<P: Program, S: Storage, H: Handler<P>>(
    State(runner): State<Runner<P, S, H>>,
    Json(task): Json<Task>,
) -> StatusCode {
    let Some(task) = task.claimed() else {
        return StatusCode::BAD_REQUEST;
    };
    if runner.program().as_ref() != Some(&task.program) {
        return StatusCode::NOT_FOUND;
    }
    let id = task.id;
    // A task of its own goes on if the worker goes away. The runner holds the lease.
    let delivery = tokio::spawn(async move { runner.deliver(task).await }).await;
    match delivery {
        Ok(Delivery::Handled) => StatusCode::NO_CONTENT,
        Ok(Delivery::Refused(error) | Delivery::Unknown(error)) => {
            tracing::error!(task = %id, ?error, "could not store the result of a task");
            StatusCode::INTERNAL_SERVER_ERROR
        }
        Err(error) => {
            tracing::error!(task = %id, %error, "a task panicked");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}
