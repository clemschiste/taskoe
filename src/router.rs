use axum::Json;
use axum::extract::State;
use axum::routing::post;
use axum::{Router, http::StatusCode};
use tokio::net::TcpListener;
use tokio::sync::mpsc::Sender;
// use crate::state::AppState;
use crate::task::Task;

pub async fn router(address: &str, broker_request: Sender<Task>) -> anyhow::Result<()> {
    let router = Router::new()
        .route("/task", post(task_dispatch))
        .with_state(broker_request);

    let listener = TcpListener::bind(address).await?;
    // println!("Server available at: {address}");

    axum::serve(listener, router).await?;

    Ok(())
}

async fn task_dispatch(
    State(broker_request): State<Sender<Task>>,
    Json(payload): Json<Task>
) -> Result<(), StatusCode> {
    broker_request.send(payload).await.map_err(|_| { StatusCode::INTERNAL_SERVER_ERROR })?;

    Ok(())
}
