use axum::Json;
use axum::extract::State;
use axum::routing::post;
use axum::{Router, http::StatusCode};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::mpsc::Sender;
use serde_json::Value;

pub async fn router(address: &str, broker_request: Sender<TaskRequest>) -> anyhow::Result<()> {
    let router = Router::new()
        .route("/task", post(task_dispatch))
        .with_state(broker_request);

    let listener = TcpListener::bind(address).await?;
    // println!("Server available at: {address}");

    axum::serve(listener, router).await?;

    Ok(())
}

async fn task_dispatch(
    State(broker_request): State<Sender<TaskRequest>>,
    Json(task_request): Json<TaskRequest>
) -> Result<(), StatusCode> {

    broker_request.send(task_request).await.map_err(|_| { StatusCode::INTERNAL_SERVER_ERROR })?;

    Ok(())
}


// How to convert a request into a valid task.... you need to know the skill book.
// Which is owned by the broker.
//
// If the request comes from outside (api or tui) :
// - api should have an http error back from router.
// We would need a shared state of the skills via Arc so that we can pass it
// - 
#[derive(Serialize, Deserialize, Debug)]
pub struct TaskRequest {
    pub skill: String,
    pub params: Value,
}

impl TaskRequest {
    pub fn new_empty_params(name: String) -> Self {
        TaskRequest { skill: name, params: serde_json::Value::Null }
    }
}
