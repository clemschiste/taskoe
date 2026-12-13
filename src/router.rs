use std::path::PathBuf;

use axum::Json;
use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Router, http::StatusCode};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::mpsc::Sender;
use serde_json::Value;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::broker::channels::BrokerCommand;
use crate::broker::error::BrokerError;
use crate::broker::task_book::{TaskState};
use crate::worker::skills::Skill;

pub async fn router(
    address: &str,
    commands: Sender<BrokerCommand>
) -> anyhow::Result<()> {

    let broker_pipe = Pipe {
        commands
    };

    let router = Router::new()
        .route("/task", post(task_request))
        .route("/task/{task_id}", get(task_result))
        .route("/shutdown", post(shutdown_request))
        .route("/worker", post(new_worker_request))
        .with_state(broker_pipe);

    let listener = TcpListener::bind(address).await?;
    // println!("Server available at: {address}");

    axum::serve(listener, router).await?;

    Ok(())
}

/// Pipe to communicate with the Broker
#[derive(Clone)]
pub struct Pipe {
    commands: Sender<BrokerCommand>,
}

async fn task_request(
    State(pipe): State<Pipe>,
    Json(request): Json<TaskRequestRaw>
) -> Result<(), (StatusCode, String)> {

    let (response_tx, response_rx) = oneshot::channel();
    // Convert into skill (checking formating essentially)
    let skill = Skill::new(request.skill_name).map_err(|e| (StatusCode::UNPROCESSABLE_ENTITY, e.to_string()))?;

    // Building commond
    let command = BrokerCommand::TaskRequest { skill, params: request.params, response_tx };

    pipe.commands.send(command).await.map_err(|e| { (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) })?;

    if let Ok(response) = response_rx.await {
        match response {
            Ok(()) => Ok(()),
            Err(e) => Err((StatusCode::UNAUTHORIZED, format!("{:?}", e))),
        }
    } else {
        Err((StatusCode::INTERNAL_SERVER_ERROR, "could not receive response".to_string()))
    }
}

async fn shutdown_request(
    State(pipe): State<Pipe>,
) -> Result<(), (StatusCode, String)> {

    let command = BrokerCommand::Shutdown;
    pipe.commands.send(command).await.map_err(|e| { (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) })?;

    Ok(())
}

async fn new_worker_request(
    State(pipe): State<Pipe>,
    Json(worker_post): Json<WorkerPost>
) -> Result<(), (StatusCode, String)> {

    let command = BrokerCommand::RegisterWorker {
        capabilities: worker_post.capabilities,
        executable:  worker_post.executable
    };

    pipe.commands.send(command).await.map_err(|e| { (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) })?;

    Ok(())
}

async fn task_result(
    State(pipe): State<Pipe>,
    Path(task_id): Path<Uuid>
) -> Result<Json<TaskResponse>, (StatusCode, String)> {

    // reponse channel (we handle response_tx to broker)
    let (response_tx, response_rx) = oneshot::channel::<Result<TaskResponse, BrokerError>>();

    let command = BrokerCommand::TaskResult { task_id, response_tx };

    pipe.commands.send(command).await.map_err(|e| { (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) })?;

    // mapping to http à faire côté broker
    if let Ok(response) = response_rx.await {
        match response {
            Ok(result) => Ok(Json(result)),
            Err(e) => Err((StatusCode::UNAUTHORIZED, format!("{:?}", e))),
        }
    } else {
        Err((StatusCode::INTERNAL_SERVER_ERROR, "could not receive response".to_string()))
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub struct TaskResponse {
    pub status: TaskState,
    pub result: Option<Value>,
}


#[derive(Serialize, Deserialize, Debug)]
pub struct WorkerPost {
    pub capabilities: Vec<String>,
    pub executable: PathBuf,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct TaskRequestRaw {
    pub skill_name: String,
    pub params: Value,
}

impl TaskRequestRaw {
    pub fn new_empty_params(name: String) -> Self {
        TaskRequestRaw { skill_name: name, params: serde_json::Value::Null }
    }
}

#[derive(Debug)]
pub struct TaskRequest {
    pub skill: Skill,
    pub params: Value,
}

impl TaskRequest {
    pub async fn from_request(
        request: TaskRequestRaw,
    ) -> Result<Self, TaskRequestError> {

        let skill = Skill::new(request.skill_name).map_err(|e| TaskRequestError::InvalidSkill(e.to_string()))?;

        Ok(
            TaskRequest {
            skill,
            params: request.params,
            }
        )
        
    }
}

#[derive(Debug)]
pub enum TaskRequestError {
    InvalidSkill(String),
    InvalidParams(String),
}
