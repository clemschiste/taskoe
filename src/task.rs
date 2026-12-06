use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

use crate::registry::HandlerError;

#[derive(Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub method: String,
    pub params: serde_json::Value,
}

impl Task {
    pub fn new(method: String, json: serde_json::Value) -> Task {
        Task {
            id: Uuid::new_v4(),
            method,
            params: json,
        }
    }

    pub fn new_empty_params(method: String) -> Task {
        Task {
            id: Uuid::new_v4(),
            method,
            params: serde_json::Value::Null,
        }
    }
}

pub fn analyze_text(_params: serde_json::Value) -> Result<serde_json::Value, HandlerError> {
    Ok(serde_json::Value::Null)
}
pub fn process_image(_params: serde_json::Value) -> Result<serde_json::Value, HandlerError> {
    Ok(serde_json::Value::Null)
}
pub fn generate_report(_params: serde_json::Value) -> Result<serde_json::Value, HandlerError> {
    Ok(serde_json::Value::Null)
}

#[derive(Debug)]
pub struct TaskBook {
    pub table: HashMap<Uuid, TaskState>,
}

impl TaskBook {
    pub fn new() -> TaskBook {
        let table: HashMap<Uuid, TaskState> = HashMap::new();
        TaskBook { table }
    }

    pub fn add(&mut self, task_id: Uuid, task_state: TaskState) {
        self.table.insert(task_id, task_state);
    }

    pub fn get(&self, task_id: &Uuid) -> Option<&TaskState> {
        self.table.get(task_id)
    }
}

impl Default for TaskBook {
    fn default() -> Self {
        TaskBook::new()
    }
}

#[derive(Debug)]
pub enum TaskState {
    Queued,
    Processing { worker_id: usize },
    Completed,
    RetryPending { error: String },
    Failed { error: String },
}
