use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
pub enum Method {
    AnalyzeText,
    ProcessImage,
    GenerateReport,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub method: Method,
    pub params: serde_json::Value,
}

impl Task {
    pub fn new(method: Method, json: serde_json::Value) -> Task {
        Task {
            id: Uuid::new_v4(),
            method,
            params: json,
        }
    }

    pub fn new_empty_params(method: Method) -> Task {
        Task {
            id: Uuid::new_v4(),
            method,
            params: serde_json::Value::Null,
        }
    }
}

// Right now we just simulate the time it takes
// Should return a result (Json)
pub async fn handle_task(task: &Task) {
    match task.method {
        Method::AnalyzeText => tokio::time::sleep(Duration::from_millis(100)).await,
        Method::ProcessImage => tokio::time::sleep(Duration::from_millis(100)).await,
        Method::GenerateReport => tokio::time::sleep(Duration::from_millis(100)).await,
    }
}
