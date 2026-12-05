use serde::{Deserialize, Serialize};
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
