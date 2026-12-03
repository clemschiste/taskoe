use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub enum Method {
    AnalyzeText,
    ProcessImage,
    GenerateReport,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Task {
    pub method: Method,
    pub params: serde_json::Value,
}

impl Task {
    pub fn new(method: Method, json: serde_json::Value) -> Task {
        Task {
            method,
            params: json,
        }
    }

    pub fn new_empty_params(method: Method) -> Task {
        Task {
            method,
            params: serde_json::Value::Null,
        }
    }
}
