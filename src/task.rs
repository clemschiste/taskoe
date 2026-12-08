use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use crate::worker::Skill;

#[derive(Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub expected_skill: Skill,
    pub params: Value,
}

impl Task {
    pub fn new(expected_skill: Skill, json: Value) -> Task {
        Task {
            id: Uuid::new_v4(),
            expected_skill,
            params: json,
        }
    }

    pub fn new_empty_params(expected_skill: Skill) -> Task {
        Task {
            id: Uuid::new_v4(),
            expected_skill,
            params: Value::Null,
        }
    }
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

    pub fn insert(&mut self, task_id: Uuid, task_state: TaskState) {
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
    Processing { worker_id: Uuid },
    Completed,
    RetryPending { error: String },
    Failed { error: String },
}
