use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::worker::skills::Skill;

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
