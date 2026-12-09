use crate::worker::skills::Skill;
use serde::Deserialize;
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Deserialize, Debug)]
pub struct SkillBook {
    pub table: HashMap<Skill, Vec<Uuid>>,
}

impl SkillBook {
    pub fn new() -> Self {
        SkillBook {
            table: HashMap::new(),
        }
    }
}

impl Default for SkillBook {
    fn default() -> Self {
        Self::new()
    }
}
