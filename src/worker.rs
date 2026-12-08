use super::Task;
use crate::{registry::HandlerRegistry};
use tokio::sync::mpsc::{self, Sender};
use uuid::Uuid;
use std::time::Duration;
use serde::{Serialize, Deserialize};
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct Worker {
    pub id: Uuid,
    /// To send task to this specific worker
    pub task_tx: Sender<Task>,
    pub status: WorkState,
    pub skills: Vec<Skill>,
    pub current_task: Option<Uuid>,
    pub completed_task: usize,
}

impl Worker {
    pub fn list_skills(&self) -> Vec<Skill> {
        self.skills.clone()
    }

    pub fn has_skill(&self, skill: Skill) -> bool {
        self.list_skills().iter().find(|s| **s == skill).is_some()
    }

    /// Compute the % usage of the receiving task channel
    pub fn capacity_rate(&self) -> f32 {
        let result = self.task_tx.capacity() * 100 / self.task_tx.max_capacity();
        result as f32
    }
}


/// Boucle de traitement d'un worker : attend des tâches sur son receiver,
/// signale le début/la fin via le channel d'événements du broker.
pub async fn worker_loop(
    id: Uuid,
    mut rx: mpsc::Receiver<Task>,
    worker_tx: mpsc::Sender<WorkerEvent>,
    registry: HandlerRegistry,
) {
   
    while let Some(task) = rx.recv().await {

        if worker_tx
            .send(WorkerEvent::TaskStarted {
                task_id: task.id,
                worker_id: id,
            })
            .await
            .is_err()
        {
            break;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;

        if let Err(e) = registry.execute(task.expected_skill.name.as_str(), task.params).await &&
            worker_tx.send(WorkerEvent::TaskFailed { task_id: task.id, worker_id: id, error: e.to_string() }).await.is_err() {

            break;
        }
        

        if worker_tx
            .send(WorkerEvent::TaskCompleted {
                task_id: task.id,
                worker_id: id,
            })
            .await
            .is_err()
        {
            break;
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum WorkState {
    Idle,
    Processing,
    Offline,
}

#[derive(Clone, Debug)]
pub enum WorkerEvent {
    TaskStarted { task_id: Uuid, worker_id: Uuid },
    TaskCompleted { task_id: Uuid, worker_id: Uuid },
    TaskFailed { task_id: Uuid, worker_id: Uuid, error: String },
}

/// Skills are the capabilities of the worker.
/// They must registered in the worker's HandlerRegistry.
/// Every task has a method parameter wich must be a value from the skills
/// registered to the broker. Else it is rejected.
// Expecting user input here -> Handling it with a RawSkill

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct Skill {
    pub name: String,
}

impl Skill {
    pub fn register_new(name: String, skill_book: &SkillBook) -> Result<Self, SkillError> {
        let name = name.trim();

        if name.is_empty() {
            return Err(SkillError::InvalidName("missing or empty name are not accepted".to_string()));
        }

        if name.contains(' ') {
            return Err(SkillError::InvalidName("empty_space are not accepted. please use underscores instead".to_string()))
        }

        let name_len = name.len();
        if name_len > 32 {
            return Err(SkillError::InvalidName(format!("name is too long ({}/32 char)", name_len)));
        }

        let name = name.to_lowercase().replace("-", "_");

        if skill_book.table.keys().find(|skill| skill.name == name).is_some() {
            return Err(SkillError::ExistingName);
        }

        Ok(
            Skill { name }
        )
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
pub enum SkillError {
    InvalidName(String),
    ExistingName,
}

impl std::fmt::Display for SkillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SkillError::InvalidName(e) => write!(f, "skill input : {e}"),
            SkillError::ExistingName => write!(f, "skill input : this skill name already exists"),
        }
    }
}

/// Owned by the broker
#[derive(Deserialize, Debug)]
pub struct SkillBook {
    pub table: HashMap<Skill, Vec<Uuid>>
}

impl SkillBook {
    pub fn new() -> Self {
        SkillBook { table: HashMap::new() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_skill_name_parse() {
        let sb = SkillBook::new();
        let s = Skill::register_new("good_skill".to_string(), &sb).unwrap();

        assert_eq!(s.name, "good_skill".to_string());
    }

    #[test]
    fn invalid_long_skill_name_parse() {
        let sb = SkillBook::new();
        let s = Skill::register_new("good_skill_but_a_bit_too_long_i_think".to_string(), &sb);

        assert_eq!(s.unwrap_err(), SkillError::InvalidName("too long".to_string()));
    }

    #[test]
    fn invalid_spaced_skill_name_parse() {
        let sb = SkillBook::new();
        let s = Skill::register_new("good_skill but".to_string(), &sb);

        assert_eq!(s.unwrap_err(), SkillError::InvalidName("too spaced, toothpathed".to_string()));
    }

    #[test]
    fn invalid_empty_skill_name_parse() {
        let sb = SkillBook::new();
        let s = Skill::register_new("".to_string(), &sb);

        assert_eq!(s.unwrap_err(), SkillError::InvalidName("too empty".to_string()));
    }

    #[test]
    fn invalid_duplicate_name_parse() {
        let mut sb = SkillBook::new();
        // Valid as skill book is empty
        let s = Skill::register_new("good_skill".to_string(), &sb).unwrap();
        let random_worker = Uuid::new_v4();
        sb.table.insert(s, vec![random_worker]);

        let s = Skill::register_new("good_skill".to_string(), &sb);

        assert_eq!(s.unwrap_err(), SkillError::ExistingName);
    }
}
