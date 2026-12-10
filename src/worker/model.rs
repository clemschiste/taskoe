use std::path::PathBuf;

use crate::task::Task;
use tokio::sync::mpsc::Sender;
use uuid::Uuid;

use crate::worker::skills::Skill;
use crate::worker::thread::WorkState;

#[derive(Debug, Clone)]
pub struct Worker {
    /// Id of the worker
    pub id: Uuid,
    /// Task channel of the worker (used by the broker)
    pub task_tx: Sender<Task>,
    pub status: WorkState,
    pub executable: PathBuf,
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
