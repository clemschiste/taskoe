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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::Task;
    use crate::worker::skills::Skill;
    use crate::worker::thread::WorkState;
    use std::path::PathBuf;
    use tokio::sync::mpsc;

    fn create_test_worker() -> Worker {
        let (tx, _rx) = mpsc::channel::<Task>(100);
        Worker {
            id: Uuid::new_v4(),
            task_tx: tx,
            status: WorkState::Idle,
            executable: PathBuf::from("/fake/path"),
            skills: vec![
                Skill::new("analyze_text".to_string()).unwrap(),
                Skill::new("process_image".to_string()).unwrap(),
            ],
            current_task: None,
            completed_task: 0,
        }
    }

    #[test]
    fn worker_has_skill_returns_true_when_worker_has_the_skill() {
        let worker = create_test_worker();
        let skill = Skill::new("analyze_text".to_string()).unwrap();
        assert!(worker.has_skill(skill));
    }

    #[test]
    fn worker_has_skill_returns_false_when_worker_lacks_the_skill() {
        let worker = create_test_worker();
        let skill = Skill::new("nonexistent".to_string()).unwrap();
        assert!(!worker.has_skill(skill));
    }

    #[test]
    fn worker_list_skills_returns_copy_of_skills() {
        let worker = create_test_worker();
        let skills = worker.list_skills();
        assert_eq!(skills.len(), 2);
        assert!(skills.iter().any(|s| s.name == "analyze_text"));
        assert!(skills.iter().any(|s| s.name == "process_image"));
    }

    #[test]
    fn worker_capacity_rate_returns_percentage_between_zero_and_hundred() {
        let worker = create_test_worker();
        let rate = worker.capacity_rate();
        assert!(rate >= 0.0);
        assert!(rate <= 100.0);
    }
}
