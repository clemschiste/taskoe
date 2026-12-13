use std::{
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc},
    time::SystemTime,
};

use serde_json::Value;
use tokio::sync::{
    mpsc::{self, channel, Receiver, Sender},
    oneshot, watch,
};
use uuid::Uuid;

use crate::{
    broker::error::BrokerError,
    worker::{skills::Skill, thread::WorkState},
};
use crate::{broker::task_book::TaskStateLabel, router::TaskResponse};

#[derive(Debug)]
pub struct Channel<T> {
    pub tx: Sender<T>,
    pub rx: Receiver<T>,
}

impl<T> Channel<T> {
    /// Create a new channel struct with a buffer
    pub fn new(buffer: usize) -> Self {
        let (tx, rx) = channel::<T>(buffer);
        Self { tx, rx }
    }

    /// Create channel struct from mpsc tuple
    pub fn from_tuple((tx, rx): (Sender<T>, Receiver<T>)) -> Self {
        Self { tx, rx }
    }
}

#[derive(Clone, Debug)]
pub struct BrokerHandle {
    pub command_tx: mpsc::Sender<BrokerCommand>,
    pub snapshot_rx: watch::Receiver<BrokerSnapshot>,
    pub shutdown_flag: Arc<AtomicBool>,
}

pub enum BrokerCommand {
    Shutdown,
    RegisterWorker {
        executable: PathBuf,
        capabilities: Vec<String>,
    },
    TaskResult {
        task_id: Uuid,
        response_tx: oneshot::Sender<Result<TaskResponse, BrokerError>>,
    },
    TaskRequest {
        skill: Skill,
        params: Value,
        response_tx: oneshot::Sender<Result<(), BrokerError>>,
    },
}

#[derive(Clone, Debug)]
pub struct BrokerSnapshot {
    pub workers: Vec<WorkerSnapshot>,
    pub tasks: Vec<TaskSnapshot>,
}

#[derive(Clone, Debug)]
pub struct WorkerSnapshot {
    pub id: Uuid,
    pub status: WorkState,
    pub current_task: Option<Uuid>,
    pub completed_task: usize,
    pub skills: Vec<Skill>,
}

#[derive(Clone, Debug)]
pub struct TaskSnapshot {
    pub id: Uuid,
    pub skill_name: String,
    pub state: TaskStateLabel,
    pub worker_id: Option<Uuid>,
    pub error: Option<String>,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::task_book::TaskStateLabel;
    use crate::worker::thread::WorkState;
    use std::time::SystemTime;
    use uuid::Uuid;

    #[test]
    fn broker_snapshot_can_hold_workers_and_tasks() {
        let worker_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![WorkerSnapshot {
                id: worker_id,
                status: WorkState::Idle,
                current_task: None,
                completed_task: 0,
                skills: vec![],
            }],
            tasks: vec![TaskSnapshot {
                id: task_id,
                skill_name: "analyze_text".to_string(),
                state: TaskStateLabel::Completed,
                worker_id: Some(worker_id),
                error: None,
                created_at: SystemTime::now(),
                updated_at: SystemTime::now(),
            }],
        };

        assert_eq!(snapshot.workers.len(), 1);
        assert_eq!(snapshot.workers[0].id, worker_id);
        assert_eq!(snapshot.tasks.len(), 1);
        assert_eq!(snapshot.tasks[0].id, task_id);
    }

    #[test]
    fn broker_snapshot_can_be_empty() {
        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![],
        };

        assert!(snapshot.workers.is_empty());
        assert!(snapshot.tasks.is_empty());
    }

    #[test]
    fn worker_snapshot_has_all_fields() {
        let id = Uuid::new_v4();
        let task_id = Uuid::new_v4();

        let snapshot = WorkerSnapshot {
            id,
            status: WorkState::Processing,
            current_task: Some(task_id),
            completed_task: 5,
            skills: vec![],
        };

        assert_eq!(snapshot.id, id);
        assert_eq!(snapshot.status, WorkState::Processing);
        assert_eq!(snapshot.current_task, Some(task_id));
        assert_eq!(snapshot.completed_task, 5);
        assert!(snapshot.skills.is_empty());
    }

    #[test]
    fn task_snapshot_has_all_fields() {
        let id = Uuid::new_v4();
        let worker_id = Uuid::new_v4();
        let now = SystemTime::now();

        let snapshot = TaskSnapshot {
            id,
            skill_name: "process_image".to_string(),
            state: TaskStateLabel::Processing,
            worker_id: Some(worker_id),
            error: None,
            created_at: now,
            updated_at: now,
        };

        assert_eq!(snapshot.id, id);
        assert_eq!(snapshot.skill_name, "process_image");
        assert_eq!(snapshot.state, TaskStateLabel::Processing);
        assert_eq!(snapshot.worker_id, Some(worker_id));
        assert_eq!(snapshot.created_at, now);
        assert_eq!(snapshot.updated_at, now);
    }
}
