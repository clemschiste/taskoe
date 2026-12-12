use std::{
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc},
    time::SystemTime,
};

use tokio::sync::{
    mpsc::{self, channel, Receiver, Sender},
    watch,
};
use uuid::Uuid;

use crate::broker::task_book::TaskStateLabel;
use crate::worker::{skills::Skill, thread::WorkState};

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
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
}
