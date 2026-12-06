use super::Task;
use crate::{registry::HandlerRegistry, state::AppState, task::TaskBook};
use anyhow::anyhow;
use tokio::sync::mpsc;
use uuid::Uuid;
use std::{sync::Arc, time::Duration};

#[derive(Debug, Clone)]
pub struct Worker {
    pub id: usize,
    pub broker_tx: mpsc::Sender<Task>,
    pub status: WorkState,
    pub current_task: Option<Uuid>,
    pub completed_task: usize,
}

impl Worker {
    pub fn initialize(
        worker_amount: usize,
        channel_buffer: usize,
    ) -> (Vec<Worker>, Vec<mpsc::Receiver<Task>>) {
        let mut team = Vec::new();
        let mut receivers = Vec::new();

        for i in 0..worker_amount {
            let (broker_tx, worker_rx) = mpsc::channel(channel_buffer);
            receivers.push(worker_rx);
            team.push(Worker {
                id: i,
                broker_tx,
                status: WorkState::Idle,
                current_task: None,
                completed_task: 0,
            });
        }

        (team, receivers)
    }
}

// Access to Arc<RwLock<Vec<Worker>>> in state in order to update worker info
// This function is used by the broker only
pub fn worker_update(worker_event: WorkerEvent, state: &AppState, task_book: &mut TaskBook) -> anyhow::Result<()> {
    match worker_event {
        WorkerEvent::TaskStarted { task_id, worker_id } => {
            change_worker_status(state, worker_id, WorkState::Processing, Some(task_id))?;
            
        }
        WorkerEvent::TaskCompleted { task_id: _, worker_id } => {
            change_worker_status(state, worker_id, WorkState::Idle, None)?;
        },

        WorkerEvent::TaskFailed { task_id, worker_id, error, } => {
            change_worker_status(state, worker_id, WorkState::Idle, None)?;
            task_book.add(task_id, crate::task::TaskState::RetryPending { error });
        }
    }
    Ok(())
}

/// Boucle de traitement d'un worker : attend des tâches sur son receiver,
/// signale le début/la fin via le channel d'événements du broker.
pub async fn worker_loop(
    id: usize,
    mut rx: mpsc::Receiver<Task>,
    worker_tx: mpsc::Sender<WorkerEvent>,
    registry: Arc<HandlerRegistry>,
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

        if let Err(e) = registry.execute(task.method.as_str(), task.params).await &&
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

pub fn change_worker_status(state: &AppState, worker_id: usize, new_status: WorkState, opt_task_id: Option<Uuid>) -> anyhow::Result<()> {
    let mut workers = state
        .workers
        .write()
        .map_err(|e| anyhow!("worker lock poisoned: {e}"))?;

         
    let worker = workers
        .iter_mut()
        .find(|w| w.id == worker_id)
        .ok_or_else(|| anyhow::anyhow!("worker #{worker_id} not found"))?;


    worker.status = new_status;
    worker.current_task = opt_task_id;

    // Counts even though we come from an error.
    // This doesnt work but I will probably deleted this.
    // The count can be handle in a different way (in the task book)
    if let WorkState::Idle = worker.status {worker.completed_task += 1};

    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum WorkState {
    Idle,
    Processing,
    Offline,
}

#[derive(Clone)]
pub enum WorkerEvent {
    TaskStarted { task_id: Uuid, worker_id: usize },
    TaskCompleted { task_id: Uuid, worker_id: usize },
    TaskFailed { task_id: Uuid, worker_id: usize, error: String },
}
