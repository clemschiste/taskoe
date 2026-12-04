use super::Task;
use crate::{state::AppState, task::handle_task};
use tokio::sync::mpsc;
use uuid::Uuid;
use std::time::Duration;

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
pub fn worker_update(worker_event: WorkerEvent, state: &AppState) -> anyhow::Result<()> {
    match worker_event {
        WorkerEvent::TaskStarted { task_id, worker_id } => {
            if let Ok(mut workers) = state.workers.write() {
                let worker = workers
                    .iter_mut()
                    .find(|w| w.id == worker_id)
                    .ok_or_else(|| anyhow::anyhow!("worker #{worker_id} not found"))?;

                worker.status = WorkState::Processing;
                worker.current_task = Some(task_id);
            }
        }
        WorkerEvent::TaskCompleted {
            task_id: _,
            worker_id,
        } => {
            if let Ok(mut workers) = state.workers.write() {
                let worker = workers.iter_mut().find(|w| w.id == worker_id).unwrap();

                worker.status = WorkState::Idle;
                worker.current_task = None;
                worker.completed_task += 1;
            }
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
) {
    while let Some(task) = rx.recv().await {
        let task_id = Uuid::new_v4();

        if worker_tx
            .send(WorkerEvent::TaskStarted {
                task_id,
                worker_id: id,
            })
            .await
            .is_err()
        {
            break;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
        handle_task(task).await;

        if worker_tx
            .send(WorkerEvent::TaskCompleted {
                task_id,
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

#[derive(Copy, Clone)]
pub enum WorkerEvent {
    TaskStarted { task_id: Uuid, worker_id: usize },
    TaskCompleted { task_id: Uuid, worker_id: usize },
}
