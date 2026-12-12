use crate::{task::Task, worker::model::Worker};
use std::time::Duration;
use uuid::Uuid;
use tokio::sync::mpsc::{Sender, Receiver};

/// Boucle de traitement d'un worker : attend des tâches sur son receiver,
/// signale le début/la fin via le channel d'événements du broker.
pub async fn worker_loop(mut handle: WorkerHandle) {
    while let Some(task) = handle.worker_rx.recv().await {

        if handle.worker_tx
            .send(WorkerEvent::TaskStarted {
                task_id: task.id,
                worker_id: handle.worker.id,
            })
            .await
            .is_err()
        {
            break;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(result) = tokio::process::Command::new(&handle.worker.executable).output().await {
            if handle.worker_tx
                .send(WorkerEvent::TaskCompleted {
                    task_id: task.id,
                    worker_id: handle.worker.id,
                })
                .await
                .is_err()
            {
                break;
            }
        } else {
            break;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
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


#[derive(Debug)]
pub struct WorkerHandle {
    pub worker: Worker,
    pub worker_rx: Receiver<Task>,
    pub worker_tx: Sender<WorkerEvent>,
}
