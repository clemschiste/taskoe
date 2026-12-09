use crate::worker::registry::HandlerRegistry;
use crate::task::Task;
use std::time::Duration;
use tokio::sync::mpsc::self;
use uuid::Uuid;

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

