use crate::broker::model::*;
use crate::broker::error::BrokerError;
use crate::broker::task_book::TaskState;
use crate::worker::thread::{WorkState, WorkerEvent};

pub async fn broker_loop(mut broker: Broker) {

    loop {
        tokio::select! {
            // Commands from tui
             
            Some(command) = broker.command_rx.recv() => {
                if broker.handle_command(command).unwrap() {
                    break;
                }
            }
            
            // Should convert request or cancel it
            Some(task_request) = broker.request_channel.rx.recv() => {

                // Try convert task to the broker if it does not -> Send error response
                if let Ok(task) = broker.try_convert_to_task(&task_request) {

                    // Register the task as QUEUED in the task book before dispatching
                    broker.task_book.insert(task.id, TaskState::Queued, task.expected_skill.name.clone());

                    // Try to dispatch the task to workers. If no worker can execute -> Send error response
                    // If a worker is found -> Send Ok response
                    if let Ok(worker) = broker.dispatch(&task) {
                        let worker_id = worker.id;
                        let task_tx = worker.task_tx.clone();

                        let task_id = task.id;
                        if let Err(e) = task_tx.send(task).await {
                            eprintln!("Failed sending task to worker #{}: {e}", worker_id);
                            let _ = broker.task_book.update_state(&task_id, TaskState::Failed { error: format!("worker disconnected: {e}") });
                            if let Err(e) = broker.remove_worker(worker_id) {
                                eprintln!("Failed to delete dead worker #{}: {e}", worker_id)
                            };
                        } else {
                            task_request.response_tx.send(Ok(()))
                                .expect("cannot communicate response");
                        }
                    } else {
                        let error = format!("no worker available for the skill '{}', task cannot be accepted.", task_request.skill.name);
                        let _ = broker.task_book.update_state(&task.id, TaskState::Failed { error: error.clone() });
                        task_request.response_tx.send(
                            Err(BrokerError::WorkerError(
                                error
                            ))
                        ).expect("cannot communicate response"); // might panic here
                    }
                } else {
                    // No skill error
                    task_request.response_tx.send(
                            Err(BrokerError::SkillError(
                                format!("the skill '{}' is not supported by any of the workers.", task_request.skill.name)
                        ))
                        ).expect("cannot communicate response"); // might panic here
                }
            },

            // Worker status event
            // Update taskbook and worker state
            Some(event) = broker.event_channel.rx.recv() => {
                if let Err(e) = state_update(event, &mut broker) {
                    eprintln!("{e}");
                }

                broker.publish_snapshot();
            }
        }
    }
}

// Access to Arc<RwLock<Vec<Worker>>> in state in order to update worker info
// This function is used by the broker only
pub fn state_update(event: WorkerEvent, broker: &mut Broker) -> anyhow::Result<()> {
    match event {
        WorkerEvent::TaskStarted { task_id, worker_id } => {
            broker.update_worker_status(worker_id, WorkState::Processing, Some(task_id))?;
            let _ = broker.task_book.update_state(&task_id, TaskState::Processing { worker_id });
        },
        WorkerEvent::TaskCompleted { task_id, worker_id } => {
            broker.update_worker_status(worker_id, WorkState::Idle, None)?;
            let _ = broker.task_book.update_state(&task_id, TaskState::Completed);
        },

        WorkerEvent::TaskFailed { task_id, worker_id, error, } => {
            broker.update_worker_status(worker_id, WorkState::Idle, None)?;
            let _ = broker.task_book.update_state(&task_id, TaskState::Failed { error });
        }
    }
    Ok(())
}
