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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::channels::{BrokerSnapshot, Channel};
    use crate::broker::skill_book::SkillBook;
    use crate::broker::task_book::{TaskBook, TaskState};
    use crate::task::Task as TaskModel;
    use crate::worker::model::Worker;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::{mpsc, watch};
    use uuid::Uuid;

    fn create_test_broker() -> Broker {
        let (_command_tx, command_rx) = mpsc::channel(100);
        let (snapshot_tx, _snapshot_rx) = watch::channel(BrokerSnapshot {
            workers: vec![],
            tasks: vec![],
        });
        let (request_tx, request_rx) = mpsc::channel(100);
        let (event_tx, event_rx) = mpsc::channel(100);

        Broker {
            command_rx,
            snapshot_tx,
            request_channel: Channel::from_tuple((request_tx, request_rx)),
            event_channel: Channel::from_tuple((event_tx, event_rx)),
            task_book: TaskBook::default(),
            skill_book: SkillBook::default(),
            workers: Vec::new(),
            worker_handles: HashMap::new(),
            exit: false,
            shutdown_flag: Arc::new(AtomicBool::new(false)),
        }
    }

    fn add_test_worker(broker: &mut Broker, id: Uuid, status: WorkState) {
        let (tx, _rx) = mpsc::channel::<TaskModel>(100);
        let worker = Worker {
            id,
            task_tx: tx,
            status,
            executable: PathBuf::from("/fake/path"),
            skills: vec![],
            current_task: None,
            completed_task: 0,
        };
        broker.workers.push(worker);
    }

    #[test]
    fn state_update_task_started_sets_worker_processing_and_task_book_processing() {
        let mut broker = create_test_broker();
        let worker_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        add_test_worker(&mut broker, worker_id, WorkState::Idle);
        broker
            .task_book
            .insert(task_id, TaskState::Queued, "analyze_text".to_string());

        let result = state_update(
            WorkerEvent::TaskStarted { task_id, worker_id },
            &mut broker,
        );

        assert!(result.is_ok());
        let worker = broker.workers.iter().find(|w| w.id == worker_id).unwrap();
        assert_eq!(worker.status, WorkState::Processing);
        assert_eq!(worker.current_task, Some(task_id));

        let task_entry = broker.task_book.get(&task_id).unwrap();
        assert_eq!(task_entry.state, TaskState::Processing { worker_id });
    }

    #[test]
    fn state_update_task_completed_sets_worker_idle_and_task_book_completed() {
        let mut broker = create_test_broker();
        let worker_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        add_test_worker(&mut broker, worker_id, WorkState::Processing);
        broker
            .task_book
            .insert(task_id, TaskState::Queued, "analyze_text".to_string());

        let result = state_update(
            WorkerEvent::TaskCompleted { task_id, worker_id },
            &mut broker,
        );

        assert!(result.is_ok());
        let worker = broker.workers.iter().find(|w| w.id == worker_id).unwrap();
        assert_eq!(worker.status, WorkState::Idle);
        assert_eq!(worker.current_task, None);
        assert_eq!(worker.completed_task, 1);

        let task_entry = broker.task_book.get(&task_id).unwrap();
        assert_eq!(task_entry.state, TaskState::Completed);
    }

    #[test]
    fn state_update_task_failed_sets_worker_idle_and_task_book_failed() {
        let mut broker = create_test_broker();
        let worker_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        add_test_worker(&mut broker, worker_id, WorkState::Processing);
        broker
            .task_book
            .insert(task_id, TaskState::Queued, "analyze_text".to_string());

        let result = state_update(
            WorkerEvent::TaskFailed {
                task_id,
                worker_id,
                error: "something went wrong".to_string(),
            },
            &mut broker,
        );

        assert!(result.is_ok());
        let worker = broker.workers.iter().find(|w| w.id == worker_id).unwrap();
        assert_eq!(worker.status, WorkState::Idle);
        assert_eq!(worker.current_task, None);

        let task_entry = broker.task_book.get(&task_id).unwrap();
        assert_eq!(
            task_entry.state,
            TaskState::Failed {
                error: "something went wrong".to_string()
            }
        );
    }
}
