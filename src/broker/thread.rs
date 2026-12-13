use crate::broker::model::*;
use crate::broker::task_book::TaskState;
use crate::worker::thread::{WorkState, WorkerEvent};

pub async fn broker_loop(mut broker: Broker) {

    loop {
        tokio::select! {
            // Commands from tui
             
            Some(command) = broker.command_rx.recv() => {
                if broker.handle_command(command).await.unwrap() {
                    break;
                }
            }
            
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
            let _ = broker.task_book.update_state(&task_id, TaskState::Processing { worker_id }, None);
        },
        WorkerEvent::TaskCompleted { task_id, worker_id, result } => {
            broker.update_worker_status(worker_id, WorkState::Idle, None)?;
            let _ = broker.task_book.update_state(&task_id, TaskState::Completed, Some(result));
        },

        WorkerEvent::TaskFailed { task_id, worker_id, error, } => {
            broker.update_worker_status(worker_id, WorkState::Idle, None)?;
            let _ = broker.task_book.update_state(&task_id, TaskState::Failed { error }, None);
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
    use serde_json::Value;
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
            WorkerEvent::TaskCompleted { task_id, worker_id , result: Value::Null},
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
