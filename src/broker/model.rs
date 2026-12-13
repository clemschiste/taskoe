use std::{
    collections::HashMap, path::PathBuf, sync::{
        Arc, atomic::{AtomicBool, Ordering},
    },
};

use crate::{broker::channels::*, router::TaskResponse, worker::thread::{WorkerHandle, worker_loop}};
use crate::broker::channels::TaskSnapshot;
use crate::broker::error::BrokerError;
use crate::broker::skill_book::SkillBook;
use crate::broker::task_book::{TaskBook, TaskState};
use serde_json::Value;
use tokio::{sync::{
    mpsc::{self, Receiver},
    watch,
}, task::JoinHandle};
use uuid::Uuid;

use crate::{
    router::TaskRequest,
    task::Task,
    worker::model::Worker,
    worker::skills::Skill,
    worker::thread::{WorkState, WorkerEvent},
};

#[derive(Debug)]
pub struct Broker {
    /// Receive commands from tui
    pub command_rx: Receiver<BrokerCommand>,
    /// Send snaps to tui
    pub snapshot_tx: watch::Sender<BrokerSnapshot>,
    /// Channel for the receiving api task call
    pub request_channel: Channel<TaskRequest>,
    /// Channel for the receiving status of workers
    pub event_channel: Channel<WorkerEvent>,
    /// List of current tasks
    pub task_book: TaskBook,
    /// List of available skills
    pub skill_book: SkillBook,
    /// List of available workers
    pub workers: Vec<Worker>,
    /// Store the thread handle of each worker loop
    pub worker_handles: HashMap<Uuid, JoinHandle<()>>,
    /// Exit tui
    pub exit: bool,
    /// Signal shared with the TUI to tell it to quit when the broker shuts down
    pub shutdown_flag: Arc<AtomicBool>,
}

impl Broker {
    /// Private Uuid generation
    fn generate_id(&self) -> Uuid {
        Uuid::new_v4()
    }

    /// Register a new worker, providing its set of skills
    /// In case of internal worker : skills must have a handler associated in the handler registry,
    /// In case of external worker : it defines the local skills of the worker and must be faced with its own handlers
    pub fn register_worker(
        &mut self,
        skills: Vec<Skill>,
        executable_path: PathBuf,
    ) -> WorkerHandle {
        let id = self.generate_id();
        let task_channel = Channel::from_tuple(mpsc::channel::<Task>(100));

        for skill in &skills {
            self.insert_into_skill_book(id, skill.clone());
        }

        let worker = Worker {
            id,
            task_tx: task_channel.tx,
            status: WorkState::Idle,
            executable: executable_path,
            skills,
            current_task: None,
            completed_task: 0,
        };

        self.workers.push(worker.clone());
        self.publish_snapshot();

        WorkerHandle {
            worker,
            worker_rx: task_channel.rx,
            worker_tx: self.event_channel.tx.clone()
        }

    }

    /// Update worker status providing (broker only on rx_event)
    pub fn update_worker_status(
        &mut self,
        worker_id: Uuid,
        new_status: WorkState,
        opt_task_id: Option<Uuid>,
    ) -> anyhow::Result<()> {
        let worker = self
            .workers
            .iter_mut()
            .find(|w| w.id == worker_id)
            .ok_or_else(|| anyhow::anyhow!("worker #{worker_id} not found"))?;

        worker.status = new_status;
        worker.current_task = opt_task_id;
        if let WorkState::Idle = worker.status {
            worker.completed_task += 1
        };

        Ok(())
    }

    /// Publish snapshot (shared with TUI) in the watch channel.
    pub fn publish_snapshot(&self) {
        self.snapshot_tx.send_replace(BrokerSnapshot {
            workers: self.get_worker_snapshot(),
            tasks: self.get_task_snapshot(),
        });
    }

    pub fn get_task_snapshot(&self) -> Vec<TaskSnapshot> {
        self.task_book
            .table
            .iter()
            .map(|(id, entry)| TaskSnapshot {
                id: *id,
                skill_name: entry.skill_name.clone(),
                state: entry.state.label(),
                worker_id: match &entry.state {
                    TaskState::Processing { worker_id } => Some(*worker_id),
                    _ => None,
                },
                error: match &entry.state {
                    TaskState::Failed { error } => Some(error.clone()),
                    TaskState::RetryPending { error } => Some(error.clone()),
                    _ => None,
                },
                created_at: entry.created_at,
                updated_at: entry.updated_at,
            })
            .collect()
    }

    pub fn get_worker_snapshot(&self) -> Vec<WorkerSnapshot> {
        self.workers
            .iter()
            .map(|worker| WorkerSnapshot {
                id: worker.id,
                status: worker.status,
                current_task: worker.current_task,
                completed_task: worker.completed_task,
                skills: worker.skills.clone(),
            })
            .collect()
    }

    pub fn try_find_skill(&self, request_skill: &Skill) -> Result<&Skill, BrokerError> {
        if let Some(skill) = self
            .skill_book
            .table
            .keys()
            .find(|skill| skill.name == request_skill.name)
        {
            Ok(skill)
        } else {
            Err(BrokerError::SkillError(format!(
                "the skill named {} does not exist",
                request_skill.name
            )))
        }
    }

    /// Insert skills and worker_id into the skill book hashmap.
    /// Push the worker_id or insert the skill if it does not exist.
    pub fn insert_into_skill_book(&mut self, worker_id: Uuid, skill: Skill) {
        if let Some(uuid_list) = self.skill_book.table.get_mut(&skill) {
            uuid_list.push(worker_id);
        } else {
            self.skill_book.table.insert(skill, vec![worker_id]);
        }
    }

    
    pub fn try_convert_to_task(&self, skill: &Skill, params: &Value) -> Result<Task, BrokerError> {
        let requested_skill = skill.clone();
        let requested_params = params.clone();

        if let Ok(skill) = self.try_find_skill(&requested_skill) {
            Ok(Task {
                id: Uuid::new_v4(),
                expected_skill: skill.clone(),
                params: requested_params,
            })
        } else {
            Err(BrokerError::SkillError(format!(
                "could not accept request: the skill {} is not supporter by any of the workers.",
                skill.name
            )))
        }
    }

    /// Find the best target for the task. Based on a calculus :
    /// - 1) Worker is declared able to do the said task,
    /// - 2) Worker is idle,
    /// - 3) Worker is processing, and the channel is not full
    pub fn dispatch(&self, task: &Task) -> Result<&Worker, BrokerError> {
        let best_worker = self
            .workers
            .iter()
            .filter(|w| w.skills.contains(&task.expected_skill))
            .filter(|w| !matches!(w.status, WorkState::Offline))
            .min_by(|a, b| {
                let score_a = self.calculate_score(a);
                let score_b = self.calculate_score(b);

                score_a.total_cmp(&score_b)
            });

        match best_worker {
            None => Err(BrokerError::SkillError(format!(
                "task {} cannot be handled as no worker with the skill {:?} are running right now.",
                task.id, task.expected_skill
            ))),
            Some(best_worker) => Ok(best_worker),
        }
    }

    pub fn store_thread_handle(&mut self, worker_id: Uuid, handle: JoinHandle<()>) {
        self.worker_handles.insert(worker_id, handle);
    }

    /// Remove worker from the worker list, from the task book and from the joinhandle hashmap
    pub fn remove_worker(&mut self, worker_id: Uuid) -> Result<(), BrokerError> {
        // delete from worker vector
        if let Some(idx) = self.workers.iter().position(|w| w.id == worker_id) {
            self.workers.remove(idx);
        } else {
            return Err(BrokerError::WorkerError("could not delete worker".to_string()))
        }

        // delete from handle hashmap and task book
        self.worker_handles.remove(&worker_id);
        self.task_book.table.remove(&worker_id);

        Ok(())
        
    }

    /// To be improved... a lot
    fn calculate_score(&self, worker: &Worker) -> f32 {
        let mut score: f32 = 0.0;
        if worker.current_task.is_none() {
            score += 1000.0;
        }

        score += worker.capacity_rate();

        score
    }

    pub fn task_result(&self, task_id: &Uuid) -> Result<TaskResponse, BrokerError> {
        if let Some(task) = self.task_book.get(task_id) {
            Ok( TaskResponse { status: task.state.clone(), result: task.result.clone()} )
        } else {
            Err(BrokerError::TaskError("the id provided does not match any task".to_string()))
        }
    }

    pub async fn handle_command(&mut self, command: BrokerCommand) -> Result<bool, BrokerError> {
        match command {
            BrokerCommand::RegisterWorker {
                executable,
                capabilities,
            } => {
                let skill_list = Skill::try_convert_list_to_skills(capabilities)
                    .map_err(|e| BrokerError::SkillError(e.to_string()))?;

                let worker_handle = self.register_worker(skill_list, executable);
                let worker_id = worker_handle.worker.id;

                let handle = tokio::spawn(async move {
                    worker_loop(worker_handle).await
                });

                self.store_thread_handle(worker_id, handle);

                Ok(false)
            }
            BrokerCommand::TaskRequest {
                skill,
                params,
                response_tx,
            } => {
                    // Try convert task to the self if it does not -> Send error response
                    if let Ok(task) = self.try_convert_to_task(&skill, &params) {

                        // Register the task as QUEUED in the task book before dispatching
                        self.task_book.insert(task.id, TaskState::Queued, task.expected_skill.name.clone());

                        // Try to dispatch the task to workers. If no worker can execute -> Send error response
                        // If a worker is found -> Send Ok response
                        if let Ok(worker) = self.dispatch(&task) {
                            let worker_id = worker.id;
                            let task_tx = worker.task_tx.clone();

                            let task_id = task.id;
                            if let Err(e) = task_tx.send(task).await {
                                eprintln!("Failed sending task to worker #{}: {e}", worker_id);
                                let _ = self.task_book.update_state(&task_id, TaskState::Failed { error: format!("worker disconnected: {e}") }, None);
                                if let Err(e) = self.remove_worker(worker_id) {
                                    eprintln!("Failed to delete dead worker #{}: {e}", worker_id)
                                };
                            } else {
                                response_tx.send(Ok(()))
                                    .expect("cannot communicate response");
                            }
                        } else {
                            let error = format!("no worker available for the skill '{}', task cannot be accepted.", skill.name);
                            let _ = self.task_book.update_state(&task.id, TaskState::Failed { error: error.clone() }, None);
                            response_tx.send(
                                Err(BrokerError::WorkerError(
                                    error
                                ))
                            ).expect("cannot communicate response"); // might panic here
                        }
                    } else {
                        // No skill error
                        response_tx.send(
                                Err(BrokerError::SkillError(
                                    format!("the skill '{}' is not supported by any of the workers.", skill.name)
                            ))
                            ).expect("cannot communicate response"); // might panic here
                    }

                Ok(false)

                },

            BrokerCommand::TaskResult {
                task_id,
                response_tx,
            } => {
                let result = self.task_result(&task_id);

                response_tx.send(result).expect("could not communicate response");

                Ok(false)
            }
            BrokerCommand::Shutdown => {
                self.shutdown_flag.store(true, Ordering::Release);
                Ok(true)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::Task as TaskModel;
    use crate::worker::skills::Skill;
    use crate::worker::thread::WorkState;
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

    fn add_test_worker(broker: &mut Broker, skills: Vec<Skill>, status: WorkState) -> Uuid {
        let id = Uuid::new_v4();
        let (tx, _rx) = mpsc::channel::<TaskModel>(100);

        let worker = Worker {
            id,
            task_tx: tx,
            status,
            executable: PathBuf::from("/fake/path"),
            skills: skills.clone(),
            current_task: None,
            completed_task: 0,
        };

        for skill in &skills {
            broker.insert_into_skill_book(id, skill.clone());
        }

        broker.workers.push(worker);
        id
    }

    #[test]
    fn broker_register_worker_adds_to_workers_list() {
        let mut broker = create_test_broker();
        let skills = vec![Skill::new("analyze_text".to_string()).unwrap()];

        let handle = broker.register_worker(skills, PathBuf::from("/fake/path"));

        assert_eq!(broker.workers.len(), 1);
        assert_eq!(broker.workers[0].id, handle.worker.id);
        assert_eq!(broker.workers[0].status, WorkState::Idle);
        assert_eq!(broker.workers[0].completed_task, 0);
    }

    #[test]
    fn broker_register_worker_inserts_skills_into_skill_book() {
        let mut broker = create_test_broker();
        let skills = vec![
            Skill::new("analyze_text".to_string()).unwrap(),
            Skill::new("process_image".to_string()).unwrap(),
        ];

        broker.register_worker(skills, PathBuf::from("/fake/path"));

        assert!(broker.skill_book.table.len() >= 2);
        let analyze_key = Skill::new("analyze_text".to_string()).unwrap();
        assert!(broker.skill_book.table.contains_key(&analyze_key));
    }

    #[test]
    fn broker_update_worker_status_sets_processing_and_task() {
        let mut broker = create_test_broker();
        let worker_id = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );
        let task_id = Uuid::new_v4();

        let result = broker.update_worker_status(worker_id, WorkState::Processing, Some(task_id));

        assert!(result.is_ok());
        let worker = broker.workers.iter().find(|w| w.id == worker_id).unwrap();
        assert_eq!(worker.status, WorkState::Processing);
        assert_eq!(worker.current_task, Some(task_id));
    }

    #[test]
    fn broker_update_worker_status_idle_increments_completed_task() {
        let mut broker = create_test_broker();
        let worker_id = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Processing,
        );

        let result = broker.update_worker_status(worker_id, WorkState::Idle, None);

        assert!(result.is_ok());
        let worker = broker.workers.iter().find(|w| w.id == worker_id).unwrap();
        assert_eq!(worker.status, WorkState::Idle);
        assert_eq!(worker.completed_task, 1);
        assert_eq!(worker.current_task, None);
    }

    #[test]
    fn broker_update_worker_status_nonexistent_worker_returns_error() {
        let mut broker = create_test_broker();
        let nonexistent_id = Uuid::new_v4();

        let result = broker.update_worker_status(nonexistent_id, WorkState::Idle, None);

        assert!(result.is_err());
    }

    #[test]
    fn broker_get_worker_snapshot_returns_all_workers() {
        let mut broker = create_test_broker();
        let id1 = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );
        let id2 = add_test_worker(
            &mut broker,
            vec![Skill::new("process_image".to_string()).unwrap()],
            WorkState::Processing,
        );

        let snapshots = broker.get_worker_snapshot();

        assert_eq!(snapshots.len(), 2);
        let ids: Vec<Uuid> = snapshots.iter().map(|s| s.id).collect();
        assert!(ids.contains(&id1));
        assert!(ids.contains(&id2));
    }

    #[test]
    fn broker_get_task_snapshot_empty_when_no_tasks() {
        let broker = create_test_broker();

        let snapshots = broker.get_task_snapshot();

        assert!(snapshots.is_empty());
    }

    #[test]
    fn broker_try_find_skill_returns_skill_when_it_exists() {
        let mut broker = create_test_broker();
        let skill = Skill::new("analyze_text".to_string()).unwrap();
        broker.skill_book.table.insert(skill.clone(), vec![]);

        let result = broker.try_find_skill(&skill);

        assert!(result.is_ok());
        assert_eq!(result.unwrap().name, "analyze_text");
    }

    #[test]
    fn broker_try_find_skill_returns_error_when_skill_does_not_exist() {
        let broker = create_test_broker();
        let skill = Skill::new("nonexistent".to_string()).unwrap();

        let result = broker.try_find_skill(&skill);

        assert!(result.is_err());
    }

    #[test]
    fn broker_dispatch_returns_worker_with_matching_skill() {
        let mut broker = create_test_broker();
        let worker_id = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );

        let task = TaskModel::new_empty_params(Skill::new("analyze_text".to_string()).unwrap());

        let result = broker.dispatch(&task);

        assert!(result.is_ok());
        assert_eq!(result.unwrap().id, worker_id);
    }

    #[test]
    fn broker_dispatch_returns_error_when_no_worker_has_skill() {
        let mut broker = create_test_broker();
        add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );

        let task = TaskModel::new_empty_params(Skill::new("nonexistent".to_string()).unwrap());

        let result = broker.dispatch(&task);

        assert!(result.is_err());
    }

    #[test]
    fn broker_dispatch_excludes_offline_workers() {
        let mut broker = create_test_broker();
        add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Offline,
        );

        let task = TaskModel::new_empty_params(Skill::new("analyze_text".to_string()).unwrap());

        let result = broker.dispatch(&task);

        assert!(result.is_err());
    }

    #[test]
    fn broker_dispatch_prefers_idle_worker_over_processing() {
        let mut broker = create_test_broker();
        let idle_id = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );
        let _processing_id = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Processing,
        );

        let task = TaskModel::new_empty_params(Skill::new("analyze_text".to_string()).unwrap());

        let result = broker.dispatch(&task);

        assert!(result.is_ok());
        assert_eq!(result.unwrap().id, idle_id);
    }

    #[tokio::test]
    async fn broker_store_thread_handle_inserts_into_map() {
        let mut broker = create_test_broker();
        let worker_id = Uuid::new_v4();
        let handle = tokio::spawn(async {});

        broker.store_thread_handle(worker_id, handle);

        assert!(broker.worker_handles.contains_key(&worker_id));
    }

    #[tokio::test]
    async fn broker_remove_worker_removes_from_workers_and_handles() {
        let mut broker = create_test_broker();
        let worker_id = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );
        broker.store_thread_handle(worker_id, tokio::spawn(async {}));

        let result = broker.remove_worker(worker_id);

        assert!(result.is_ok());
        assert!(broker.workers.iter().all(|w| w.id != worker_id));
        assert!(!broker.worker_handles.contains_key(&worker_id));
    }

    #[test]
    fn broker_remove_worker_nonexistent_returns_error() {
        let mut broker = create_test_broker();

        let result = broker.remove_worker(Uuid::new_v4());

        assert!(result.is_err());
    }

    #[test]
    fn broker_calculate_score_is_higher_for_idle_worker() {
        let mut broker = create_test_broker();
        let _idle_worker = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Idle,
        );
        let processing_worker = add_test_worker(
            &mut broker,
            vec![Skill::new("analyze_text".to_string()).unwrap()],
            WorkState::Processing,
        );

        // Set current_task on the processing worker to make it non-idle
        broker.workers.iter_mut().find(|w| w.id == processing_worker).unwrap().current_task = Some(Uuid::new_v4());

        let idle_score = broker.calculate_score(&broker.workers[0]);
        let processing_score = broker.calculate_score(&broker.workers[1]);

        assert!(idle_score > processing_score);
    }

    #[tokio::test]
    async fn broker_handle_command_shutdown_sets_flag_and_returns_true() {
        let mut broker = create_test_broker();

        let result = broker.handle_command(BrokerCommand::Shutdown).await;

        assert!(result.is_ok());
        assert!(result.unwrap());
        assert!(broker.shutdown_flag.load(Ordering::Acquire));
    }
}
