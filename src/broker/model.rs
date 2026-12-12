use std::{
    collections::HashMap, path::PathBuf, sync::{
        Arc, atomic::{AtomicBool, Ordering},
    },
};

use crate::{broker::channels::*, worker::{thread::WorkerHandle, thread::worker_loop}};
use crate::broker::channels::TaskSnapshot;
use crate::broker::error::BrokerError;
use crate::broker::skill_book::SkillBook;
use crate::broker::task_book::{TaskBook, TaskState};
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

    pub fn try_convert_to_task(&self, request: &TaskRequest) -> Result<Task, BrokerError> {
        let requested_skill = request.skill.clone();
        let requested_params = request.params.clone();

        if let Ok(skill) = self.try_find_skill(&requested_skill) {
            Ok(Task {
                id: Uuid::new_v4(),
                expected_skill: skill.clone(),
                params: requested_params,
            })
        } else {
            Err(BrokerError::SkillError(format!(
                "could not accept request: the skill {} is unknown to workers",
                request.skill.name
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

    pub fn handle_command(&mut self, command: BrokerCommand) -> Result<bool, BrokerError> {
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
            BrokerCommand::Shutdown => {
                self.shutdown_flag.store(true, Ordering::Release);
                Ok(true)
            }
        }
    }
}
