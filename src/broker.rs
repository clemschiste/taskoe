use tokio::sync::{mpsc::{self, Receiver, Sender, channel}, watch};
use uuid::Uuid;

use crate::{router::TaskRequest, task::{Task, TaskBook, TaskState}, worker::{Skill, SkillBook, WorkState, Worker, WorkerEvent}};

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
    /// Exit tui
    pub exit: bool,
}

impl Broker {
    fn generate_id(&self) -> Uuid {
        Uuid::new_v4()
    }

    /// Register a new worker, providing its set of skills
    /// In case of internal worker : skills must have a handler associated in the handler registry,
    /// In case of external worker : it defines the local skills of the worker and must be faced with its own handlers
    pub fn register_worker(&mut self, skills: Vec<Skill>) -> (Uuid, Receiver<Task>, Sender<WorkerEvent>) {
        let id = self.generate_id();
        let task_channel = Channel::from_tuple(mpsc::channel::<Task>(100));

        for skill in &skills {
            self.insert_into_skill_book(id, skill.clone());
        }

        let worker = Worker {
            id,
            task_tx: task_channel.tx,
            status: crate::worker::WorkState::Idle,
            skills,
            current_task: None,
            completed_task: 0,
        };

        self.workers.push(worker);
        self.publish_snapshot();

        (id, task_channel.rx, self.event_channel.tx.clone())
    }

    /// Update worker status providing (broker only on rx_event)
    fn update_worker_status(&mut self, worker_id: Uuid, new_status: WorkState, opt_task_id: Option<Uuid>) -> anyhow::Result<()> {
        let worker = self.workers
            .iter_mut()
            .find(|w| w.id == worker_id)
            .ok_or_else(|| anyhow::anyhow!("worker #{worker_id} not found"))?;

        worker.status = new_status;
        worker.current_task = opt_task_id;
        if let WorkState::Idle = worker.status {worker.completed_task += 1};

        Ok(())
    }

    /// Publish snapshot (shared with TUI) in the watch channel.
    pub fn publish_snapshot(&self) {
        self.snapshot_tx.send_replace(BrokerSnapshot {
           
           workers: self.workers
                .iter()
                .map(|worker| WorkerSnapshot {
                    id: worker.id,
                    status: worker.status,
                    current_task: worker.current_task,
                    completed_task: worker.completed_task,
                })
                .collect(),
        });
    }

    pub fn find_skill(&self, name: String) -> Result<&Skill, BrokerError> {
        if let Some(skill) = self.skill_book.table.keys().find(|skill| skill.name == name) {
            Ok(skill)
        } else {
            Err(BrokerError::SkillError(format!("the skill named {} does not exist", name)))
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

    pub fn convert_request_to_task(&self, request: TaskRequest) -> Result<Task, BrokerError> {
        let skill_name = request.skill.clone();

        if let Ok(skill) = self.find_skill(skill_name) {
            Ok(
                Task {
                    id: Uuid::new_v4(),
                    expected_skill: skill.clone(),
                    params: request.params 
               }
            )
        } else {
            Err(
                BrokerError::SkillError(
                    format!("could not accept request: the skill {} is unknown to workers", request.skill)
                )
            )                
        }
    }

    /// Find the best target for the task. Based on a calculus :
    /// - 1) Worker is declared able to do the said task,
    /// - 2) Worker is idle,
    /// - 3) Worker is processing, and the channel is not full
    pub fn dispatch_task(&self, task: &Task) -> Result<&Worker, BrokerError> {
        let best_worker = self.workers
            .iter()
            .filter(|w| w.skills.contains(&task.expected_skill))
            .filter(|w| !matches!(w.status, WorkState::Offline))
            .min_by(|a, b| {
                let score_a = self.calculate_score(a);
                let score_b = self.calculate_score(b);

                score_a.total_cmp(&score_b)
            });

        match best_worker {
            None => Err(BrokerError::SkillError(
                    format!("task {} cannot be handled as no worker with the skill {:?} are running right now.", task.id, task.expected_skill)
                )
            ),
            Some(best_worker) => Ok(best_worker)
        }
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

    pub fn handle_command(&self, command: BrokerCommand) -> bool {
        match command {
            BrokerCommand::RegisterWorker { capabilities: _ } => {false},
            BrokerCommand::Shutdown => {true}
        }
    }
}

#[derive(Clone, Debug)]
pub struct BrokerHandle {
    pub command_tx: mpsc::Sender<BrokerCommand>,
    pub snapshot_rx: watch::Receiver<BrokerSnapshot>,
}

pub enum BrokerCommand {
    Shutdown,
    RegisterWorker {
        capabilities: Vec<String>,
    },
}

#[derive(Clone, Debug)]
pub struct BrokerSnapshot {
    pub workers: Vec<WorkerSnapshot>,
}

#[derive(Clone, Debug)]
pub struct WorkerSnapshot {
    pub id: Uuid,
    pub status: WorkState,
    pub current_task: Option<Uuid>,
    pub completed_task: usize,
}

// Broker : route chaque tâche entrante vers un worker (round-robin)
pub async fn broker_loop(mut broker: Broker) {

    loop {
        tokio::select! {
            // Commands from tui
            // 
            Some(command) = broker.command_rx.recv() => {
                if broker.handle_command(command) {
                    break;
                }
            }
            
            // Tâche entrante : on l'envoie au worker suivant (round-robin)
            // Should convert request or cancel it
            Some(task_request) = broker.request_channel.rx.recv() => {

                if let Ok(task) = broker.convert_request_to_task(task_request) {
                    // let n = task_tx_list.len();
                    // if n == 0 {
                    //     eprintln!("No worker available for this task.");
                    //     continue;
                    // }

                    // let idx = next_worker % n;
                    // next_worker += 1;

                    if let Ok(worker) = broker.dispatch_task(&task) {
                        if let Err(e) = worker.task_tx.send(task).await {
                            eprintln!("Failed sending task to worker #{}: {e}", worker.id);
                        }
                    } else {
                        // No worker error
                        ()
                    }

                } else {
                    // No skill error
                    ()
                }

            },

            // Événement de statut provenant d'un worker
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
            broker.task_book.insert(task_id, TaskState::Processing { worker_id });
            
        },
        WorkerEvent::TaskCompleted { task_id, worker_id } => {
            broker.update_worker_status(worker_id, WorkState::Idle, None)?;
            broker.task_book.insert(task_id, TaskState::Completed);
        },

        WorkerEvent::TaskFailed { task_id, worker_id, error, } => {
            broker.update_worker_status(worker_id, WorkState::Idle, None)?;
            broker.task_book.insert(task_id, TaskState::RetryPending { error });
        }
    }
    Ok(())
}

pub enum BrokerError {
    SkillError(String),
    WorkerError(String),
}
