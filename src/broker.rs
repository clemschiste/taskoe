use tokio::sync::{mpsc::{self, Receiver, Sender, channel}, watch};
use uuid::Uuid;

use crate::{task::{Task, TaskBook}, worker::{WorkState, Worker, WorkerEvent}};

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
    pub request_channel: Channel<Task>,
    /// Channel for the receiving status of workers
    pub event_channel: Channel<WorkerEvent>,
    /// List of current tasks
    pub task_book: TaskBook,
    /// List of available workers
    pub workers: Vec<Worker>,
    /// Exit tui
    pub exit: bool,
}

impl Broker {
    fn generate_id(&self) -> Uuid {
        Uuid::new_v4()
    }
    pub fn register_worker(&mut self, skills: Vec<String>) -> (Uuid, Receiver<Task>, Sender<WorkerEvent>) {
        let id = self.generate_id();
        let task_channel = Channel::from_tuple(mpsc::channel::<Task>(100));

        let worker = Worker {
            id,
            task_tx: task_channel.tx,
            status: crate::worker::WorkState::Idle,
            skills,
            current_task: None,
            completed_task: 0,
        };
        self.workers.push(worker);

        (id, task_channel.rx, self.event_channel.tx.clone())
    }

    pub fn change_worker_status(&mut self, worker_id: Uuid, new_status: WorkState, opt_task_id: Option<Uuid>) -> anyhow::Result<()> {
        let worker = self.workers
            .iter_mut()
            .find(|w| w.id == worker_id)
            .ok_or_else(|| anyhow::anyhow!("worker #{worker_id} not found"))?;

        worker.status = new_status;
        worker.current_task = opt_task_id;
        if let WorkState::Idle = worker.status {worker.completed_task += 1};

        Ok(())
    }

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
    // Récupère l'émetteur (broker_tx) de chaque worker pour pouvoir lui envoyer des tâches
    let channels: Vec<Sender<Task>> = {
        broker
            .workers
            .iter()
            .map(|w| w.task_tx.clone()).collect()
    };

    let mut next_worker = 0usize;

    loop {
        tokio::select! {
            // Commands from tui
            Some(command) = broker.command_rx.recv() => {
                if broker.handle_command(command) {
                    break;
                }
            }
            
            // Tâche entrante : on l'envoie au worker suivant (round-robin)
            Some(task) = broker.request_channel.rx.recv() => {
                let n = channels.len();
                if n == 0 {
                    eprintln!("No worker available for this task.");
                    continue;
                }

                let idx = next_worker % n;
                next_worker += 1;

                if let Err(e) = channels[idx].send(task).await {
                    eprintln!("Failed sending task to worker #{idx}: {e}");
                }
            },

            // Événement de statut provenant d'un worker
            Some(event) = broker.event_channel.rx.recv() => {
                if let Err(e) = worker_update(event, &mut broker) {
                    eprintln!("{e}");
                }

                broker.publish_snapshot();
            }
        }
    }
}

// Access to Arc<RwLock<Vec<Worker>>> in state in order to update worker info
// This function is used by the broker only
pub fn worker_update(event: WorkerEvent, broker: &mut Broker) -> anyhow::Result<()> {
    match event {
        WorkerEvent::TaskStarted { task_id, worker_id } => {
            broker.change_worker_status(worker_id, WorkState::Processing, Some(task_id))?;
            
        },
        WorkerEvent::TaskCompleted { task_id: _, worker_id } => {
            broker.change_worker_status(worker_id, WorkState::Idle, None)?;
        },

        WorkerEvent::TaskFailed { task_id, worker_id, error, } => {
            broker.change_worker_status(worker_id, WorkState::Idle, None)?;
            broker.task_book.add(task_id, crate::task::TaskState::RetryPending { error });
        }
    }
    Ok(())
}
