use tokio::sync::mpsc::{channel, Receiver, Sender};

use crate::{state::AppState, task::{Task, TaskBook}, worker::{WorkerEvent, worker_update}};

// Broker : route chaque tâche entrante vers un worker (round-robin)
pub async fn broker_loop(
    mut broker: Broker,
    state: &AppState,
) {
    // Récupère l'émetteur (broker_tx) de chaque worker pour pouvoir lui envoyer des tâches
    let channels: Vec<Sender<Task>> = {
        let workers = state.workers.read().unwrap();
        workers.iter().map(|w| w.broker_tx.clone()).collect()
    };

    let mut next_worker = 0usize;

    loop {
        tokio::select! {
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
                if let Err(e) = worker_update(event, state, &mut broker.task_book) {
                    eprintln!("{e}");
                }
            }
        }
    }
}

pub struct Broker {
    pub request_channel: Channel<Task>,
    pub event_channel: Channel<WorkerEvent>,
    pub task_book: TaskBook
}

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
