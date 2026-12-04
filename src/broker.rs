use tokio::sync::mpsc;

use crate::{state::AppState, task::Task, worker::{WorkerEvent, worker_update}};

// Broker : route chaque tâche entrante vers un worker (round-robin)
pub async fn broker_loop(
  mut rx_tasks: mpsc::Receiver<Task>, // Request later
  mut rx_events: mpsc::Receiver<WorkerEvent>,
  state: &AppState,
) {
    // Récupère l'émetteur (broker_tx) de chaque worker pour pouvoir lui envoyer des tâches
    let channels: Vec<mpsc::Sender<Task>> = {
        let workers = state.workers.read().unwrap();
        workers.iter().map(|w| w.broker_tx.clone()).collect()
    };

    let mut next_worker = 0usize;

    loop {
        tokio::select! {
            // Tâche entrante : on l'envoie au worker suivant (round-robin)
            Some(task) = rx_tasks.recv() => {
                let n = channels.len();
                if n == 0 {
                    eprintln!("Aucun worker disponible pour traiter la tâche");
                    continue;
                }

                let idx = next_worker % n;
                next_worker += 1;

                if let Err(e) = channels[idx].send(task).await {
                    eprintln!("Échec d'envoi de la tâche au worker #{idx}: {e}");
                }
            },

            // Événement de statut provenant d'un worker
            Some(event) = rx_events.recv() => {
                if let Err(e) = worker_update(event, state) {
                    eprintln!("{e}");
                }
            }
        }
    }
}
