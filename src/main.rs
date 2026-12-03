use std::time::Duration;
use tokio::sync::mpsc;
use uuid::Uuid;
use axum::Json;
use axum::extract::State;
use axum::routing::post;
use axum::{Router, http::StatusCode};
use tokio::net::TcpListener;

pub mod worker;
pub mod task;
pub mod tui;
pub mod state;

use state::AppState;
use worker::{WorkerEvent, worker_update};
use task::Task;

use crate::task::Method;

/// Boucle de traitement d'un worker : attend des tâches sur son receiver,
/// signale le début/la fin via le channel d'événements du broker.
async fn worker_loop(
    id: usize,
    mut rx: mpsc::Receiver<Task>,
    worker_tx: mpsc::Sender<WorkerEvent>,
) {
    while let Some(_task) = rx.recv().await {
        let task_id = Uuid::new_v4();

        if worker_tx
            .send(WorkerEvent::TaskStarted {
                task_id,
                worker_id: id,
            })
            .await
            .is_err()
        {
            break;
        }

        // TODO: real task
        tokio::time::sleep(Duration::from_millis(100)).await;

        if worker_tx
            .send(WorkerEvent::TaskCompleted {
                task_id,
                worker_id: id,
            })
            .await
            .is_err()
        {
            break;
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Handler -> Dispatch (tâches entrantes vers le broker)
    let (requests_tx, mut broker_request_rx) = mpsc::channel::<Task>(100);
    let requests_tx_test = requests_tx.clone();

    // Workers -> Dispatch (événements de statut vers le broker)
    let (worker_tx, mut broker_status_rx) = mpsc::channel::<WorkerEvent>(100);

    // Initialise l'état et crée X workers + leur receiver dédié
    let (mut state, worker_receivers) =
        AppState::initialize(requests_tx, worker_tx.clone(), 4, 10);

    let dispatcher_state = state.clone();

    // Spawn un worker par receiver, chacun avec son propre clone de worker_tx
    for (id, rx) in worker_receivers.into_iter().enumerate() {
        let worker_tx = worker_tx.clone();
        tokio::spawn(async move {
            worker_loop(id, rx, worker_tx).await;
        });
    }

    // Récupère l'émetteur (broker_tx) de chaque worker pour pouvoir lui envoyer des tâches
    let broker_channels: Vec<mpsc::Sender<Task>> = {
        let workers = state.workers.read().unwrap();
        workers.iter().map(|w| w.broker_tx.clone()).collect()
    };

    // Broker : route chaque tâche entrante vers un worker (round-robin)
    tokio::spawn(async move {
        let mut next_worker = 0usize;

        loop {
            tokio::select! {
                // Tâche entrante : on l'envoie au worker suivant (round-robin)
                Some(task) = broker_request_rx.recv() => {
                    let n = broker_channels.len();
                    if n == 0 {
                        eprintln!("Aucun worker disponible pour traiter la tâche");
                        continue;
                    }

                    let idx = next_worker % n;
                    next_worker += 1;

                    if let Err(e) = broker_channels[idx].send(task).await {
                        eprintln!("Échec d'envoi de la tâche au worker #{idx}: {e}");
                    }
                },

                // Événement de statut provenant d'un worker
                Some(event) = broker_status_rx.recv() => {
                    if let Err(e) = worker_update(event, &dispatcher_state) {
                        eprintln!("{e}");
                    }
                }
            }
        }
    });

    // Génère 100 tâches de test
    tokio::spawn(async move {
        for i in 0..100 {
            let task = match i % 3 {
                0 => Task::new_empty_params(Method::AnalyzeText),
                1 => Task::new_empty_params(Method::ProcessImage),
                _ => Task::new_empty_params(Method::GenerateReport),
            };

            if let Err(e) = requests_tx_test.send(task).await {
                eprintln!("Failed to send task: {e}");
                break;
            }
        }
    });

    let router = Router::new()
        .route("/task", post(task_dispatch))
        .with_state(state.clone());

    let address = "127.0.0.1:3000";
    let listener = TcpListener::bind(address).await?;
    println!("Server available at: {address}");

    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router).await {
            eprintln!("Axum error: {e}");
        }
    });

    ratatui::run(|terminal| state.run(terminal))?;

    Ok(())
}

async fn task_dispatch(
    State(state): State<AppState>,
    Json(payload): Json<Task>
) -> Result<(), StatusCode> {
    state.dispatch_tx.send(payload).await.map_err(|_| { StatusCode::INTERNAL_SERVER_ERROR })?;

    Ok(())
}
