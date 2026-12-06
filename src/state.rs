use super::Task;
use crate::registry::HandlerRegistry;
use crate::worker::*;
use std::sync::{Arc, RwLock};
use tokio::sync::mpsc;

#[derive(Clone, Debug)]
pub struct AppState {
    pub dispatch_tx: mpsc::Sender<Task>,
    pub worker_tx: mpsc::Sender<WorkerEvent>,
    pub workers: Arc<RwLock<Vec<Worker>>>,
    pub registry: HandlerRegistry,
    pub exit: bool,
}

impl AppState {
    pub fn initialize(
        dispatch_tx: mpsc::Sender<Task>,
        worker_tx: mpsc::Sender<WorkerEvent>,
        team_size: usize,
        channel_size: usize,
        registry: HandlerRegistry,
    ) -> (AppState, Vec<mpsc::Receiver<Task>>) {
        let (workers, receivers) = Worker::initialize(team_size, channel_size);

        let state = AppState {
            dispatch_tx,
            worker_tx,
            workers: Arc::new(RwLock::new(workers)),
            registry,
            exit: false,
        };

        (state, receivers)
    }
}
