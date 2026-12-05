use super::Task;
use crate::registry::HandlerRegistry;
use crate::worker::*;
use std::sync::{Arc, RwLock};
use tokio::sync::mpsc;
use tokio::sync::mpsc::{Receiver, Sender};

#[derive(Clone, Debug)]
pub struct AppState {
    pub dispatch_tx: mpsc::Sender<Task>,
    pub worker_tx: mpsc::Sender<WorkerEvent>,
    pub workers: Arc<RwLock<Vec<Worker>>>,
    pub registry: HandlerRegistry,
    pub exit: bool,
}

pub struct Broker {
    pub request_channel: Channel<Task>,
    pub worker_event_channel: Channel<WorkerEvent>,
}

pub struct Channel<T> {
    pub tx: Sender<T>,
    pub rx: Receiver<T>,
}

impl<T> Channel<T> {
    /// Create a new channel struct with a buffer
    pub fn new(buffer: usize) -> Self {
        let (tx, rx) = mpsc::channel::<T>(buffer);
        Self { tx, rx }
    }

    /// Create channel struct from mpsc tuple
    pub fn from_tuple((tx, rx): (Sender<T>, Receiver<T>)) -> Self {
        Self { tx, rx }
    }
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
