pub mod worker;
pub mod broker;
pub mod task;
pub mod tui;
pub mod state;
pub mod tests;
pub mod router;
pub mod registry;

use std::sync::Arc;

use state::AppState;
use task::Task;


use crate::registry::{HandlerRegistry, analyze_text_handler, generate_report_handler, process_image_handler};
use crate::broker::{Broker, Channel};
use crate::task::{TaskBook};
use crate::worker::worker_loop;
use crate::broker::broker_loop;
use crate::router::router;
use crate::tests::run_api_tests;


#[tokio::main]
async fn main() -> anyhow::Result<()> {

    // Setup a registery manually here later -> runtime change possible
    let mut registry = HandlerRegistry::default();
    registry.register("analyze_text", analyze_text_handler);
    registry.register("process_image", process_image_handler);
    registry.register("generate_report", generate_report_handler);
    let registry = Arc::new(registry);

    // Create a broker with an empty task book and the main channels
    // Worker - Broker channels are stored in AppState
    let broker = Broker {
        request_channel: Channel::new(100), 
        event_channel: Channel::new(100),
        task_book: TaskBook::default(), 
    };

    // Initialize state and create X workers and their receiver<Task>
    let requests_tx_state = broker.request_channel.tx.clone();
    let worker_tx_state = broker.event_channel.tx.clone();

    let (mut state, worker_receivers) =
        AppState::initialize(requests_tx_state, worker_tx_state, 4, 20);

    // Workers loop : one per receiver with its own clone of worker_tx to send events
    for (id, rx) in worker_receivers.into_iter().enumerate() {
        let worker_tx = broker.event_channel.tx.clone();
        let registry = Arc::clone(&registry);
        tokio::spawn(async move {
            worker_loop(id, rx, worker_tx, registry).await;
        });
    }

    // Broker loop, access worker channels from the state
    let broker_state = state.clone();
    tokio::spawn(async move {
        broker_loop(broker, &broker_state).await
    });


    // Router to receive tasks - lets call them requests later maybe
    let state_router = state.clone();
    tokio::spawn(async move {
        router("127.0.0.1:3000", state_router).await
    });

    // Run X tests via api /task post
    tokio::spawn(async move {
        run_api_tests(100);
    });

    // Ratatui interface for visualizing
    ratatui::run(|terminal| state.run(terminal))?;

    Ok(())
}
