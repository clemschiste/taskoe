pub mod worker;
pub mod broker;
pub mod task;
pub mod tui;
pub mod state;
pub mod tests;
pub mod router;
pub mod registry;

use state::{AppState, Channel};
use task::Task;


use crate::registry::HandlerRegistry;
use crate::state::Broker;
use crate::task::{analyze_text, process_image, generate_report};
use crate::worker::worker_loop;
use crate::broker::broker_loop;
use crate::router::router;
use crate::tests::run_tests;


#[tokio::main]
async fn main() -> anyhow::Result<()> {

    // Setup a registery manually here
    let mut registry = HandlerRegistry::default();
    registry.register("analyze_text", analyze_text);
    registry.register("process_image", process_image);
    registry.register("generate_report", generate_report);

    let broker = Broker {
        request_channel: Channel::new(100), 
        worker_event_channel: Channel::new(100), 
    };

    // Initialize state and create X workers and their receiver<Task>
    let requests_tx_state = broker.request_channel.tx.clone();
    let worker_tx_state = broker.worker_event_channel.tx.clone();

    let (mut state, worker_receivers) =
        AppState::initialize(requests_tx_state, worker_tx_state, 4, 20, registry);

    // Workers loop : one per receiver with its own clone of worker_tx to send events
    for (id, rx) in worker_receivers.into_iter().enumerate() {
        let worker_state = state.clone();
        let worker_tx = broker.worker_event_channel.tx.clone();
        tokio::spawn(async move {
            worker_loop(id, rx, worker_tx, &worker_state.registry).await;
        });
    }

    // Broker loop, access worker channels from the state
    let broker_state = state.clone();
    tokio::spawn(async move {
        broker_loop(broker.request_channel.rx, broker.worker_event_channel.rx, &broker_state).await
    });

    // Run X tests -- De be deleted later
    let requests_tx_test = broker.request_channel.tx.clone();
    tokio::spawn(async move {
        run_tests(100, requests_tx_test);
    });

    // Router to receive tasks - lets call them requests later maybe
    let state_router = state.clone();
    tokio::spawn(async move {
        router("127.0.0.1:3000", state_router).await
    });

    // Ratatui interface for visualizing
    ratatui::run(|terminal| state.run(terminal))?;

    Ok(())
}
