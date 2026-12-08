pub mod worker;
pub mod broker;
pub mod task;
pub mod tui;
pub mod tests;
pub mod router;
pub mod registry;

use task::Task;
use tokio::sync::{mpsc, watch};
use crate::registry::{HandlerRegistry, analyze_text_handler, generate_report_handler, process_image_handler};
use crate::broker::{Broker, BrokerHandle, BrokerSnapshot, Channel};
use crate::task::{TaskBook};
use crate::worker::{Skill, SkillBook, worker_loop};
use crate::broker::broker_loop;
use crate::router::router;
use crate::tests::run_api_tests;


#[tokio::main]
async fn main() -> anyhow::Result<()> {

    // Create a broker with an empty task book and the main channels
    // Worker - Broker channels are stored in AppState

    let (command_tx, command_rx) = mpsc::channel(100);
    let initial_snapshot = BrokerSnapshot {
        workers: Vec::new(),
    };
    let (snapshot_tx, snapshot_rx) = watch::channel(initial_snapshot);

    let mut broker = Broker {
        command_rx,
        snapshot_tx,
        request_channel: Channel::new(100), 
        event_channel: Channel::new(100),
        task_book: TaskBook::default(),
        skill_book: SkillBook::new(),
        workers: Vec::new(),
        exit: false,
    };

    broker.publish_snapshot();

    let broker_handle = BrokerHandle {
        command_tx,
        snapshot_rx,
    };

    // Worker creation
    let (worker_id, worker_rx, event_tx) = broker.register_worker(vec![
        Skill::register_new("analyze_text".to_string(), &broker.skill_book)?,
        Skill::register_new("process_image".to_string(), &broker.skill_book)?,
        Skill::register_new("generate_report".to_string(), &broker.skill_book)?,
    ]);
    // 
    // Router to receive tasks - lets call them requests later maybe
    let broker_request_tx = broker.request_channel.tx.clone();
    tokio::spawn(async move {
        router("127.0.0.1:3000", broker_request_tx).await
    });

    // each worker register its own capacities
    // can be selected via tui but now we do it manually
    let mut handler_registry = HandlerRegistry::default();
    handler_registry.register("analyze_text", analyze_text_handler);
    handler_registry.register("process_image", process_image_handler);
    handler_registry.register("generate_report", generate_report_handler);

    tokio::spawn(async move {
        worker_loop(worker_id, worker_rx, event_tx, handler_registry).await
    });

    // Broker loop, access worker channels from the state
    tokio::spawn(async move {
        broker_loop(broker).await
    });

    // Run X tests via api /task post
    tokio::spawn(async move {
        run_api_tests(100);
    });

    // Ratatui interface for visualizing
    ratatui::run(|terminal| broker_handle.run(terminal))?;

    Ok(())
}
