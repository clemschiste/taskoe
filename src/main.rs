pub mod worker;
pub mod broker;
pub mod task;
pub mod tui;
pub mod tests;
pub mod router;

use std::sync::{Arc, atomic::AtomicBool};

use tokio::sync::{mpsc, watch};
use crate::worker::registry::*;
use crate::broker::skill_book::SkillBook;
use crate::broker::task_book::TaskBook;
use crate::broker::thread::broker_loop;
use crate::broker::model::Broker;
use crate::broker::channels::*; // usefull?
use crate::worker::thread::worker_loop;
use crate::worker::skills::Skill;
use crate::router::router;
use crate::tests::run_api_tests;


#[tokio::main]
async fn main() -> anyhow::Result<()> {

    // Create a broker with an empty task book and the main channels
    // Worker - Broker channels are stored in AppState

    let (command_tx, command_rx) = mpsc::channel(100);

    // Shared between tui and broker (essentially for the /shutdown route to impact also the tui)
    let shutdown_flag = Arc::new(AtomicBool::new(false));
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
        skill_book: SkillBook::default(),
        workers: Vec::new(),
        exit: false,
        shutdown_flag: shutdown_flag.clone(),
    };

    broker.publish_snapshot();

    let broker_handle = BrokerHandle {
        command_tx,
        snapshot_rx,
        shutdown_flag: shutdown_flag.clone(),
    };

    // Worker creation
    let (worker_id, worker_rx, event_tx) = broker.register_worker(vec![
        Skill::new("analyze_text".to_string())?,
        Skill::new("process_image".to_string())?,
        Skill::new("generate_report".to_string())?,
    ]);
    // 
    // Router to receive tasks - lets call them requests later maybe
    let broker_request_tx = broker.request_channel.tx.clone();
    let commands_request_tx = broker_handle.command_tx.clone();
    tokio::spawn(async move {
        router("127.0.0.1:3000", broker_request_tx, commands_request_tx).await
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
