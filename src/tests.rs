use tokio::sync::mpsc;
use crate::task::Task;

pub fn run_tests(n: usize, request_tx: mpsc::Sender<Task>) {
  tokio::spawn(async move {
        for i in 0..n {
            let task = match i % 3 {
                0 => Task::new_empty_params("analyze_text".to_string()),
                1 => Task::new_empty_params("process_image".to_string()),
                _ => Task::new_empty_params("generate_report".to_string()),
            };

            if let Err(e) = request_tx.send(task).await {
                eprintln!("Failed to send task: {e}");
                break;
            }
        }
    });
}
