use tokio::sync::mpsc;
use crate::task::{Method, Task};

pub fn run_tests(n: usize, request_tx: mpsc::Sender<Task>) {
  tokio::spawn(async move {
        for i in 0..n {
            let task = match i % 3 {
                0 => Task::new_empty_params(Method::AnalyzeText),
                1 => Task::new_empty_params(Method::ProcessImage),
                _ => Task::new_empty_params(Method::GenerateReport),
            };

            if let Err(e) = request_tx.send(task).await {
                eprintln!("Failed to send task: {e}");
                break;
            }
        }
    });
}
