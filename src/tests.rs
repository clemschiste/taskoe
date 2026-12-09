use crate::{router::TaskRequestRaw};

pub fn run_api_tests(n: usize) {
  tokio::spawn(async move {

    let client = reqwest::Client::new();

        for i in 0..n {
            let task = match i % 3 {
                0 => TaskRequestRaw::new_empty_params("analyze_text".to_string()),
                1 => TaskRequestRaw::new_empty_params("process_image".to_string()),
                _ => TaskRequestRaw::new_empty_params("generate_report".to_string()),
            };

            let task_json = serde_json::to_value(&task)
                .expect("cannnot serialize task into json");

            if let Err(e) = client
                .post("http://127.0.0.1:3000/task")
                .json(&task_json)
                .send()
                .await {
                    eprintln!("Failed to send task: {e}");
                    break;
            }
        }
    });
}
