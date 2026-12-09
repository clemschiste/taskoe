use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug)]
pub struct TaskBook {
    pub table: HashMap<Uuid, TaskState>,
}

impl TaskBook {
    pub fn new() -> TaskBook {
        let table: HashMap<Uuid, TaskState> = HashMap::new();
        TaskBook { table }
    }

    pub fn insert(&mut self, task_id: Uuid, task_state: TaskState) {
        self.table.insert(task_id, task_state);
    }

    pub fn get(&self, task_id: &Uuid) -> Option<&TaskState> {
        self.table.get(task_id)
    }
}

impl Default for TaskBook {
    fn default() -> Self {
        TaskBook::new()
    }
}

#[derive(Debug)]
pub enum TaskState {
    Queued,
    Processing { worker_id: Uuid },
    Completed,
    RetryPending { error: String },
    Failed { error: String },
}
