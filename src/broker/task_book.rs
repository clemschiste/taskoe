use std::collections::HashMap;
use std::time::SystemTime;
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct TaskBook {
    pub table: HashMap<Uuid, TaskEntry>,
}

impl TaskBook {
    pub fn new() -> TaskBook {
        let table: HashMap<Uuid, TaskEntry> = HashMap::new();
        TaskBook { table }
    }

    /// Inserts a new task with its initial state, skill name, and creation timestamp.
    pub fn insert(&mut self, task_id: Uuid, task_state: TaskState, skill_name: String) {
        let now = SystemTime::now();
        self.table.insert(
            task_id,
            TaskEntry {
                state: task_state,
                skill_name,
                created_at: now,
                updated_at: now,
            },
        );
    }

    /// Updates the state of an existing task and refreshes its modification timestamp.
    pub fn update_state(&mut self, task_id: &Uuid, new_state: TaskState) -> Option<()> {
        let entry = self.table.get_mut(task_id)?;
        entry.state = new_state;
        entry.updated_at = SystemTime::now();
        Some(())
    }

    pub fn get(&self, task_id: &Uuid) -> Option<&TaskEntry> {
        self.table.get(task_id)
    }

    /// Number of tasks per state.
    pub fn count_by_state(&self, state: &TaskStateLabel) -> usize {
        self.table
            .values()
            .filter(|e| e.state.label() == *state)
            .count()
    }
}

#[derive(Debug, Clone)]
pub struct TaskEntry {
    pub state: TaskState,
    pub skill_name: String,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
}

#[derive(Debug, Clone)]
pub enum TaskState {
    Queued,
    Processing { worker_id: Uuid },
    Completed,
    RetryPending { error: String },
    Failed { error: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStateLabel {
    Queued,
    Processing,
    Completed,
    RetryPending,
    Failed,
}

impl TaskState {
    pub fn label(&self) -> TaskStateLabel {
        match self {
            TaskState::Queued => TaskStateLabel::Queued,
            TaskState::Processing { .. } => TaskStateLabel::Processing,
            TaskState::Completed => TaskStateLabel::Completed,
            TaskState::RetryPending { .. } => TaskStateLabel::RetryPending,
            TaskState::Failed { .. } => TaskStateLabel::Failed,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self.label() {
            TaskStateLabel::Queued => "QUEUED",
            TaskStateLabel::Processing => "PROCESSING",
            TaskStateLabel::Completed => "COMPLETED",
            TaskStateLabel::RetryPending => "RETRY",
            TaskStateLabel::Failed => "FAILED",
        }
    }

    pub fn color(&self) -> ratatui::style::Color {
        match self.label() {
            TaskStateLabel::Queued => ratatui::style::Color::DarkGray,
            TaskStateLabel::Processing => ratatui::style::Color::Yellow,
            TaskStateLabel::Completed => ratatui::style::Color::Green,
            TaskStateLabel::RetryPending => ratatui::style::Color::Magenta,
            TaskStateLabel::Failed => ratatui::style::Color::Red,
        }
    }
}
