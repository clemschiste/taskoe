use serde::{Deserialize, Serialize};
use serde_json::Value;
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
                result: None,
            },
        );
    }

    /// Updates the state of an existing task and refreshes its modification timestamp.
    pub fn update_state(
        &mut self,
        task_id: &Uuid,
        new_state: TaskState,
        result: Option<Value>,
    ) -> Option<()> {
        let entry = self.table.get_mut(task_id)?;
        entry.state = new_state;
        entry.updated_at = SystemTime::now();
        entry.result = result;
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
    pub result: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TaskState {
    Queued,
    Processing { worker_id: Uuid },
    Completed,
    RetryPending { error: String },
    Failed { error: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;
    use std::time::Duration;

    #[test]
    fn task_book_insert_creates_entry_with_correct_state_and_timestamps() {
        let mut book = TaskBook::new();
        let task_id = Uuid::new_v4();

        book.insert(task_id, TaskState::Queued, "analyze_text".to_string());

        let entry = book.get(&task_id).unwrap();
        assert_eq!(entry.state, TaskState::Queued);
        assert_eq!(entry.skill_name, "analyze_text");
        assert_eq!(entry.created_at, entry.updated_at);
    }

    #[test]
    fn task_book_update_state_changes_state_and_refreshes_timestamp() {
        let mut book = TaskBook::new();
        let task_id = Uuid::new_v4();
        book.insert(task_id, TaskState::Queued, "analyze_text".to_string());

        let created_at = book.get(&task_id).unwrap().created_at;

        sleep(Duration::from_millis(5));
        book.update_state(&task_id, TaskState::Completed, None).unwrap();

        let entry = book.get(&task_id).unwrap();
        assert_eq!(entry.state, TaskState::Completed);
        assert!(entry.updated_at >= created_at);
    }

    #[test]
    fn task_book_update_state_nonexistent_task_returns_none() {
        let mut book = TaskBook::new();
        let task_id = Uuid::new_v4();

        assert!(book.update_state(&task_id, TaskState::Completed, None).is_none());
    }

    #[test]
    fn task_book_count_by_state_counts_correctly() {
        let mut book = TaskBook::new();
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();
        let id3 = Uuid::new_v4();

        book.insert(id1, TaskState::Queued, "skill1".to_string());
        book.insert(id2, TaskState::Completed, "skill2".to_string());
        book.insert(id3, TaskState::Completed, "skill3".to_string());

        assert_eq!(book.count_by_state(&TaskStateLabel::Queued), 1);
        assert_eq!(book.count_by_state(&TaskStateLabel::Completed), 2);
        assert_eq!(book.count_by_state(&TaskStateLabel::Processing), 0);
        assert_eq!(book.count_by_state(&TaskStateLabel::Failed), 0);
    }

    #[test]
    fn task_state_label_mapping_is_correct() {
        assert_eq!(TaskState::Queued.label(), TaskStateLabel::Queued);
        assert_eq!(
            TaskState::Processing {
                worker_id: Uuid::new_v4()
            }
            .label(),
            TaskStateLabel::Processing
        );
        assert_eq!(TaskState::Completed.label(), TaskStateLabel::Completed);
        assert_eq!(
            TaskState::RetryPending {
                error: "err".to_string()
            }
            .label(),
            TaskStateLabel::RetryPending
        );
        assert_eq!(
            TaskState::Failed {
                error: "err".to_string()
            }
            .label(),
            TaskStateLabel::Failed
        );
    }

    #[test]
    fn task_state_as_str_returns_correct_strings() {
        assert_eq!(TaskState::Queued.as_str(), "QUEUED");
        assert_eq!(
            TaskState::Processing {
                worker_id: Uuid::new_v4()
            }
            .as_str(),
            "PROCESSING"
        );
        assert_eq!(TaskState::Completed.as_str(), "COMPLETED");
        assert_eq!(
            TaskState::RetryPending {
                error: "err".to_string()
            }
            .as_str(),
            "RETRY"
        );
        assert_eq!(
            TaskState::Failed {
                error: "err".to_string()
            }
            .as_str(),
            "FAILED"
        );
    }

    #[test]
    fn task_state_color_returns_correct_colors() {
        assert_eq!(TaskState::Queued.color(), ratatui::style::Color::DarkGray);
        assert_eq!(
            TaskState::Processing {
                worker_id: Uuid::new_v4()
            }
            .color(),
            ratatui::style::Color::Yellow
        );
        assert_eq!(TaskState::Completed.color(), ratatui::style::Color::Green);
        assert_eq!(
            TaskState::RetryPending {
                error: "err".to_string()
            }
            .color(),
            ratatui::style::Color::Magenta
        );
        assert_eq!(
            TaskState::Failed {
                error: "err".to_string()
            }
            .color(),
            ratatui::style::Color::Red
        );
    }
}
