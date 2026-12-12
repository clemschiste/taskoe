use std::io;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, MouseButton, MouseEventKind};
use crossterm::execute;

use ratatui::{
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState},
    Frame, Terminal,
};

use crate::broker::channels::{BrokerHandle, BrokerSnapshot, TaskSnapshot};
use crate::broker::task_book::TaskStateLabel;
use crate::worker::thread::WorkState;

const MAX_RECENT_TASKS: usize = 12;

/// Which panel currently receives keyboard navigation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Focus {
    Workers,
    Tasks,
}

/// State of the TUI app (selection, focus, search, scroll).
struct App {
    selected_worker: Option<usize>,
    selected_task: Option<usize>,
    focus: Focus,
    search_input: String,
    search_mode: bool,
}

impl App {
    fn new() -> Self {
        Self {
            selected_worker: None,
            selected_task: None,
            focus: Focus::Workers,
            search_input: String::new(),
            search_mode: false,
        }
    }

    /// Indices of workers matching the search filter (matched by short id prefix).
    fn filtered_worker_indices(&self, snapshot: &BrokerSnapshot) -> Vec<usize> {
        snapshot
            .workers
            .iter()
            .enumerate()
            .filter(|(_, w)| self.matches_search(&w.id.to_string()))
            .map(|(i, _)| i)
            .collect()
    }

    /// Indices of recent tasks (sorted by updated_at desc) matching the filter.
    fn filtered_task_indices(&self, snapshot: &BrokerSnapshot) -> Vec<usize> {
        let mut tasks: Vec<(usize, &TaskSnapshot)> = snapshot
            .tasks
            .iter()
            .enumerate()
            .filter(|(_, t)| self.matches_search(&t.id.to_string()))
            .collect();
        tasks.sort_by_key(|a| std::cmp::Reverse(a.1.updated_at));
        tasks.into_iter().map(|(i, _)| i).collect()
    }

    fn matches_search(&self, id: &str) -> bool {
        if self.search_input.is_empty() || !self.search_mode {
            return true;
        }
        let short = &id[..id.len().min(8)];
        short.starts_with(&self.search_input) || id.starts_with(&self.search_input)
    }

    fn selected_worker_id(&self, snapshot: &BrokerSnapshot) -> Option<uuid::Uuid> {
        let indices = self.filtered_worker_indices(snapshot);
        self.selected_worker
            .and_then(|idx| indices.get(idx))
            .copied()
            .map(|i| snapshot.workers[i].id)
    }

    fn selected_task_id(&self, snapshot: &BrokerSnapshot) -> Option<uuid::Uuid> {
        let indices = self.filtered_task_indices(snapshot);
        self.selected_task
            .and_then(|idx| indices.get(idx))
            .copied()
            .map(|i| snapshot.tasks[i].id)
    }

    fn next_worker(&mut self, snapshot: &BrokerSnapshot) {
        let indices = self.filtered_worker_indices(snapshot);
        if indices.is_empty() {
            return;
        }
        let current = self.selected_worker.unwrap_or(0);
        let next = (current + 1) % indices.len();
        self.selected_worker = Some(next);
    }

    fn prev_worker(&mut self, snapshot: &BrokerSnapshot) {
        let indices = self.filtered_worker_indices(snapshot);
        if indices.is_empty() {
            return;
        }
        let current = self.selected_worker.unwrap_or(0);
        let prev = if current == 0 {
            indices.len() - 1
        } else {
            current - 1
        };
        self.selected_worker = Some(prev);
    }

    fn next_task(&mut self, snapshot: &BrokerSnapshot) {
        let indices = self.filtered_task_indices(snapshot);
        if indices.is_empty() {
            return;
        }
        let current = self.selected_task.unwrap_or(0);
        let next = (current + 1) % indices.len();
        self.selected_task = Some(next);
    }

    fn prev_task(&mut self, snapshot: &BrokerSnapshot) {
        let indices = self.filtered_task_indices(snapshot);
        if indices.is_empty() {
            return;
        }
        let current = self.selected_task.unwrap_or(0);
        let prev = if current == 0 {
            indices.len() - 1
        } else {
            current - 1
        };
        self.selected_task = Some(prev);
    }

    fn toggle_focus(&mut self) {
        self.focus = match self.focus {
            Focus::Workers => Focus::Tasks,
            Focus::Tasks => Focus::Workers,
        };
    }

    fn worker_status_style(status: &WorkState) -> Style {
        match status {
            WorkState::Idle => Style::default().fg(Color::Green),
            WorkState::Processing => Style::default().fg(Color::Yellow),
            WorkState::Offline => Style::default().fg(Color::Red),
        }
    }

    fn render_header(&self, f: &mut Frame, area: Rect, snapshot: &BrokerSnapshot) {
        let queued = snapshot
            .tasks
            .iter()
            .filter(|t| t.state == TaskStateLabel::Queued)
            .count();
        let processing = snapshot
            .tasks
            .iter()
            .filter(|t| t.state == TaskStateLabel::Processing)
            .count();
        let completed = snapshot
            .tasks
            .iter()
            .filter(|t| t.state == TaskStateLabel::Completed)
            .count();
        let failed = snapshot
            .tasks
            .iter()
            .filter(|t| t.state == TaskStateLabel::Failed)
            .count();

        let title = Line::from(vec![
            Span::styled("TASKOE ", Style::default().fg(Color::Cyan).bold()),
            Span::styled("Dashboard  ", Style::default().fg(Color::DarkGray)),
            Span::styled("LIVE", Style::default().fg(Color::Green).bold()),
        ]);

        let counters = Line::from(vec![
            Span::styled(
                format!(" workers: {} ", snapshot.workers.len()),
                Style::default().fg(Color::White),
            ),
            Span::styled(
                format!(" queued: {} ", queued),
                Style::default().fg(Color::DarkGray),
            ),
            Span::styled(
                format!(" processing: {} ", processing),
                Style::default().fg(Color::Yellow),
            ),
            Span::styled(
                format!(" completed: {} ", completed),
                Style::default().fg(Color::Green),
            ),
            Span::styled(
                format!(" failed: {} ", failed),
                Style::default().fg(Color::Red),
            ),
        ]);

        let block = Block::default()
            .borders(Borders::ALL)
            .title(title)
            .border_style(Style::default().fg(Color::DarkGray));
        let inner_area = block.inner(area);
        f.render_widget(block, area);

        let inner = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(1), Constraint::Length(1)])
            .split(inner_area);

        let counters_para = Paragraph::new(counters);
        f.render_widget(counters_para, inner[0]);

        let help = Line::from(vec![
            Span::styled("q: quit   ", Style::default().fg(Color::DarkGray)),
            Span::styled("/: search  ", Style::default().fg(Color::DarkGray)),
            Span::styled("arrows: nav  ", Style::default().fg(Color::DarkGray)),
            Span::styled("tab: focus  ", Style::default().fg(Color::DarkGray)),
            Span::styled("enter: details ", Style::default().fg(Color::DarkGray)),
        ]);
        let help_para = Paragraph::new(help);
        f.render_widget(help_para, inner[1]);
    }

    fn render_workers(&self, f: &mut Frame, area: Rect, snapshot: &BrokerSnapshot) {
        let indices = self.filtered_worker_indices(snapshot);

        let header = Row::new(vec![
            Cell::from("ID").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("STATUS").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("CURRENT TASK").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("TASKS").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("SKILLS").style(Style::default().fg(Color::DarkGray).bold()),
        ])
        .bottom_margin(0);

        let widths = [
            Constraint::Length(9),
            Constraint::Length(10),
            Constraint::Length(15),
            Constraint::Length(6),
            Constraint::Fill(1),
        ];

        let rows: Vec<Row> = indices
            .iter()
            .enumerate()
            .map(|(display_idx, &worker_idx)| {
                let worker = &snapshot.workers[worker_idx];
                let id = &worker.id.to_string();
                let short_id = &id[..8];
                let is_selected = self.selected_worker == Some(display_idx);

                let status_style = Self::worker_status_style(&worker.status);
                let status_text = match worker.status {
                    WorkState::Idle => "IDLE",
                    WorkState::Processing => "PROCESSING",
                    WorkState::Offline => "OFFLINE",
                };

                let task_text = match &worker.current_task {
                    Some(tid) => &tid.to_string()[..8],
                    None => "-",
                };

                let skills_text: String = worker
                    .skills
                    .iter()
                    .map(|s| s.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");

                let style = if is_selected {
                    Style::default().bg(Color::DarkGray).fg(Color::White)
                } else {
                    Style::default()
                };

                Row::new(vec![
                    Cell::from(short_id.to_string()).style(style.fg(Color::Cyan)),
                    Cell::from(status_text.to_string()).style(status_style),
                    Cell::from(task_text.to_string()).style(style.fg(Color::Green)),
                    Cell::from(worker.completed_task.to_string()).style(style),
                    Cell::from(skills_text).style(style),
                ])
            })
            .collect();

        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::from(Span::styled(
                format!(" WORKERS ({}) ", indices.len()),
                Style::default().fg(Color::Cyan).bold(),
            )))
            .border_style(if self.focus == Focus::Workers {
                Style::default().fg(Color::Cyan)
            } else {
                Style::default().fg(Color::DarkGray)
            });

        let table = Table::new(rows, widths)
            .header(header)
            .block(block)
            .row_highlight_style(Style::default().bg(Color::DarkGray).fg(Color::White))
            .highlight_symbol(">> ")
            .column_spacing(1);

        let mut table_state = TableState::default();
        if !indices.is_empty() {
            let sel = self.selected_worker.unwrap_or(0).min(indices.len() - 1);
            table_state.select(Some(sel));
        } else {
            table_state.select(None);
        }

        f.render_stateful_widget(table, area, &mut table_state);
    }

    /// Displays the full skills of the selected worker in a dedicated block.
    fn render_worker_details(&self, f: &mut Frame, area: Rect, snapshot: &BrokerSnapshot) {
        let Some(selected_id) = self.selected_worker_id(snapshot) else {
            return;
        };
        let worker = match snapshot.workers.iter().find(|w| w.id == selected_id) {
            Some(w) => w,
            None => return,
        };

        let skills: Vec<String> = worker.skills.iter().map(|s| s.name.clone()).collect();
        let skills_empty = skills.is_empty();
        let mut lines: Vec<Line> = vec![
            Line::from(Span::styled(
                format!("Worker {} skills", &worker.id.to_string()[..8]),
                Style::default().fg(Color::Magenta).bold(),
            )),
            Line::from(""),
        ];
        lines.extend(
            skills
                .into_iter()
                .map(|s| Line::from(Span::raw(format!("- {}", s)))),
        );
        if skills_empty {
            lines.push(Line::from(Span::styled(
                "(no skills)",
                Style::default().fg(Color::DarkGray),
            )));
        }

        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::from(Span::styled(
                " Selected worker details ",
                Style::default().fg(Color::Magenta).bold(),
            )))
            .border_style(Style::default().fg(Color::Magenta));

        let para = Paragraph::new(lines).block(block);
        f.render_widget(para, area);
    }

    fn render_tasks(&self, f: &mut Frame, area: Rect, snapshot: &BrokerSnapshot) {
        let indices = self.filtered_task_indices(snapshot);
        let limited: Vec<usize> = indices.into_iter().take(MAX_RECENT_TASKS).collect();

        let header = Row::new(vec![
            Cell::from("ID").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("SKILL").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("STATUS").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("WORKER").style(Style::default().fg(Color::DarkGray).bold()),
            Cell::from("TIME").style(Style::default().fg(Color::DarkGray).bold()),
        ])
        .bottom_margin(0);

        let widths = [
            Constraint::Length(9),
            Constraint::Length(13),
            Constraint::Length(11),
            Constraint::Length(10),
            Constraint::Fill(1),
        ];

        let rows: Vec<Row> = limited
            .iter()
            .enumerate()
            .map(|(display_idx, &task_idx)| {
                let task = &snapshot.tasks[task_idx];
                let id = &task.id.to_string();
                let short_id = &id[..8];
                let is_selected = self.selected_task == Some(display_idx);

                let worker_text = match task.worker_id {
                    Some(wid) => &wid.to_string()[..8],
                    None => "-",
                };

                let time_str = format_time(task.updated_at);

                let (status_text, status_color) = match task.state {
                    TaskStateLabel::Queued => ("QUEUED", Color::DarkGray),
                    TaskStateLabel::Processing => ("PROCESSING", Color::Yellow),
                    TaskStateLabel::Completed => ("COMPLETED", Color::Green),
                    TaskStateLabel::RetryPending => ("RETRY", Color::Magenta),
                    TaskStateLabel::Failed => ("FAILED", Color::Red),
                };

                let style = if is_selected {
                    Style::default().bg(Color::DarkGray).fg(Color::White)
                } else {
                    Style::default()
                };

                Row::new(vec![
                    Cell::from(short_id.to_string()).style(style.fg(Color::Cyan)),
                    Cell::from(task.skill_name.clone()).style(style),
                    Cell::from(status_text.to_string()).style(Style::default().fg(status_color)),
                    Cell::from(worker_text.to_string()).style(style),
                    Cell::from(time_str).style(style.fg(Color::DarkGray)),
                ])
            })
            .collect();

        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::from(Span::styled(
                format!(" RECENT TASKS (last {}) ", MAX_RECENT_TASKS),
                Style::default().fg(Color::Cyan).bold(),
            )))
            .border_style(if self.focus == Focus::Tasks {
                Style::default().fg(Color::Cyan)
            } else {
                Style::default().fg(Color::DarkGray)
            });

        let table = Table::new(rows, widths)
            .header(header)
            .block(block)
            .row_highlight_style(Style::default().bg(Color::DarkGray).fg(Color::White))
            .highlight_symbol(">> ")
            .column_spacing(1);

        let mut table_state = TableState::default();
        if !limited.is_empty() {
            let sel = self.selected_task.unwrap_or(0).min(limited.len() - 1);
            table_state.select(Some(sel));
        } else {
            table_state.select(None);
        }

        f.render_stateful_widget(table, area, &mut table_state);
    }

    /// Displays the full details of the selected task in a dedicated block (full UUID, timestamps, etc.).
    fn render_task_details(&self, f: &mut Frame, area: Rect, snapshot: &BrokerSnapshot) {
        let Some(selected_id) = self.selected_task_id(snapshot) else {
            return;
        };
        let task = match snapshot.tasks.iter().find(|t| t.id == selected_id) {
            Some(t) => t,
            None => return,
        };

        let worker_text = match task.worker_id {
            Some(wid) => wid.to_string(),
            None => "(none)".to_string(),
        };

        let created_str = format_time(task.created_at);
        let updated_str = format_time(task.updated_at);

        let (status_text, status_color) = match task.state {
            TaskStateLabel::Queued => ("QUEUED", Color::DarkGray),
            TaskStateLabel::Processing => ("PROCESSING", Color::Yellow),
            TaskStateLabel::Completed => ("COMPLETED", Color::Green),
            TaskStateLabel::RetryPending => ("RETRY", Color::Magenta),
            TaskStateLabel::Failed => ("FAILED", Color::Red),
        };

        let lines: Vec<Line> = vec![
            Line::from(Span::styled(
                format!("Task {}", task.id),
                Style::default().fg(Color::Magenta).bold(),
            )),
            Line::from(""),
            Line::from(vec![
                Span::styled("UUID:  ", Style::default().fg(Color::DarkGray).bold()),
                Span::raw(task.id.to_string()),
            ]),
            Line::from(vec![
                Span::styled("Skill: ", Style::default().fg(Color::DarkGray).bold()),
                Span::raw(&task.skill_name),
            ]),
            Line::from(vec![
                Span::styled("Status: ", Style::default().fg(Color::DarkGray).bold()),
                Span::styled(status_text, Style::default().fg(status_color).bold()),
            ]),
            Line::from(vec![
                Span::styled("Worker: ", Style::default().fg(Color::DarkGray).bold()),
                Span::raw(worker_text),
            ]),
            Line::from(vec![
                Span::styled("Created: ", Style::default().fg(Color::DarkGray).bold()),
                Span::raw(created_str),
            ]),
            Line::from(vec![
                Span::styled("Updated: ", Style::default().fg(Color::DarkGray).bold()),
                Span::raw(updated_str),
            ]),
        ];

        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::from(Span::styled(
                " Selected task details ",
                Style::default().fg(Color::Magenta).bold(),
            )))
            .border_style(Style::default().fg(Color::Magenta));

        let para = Paragraph::new(lines).block(block);
        f.render_widget(para, area);
    }

    fn render_search_bar(&self, f: &mut Frame, area: Rect) {
        let prompt = if self.search_mode {
            format!("Search by id: {}█", self.search_input)
        } else {
            "Search by id: (type / to search)".to_string()
        };

        let style = if self.search_mode {
            Style::default().fg(Color::Yellow).bg(Color::Black)
        } else {
            Style::default().fg(Color::DarkGray)
        };

        let para = Paragraph::new(Line::from(Span::styled(prompt, style))).block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::DarkGray)),
        );
        f.render_widget(para, area);
    }

    fn handle_key_event(&mut self, key_event: KeyEvent, snapshot: &BrokerSnapshot) -> bool {
        if self.search_mode {
            return self.handle_search_key(key_event);
        }

        match key_event.code {
            KeyCode::Char('q') => false,
            KeyCode::Char('/') => {
                self.search_mode = true;
                self.search_input.clear();
                true
            }
            KeyCode::Tab => {
                self.toggle_focus();
                true
            }
            KeyCode::Down | KeyCode::Char('j') => {
                match self.focus {
                    Focus::Workers => self.next_worker(snapshot),
                    Focus::Tasks => self.next_task(snapshot),
                }
                true
            }
            KeyCode::Up | KeyCode::Char('k') => {
                match self.focus {
                    Focus::Workers => self.prev_worker(snapshot),
                    Focus::Tasks => self.prev_task(snapshot),
                }
                true
            }
            KeyCode::Enter => {
                // The selected item details are displayed below the corresponding table.
                true
            }
            _ => true,
        }
    }

    fn handle_search_key(&mut self, key_event: KeyEvent) -> bool {
        match key_event.code {
            KeyCode::Enter => {
                self.search_mode = false;
                true
            }
            KeyCode::Esc => {
                self.search_mode = false;
                self.search_input.clear();
                true
            }
            KeyCode::Backspace => {
                self.search_input.pop();
                true
            }
            KeyCode::Char(c) => {
                self.search_input.push(c);
                true
            }
            _ => true,
        }
    }

    fn handle_mouse_click(&mut self, _column: u16, _row: u16, _snapshot: &BrokerSnapshot) {
        // Mouse click is best-effort; keyboard navigation remains the primary method.
        // Precise per-line selection would require knowing the exact layout geometry.
    }
}

impl BrokerHandle {
    pub fn run(self, terminal: &mut Terminal<impl ratatui::backend::Backend>) -> io::Result<()> {
        // Enable mouse capture (best-effort for hover/click in the future).
        let _ = execute!(std::io::stdout(), crossterm::event::EnableMouseCapture);

        let mut app = App::new();
        let mut running = true;

        while running {
            // The broker requested shutdown (via HTTP /shutdown or other): quit the TUI.
            if self.shutdown_flag.load(Ordering::Acquire) {
                break;
            }

            // Get a copy of the latest state published by the broker.
            let snapshot = self.snapshot_rx.borrow().clone();

            // Draw the dashboard.
            terminal
                .draw(|f| app.render(f, &snapshot))
                .map_err(|e| io::Error::other(e.to_string()))?;

            // Handle keyboard / mouse events.
            if event::poll(Duration::from_millis(100))? {
                match event::read()? {
                    Event::Key(key_event) if key_event.kind == KeyEventKind::Press => {
                        running = app.handle_key_event(key_event, &snapshot);
                    }
                    Event::Mouse(mouse_event) => {
                        if let MouseEventKind::Down(MouseButton::Left) = mouse_event.kind {
                            app.handle_mouse_click(mouse_event.column, mouse_event.row, &snapshot);
                        }
                    }
                    _ => {}
                }
            }
        }

        // Restore the terminal (disable mouse capture).
        let _ = execute!(std::io::stdout(), crossterm::event::DisableMouseCapture);

        Ok(())
    }
}

impl App {
    /// Render entry point: splits the screen and calls the sub-panels.
    fn render(&mut self, f: &mut Frame, snapshot: &BrokerSnapshot) {
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(5), // header
                Constraint::Min(0),    // body
                Constraint::Length(3), // search bar
            ])
            .split(f.area());

        self.render_header(f, chunks[0], snapshot);

        // Body: horizontal split workers (40%) / tasks (60%)
        let body_chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(40), Constraint::Percentage(60)])
            .split(chunks[1]);

        // Workers panel: table (70%) + skills detail (30%)
        let worker_chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(70), Constraint::Percentage(30)])
            .split(body_chunks[0]);

        self.render_workers(f, worker_chunks[0], snapshot);
        self.render_worker_details(f, worker_chunks[1], snapshot);

        // Tasks panel: table (70%) + task details (30%)
        let task_chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(70), Constraint::Percentage(30)])
            .split(body_chunks[1]);

        self.render_tasks(f, task_chunks[0], snapshot);
        self.render_task_details(f, task_chunks[1], snapshot);

        self.render_search_bar(f, chunks[2]);
    }
}

/// Format a SystemTime as HH:MM:SS (time of day).
fn format_time(t: SystemTime) -> String {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => {
            let total_secs = d.as_secs();
            let secs_in_day = total_secs % 86400;
            let h = secs_in_day / 3600;
            let m = (secs_in_day % 3600) / 60;
            let s = secs_in_day % 60;
            format!("{:02}:{:02}:{:02}", h, m, s)
        }
        Err(_) => "--:--:--".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::channels::{BrokerSnapshot, TaskSnapshot, WorkerSnapshot};
    use crate::broker::task_book::TaskStateLabel;
    use crate::worker::thread::WorkState;
    use std::time::{SystemTime, UNIX_EPOCH};
    use uuid::Uuid;

    fn make_worker_snapshot(id: Uuid, status: WorkState) -> WorkerSnapshot {
        WorkerSnapshot {
            id,
            status,
            current_task: None,
            completed_task: 0,
            skills: vec![],
        }
    }

    fn make_task_snapshot(
        id: Uuid,
        skill_name: &str,
        state: TaskStateLabel,
        updated_at: SystemTime,
    ) -> TaskSnapshot {
        TaskSnapshot {
            id,
            skill_name: skill_name.to_string(),
            state,
            worker_id: None,
            created_at: updated_at,
            updated_at,
        }
    }

    #[test]
    fn format_time_midnight() {
        let t = UNIX_EPOCH;
        assert_eq!(format_time(t), "00:00:00");
    }

    #[test]
    fn format_time_noon() {
        let t = UNIX_EPOCH + std::time::Duration::from_secs(12 * 3600);
        assert_eq!(format_time(t), "12:00:00");
    }

    #[test]
    fn format_time_arbitrary() {
        let t = UNIX_EPOCH + std::time::Duration::from_secs(14 * 3600 + 32 * 60 + 10);
        assert_eq!(format_time(t), "14:32:10");
    }

    #[test]
    fn format_time_wraps_after_24h() {
        let t = UNIX_EPOCH + std::time::Duration::from_secs(25 * 3600);
        assert_eq!(format_time(t), "01:00:00");
    }

    #[test]
    fn matches_search_empty_input_returns_true() {
        let app = App::new();
        assert!(app.matches_search("some-worker-id"));
    }

    #[test]
    fn matches_search_when_not_in_search_mode_returns_true() {
        let mut app = App::new();
        app.search_input = "abc".to_string();
        // search_mode is false by default
        assert!(app.matches_search("xyz"));
    }

    #[test]
    fn matches_search_prefix_matches_short_id() {
        let mut app = App::new();
        app.search_mode = true;
        app.search_input = "abc123".to_string();

        let id = "abc123def4567890";
        assert!(app.matches_search(id));
    }

    #[test]
    fn matches_search_full_id_matches_prefix() {
        let mut app = App::new();
        app.search_mode = true;
        app.search_input = "abc123def4567890".to_string();

        let id = "abc123def4567890";
        assert!(app.matches_search(id));
    }

    #[test]
    fn matches_search_no_match_returns_false() {
        let mut app = App::new();
        app.search_mode = true;
        app.search_input = "zzz".to_string();

        let id = "abc123def4567890";
        assert!(!app.matches_search(id));
    }

    #[test]
    fn filtered_worker_indices_returns_only_matching_workers() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();
        let id3 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![
                make_worker_snapshot(id1, WorkState::Idle),
                make_worker_snapshot(id2, WorkState::Processing),
                make_worker_snapshot(id3, WorkState::Offline),
            ],
            tasks: vec![],
        };

        let mut app = App::new();
        app.search_mode = true;
        app.search_input = id1.to_string()[..8].to_string();

        let indices = app.filtered_worker_indices(&snapshot);
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0], 0);
    }

    #[test]
    fn filtered_task_indices_sorted_by_updated_at_desc() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();
        let id3 = Uuid::new_v4();

        let t1 = UNIX_EPOCH + std::time::Duration::from_secs(100);
        let t2 = UNIX_EPOCH + std::time::Duration::from_secs(200);
        let t3 = UNIX_EPOCH + std::time::Duration::from_secs(300);

        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![
                make_task_snapshot(id1, "skill1", TaskStateLabel::Completed, t1),
                make_task_snapshot(id2, "skill2", TaskStateLabel::Completed, t2),
                make_task_snapshot(id3, "skill3", TaskStateLabel::Completed, t3),
            ],
        };

        let app = App::new();
        let indices = app.filtered_task_indices(&snapshot);

        assert_eq!(indices.len(), 3);
        // Most recent first: t3 (idx 2), t2 (idx 1), t1 (idx 0)
        assert_eq!(indices[0], 2);
        assert_eq!(indices[1], 1);
        assert_eq!(indices[2], 0);
    }

    #[test]
    fn filtered_task_indices_respects_search_filter() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![
                make_task_snapshot(id1, "skill1", TaskStateLabel::Completed, UNIX_EPOCH),
                make_task_snapshot(id2, "skill2", TaskStateLabel::Completed, UNIX_EPOCH),
            ],
        };

        let mut app = App::new();
        app.search_mode = true;
        app.search_input = id1.to_string()[..8].to_string();

        let indices = app.filtered_task_indices(&snapshot);
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0], 0);
    }

    #[test]
    fn selected_worker_id_returns_none_when_no_selection() {
        let app = App::new();
        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![],
        };
        assert!(app.selected_worker_id(&snapshot).is_none());
    }

    #[test]
    fn selected_task_id_returns_none_when_no_selection() {
        let app = App::new();
        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![],
        };
        assert!(app.selected_task_id(&snapshot).is_none());
    }

    #[test]
    fn next_worker_wraps_around() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![
                make_worker_snapshot(id1, WorkState::Idle),
                make_worker_snapshot(id2, WorkState::Idle),
            ],
            tasks: vec![],
        };

        let mut app = App::new();
        app.selected_worker = Some(0);
        app.next_worker(&snapshot);
        assert_eq!(app.selected_worker, Some(1));

        app.next_worker(&snapshot);
        assert_eq!(app.selected_worker, Some(0));
    }

    #[test]
    fn prev_worker_wraps_around() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![
                make_worker_snapshot(id1, WorkState::Idle),
                make_worker_snapshot(id2, WorkState::Idle),
            ],
            tasks: vec![],
        };

        let mut app = App::new();
        app.selected_worker = Some(0);
        app.prev_worker(&snapshot);
        assert_eq!(app.selected_worker, Some(1));

        app.prev_worker(&snapshot);
        assert_eq!(app.selected_worker, Some(0));
    }

    #[test]
    fn next_task_wraps_around() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![
                make_task_snapshot(id1, "skill1", TaskStateLabel::Completed, UNIX_EPOCH),
                make_task_snapshot(id2, "skill2", TaskStateLabel::Completed, UNIX_EPOCH),
            ],
        };

        let mut app = App::new();
        app.focus = Focus::Tasks;
        app.selected_task = Some(0);
        app.next_task(&snapshot);
        assert_eq!(app.selected_task, Some(1));

        app.next_task(&snapshot);
        assert_eq!(app.selected_task, Some(0));
    }

    #[test]
    fn prev_task_wraps_around() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![
                make_task_snapshot(id1, "skill1", TaskStateLabel::Completed, UNIX_EPOCH),
                make_task_snapshot(id2, "skill2", TaskStateLabel::Completed, UNIX_EPOCH),
            ],
        };

        let mut app = App::new();
        app.focus = Focus::Tasks;
        app.selected_task = Some(0);
        app.prev_task(&snapshot);
        assert_eq!(app.selected_task, Some(1));

        app.prev_task(&snapshot);
        assert_eq!(app.selected_task, Some(0));
    }

    #[test]
    fn toggle_focus_switches_between_workers_and_tasks() {
        let mut app = App::new();
        assert_eq!(app.focus, Focus::Workers);
        app.toggle_focus();
        assert_eq!(app.focus, Focus::Tasks);
        app.toggle_focus();
        assert_eq!(app.focus, Focus::Workers);
    }

    #[test]
    fn selected_task_id_returns_selected_task_uuid() {
        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();

        let snapshot = BrokerSnapshot {
            workers: vec![],
            tasks: vec![
                make_task_snapshot(id1, "skill1", TaskStateLabel::Completed, UNIX_EPOCH),
                make_task_snapshot(id2, "skill2", TaskStateLabel::Completed, UNIX_EPOCH),
            ],
        };

        let mut app = App::new();
        app.selected_task = Some(1);
        assert_eq!(app.selected_task_id(&snapshot), Some(id2));
    }
}
