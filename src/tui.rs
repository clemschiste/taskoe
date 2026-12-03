use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::Stylize,
    symbols::border,
    text::Line,
    widgets::{Block, Paragraph, Widget},
    DefaultTerminal, Frame,
};
use std::io;
use std::time::Duration;


use crate::{state::AppState, worker::WorkState};

impl AppState {
    pub fn run(&mut self, terminal: &mut DefaultTerminal) -> io::Result<()> {
        while !self.exit {
            terminal.draw(|frame| self.draw(frame))?;
            if event::poll(Duration::from_millis(100))? && let Event::Key(key_event) = event::read()? && key_event.kind == KeyEventKind::Press {
                self.handle_key_event(key_event);
            }
        }
        Ok(())
    }

    pub fn draw(&self, frame: &mut Frame) {
        frame.render_widget(self, frame.area());
    }

    fn handle_key_event(&mut self, key_event: KeyEvent) {
        match key_event.code {
            KeyCode::Char('q') => self.exit(),
            _ => {}
        }
    }

    fn exit(&mut self) {
        self.exit = true;
    }
}

impl Widget for &AppState {
    fn render(self, area: Rect, buf: &mut Buffer) {
        let title = Line::from(" Taskforge - Worker Monitor ").bold();

        let instructions = Line::from(vec![
            " Quit ".into(),
            "<Q>".blue().bold(),
        ]);

        let block = Block::bordered()
            .title(title.centered())
            .title_bottom(instructions.centered())
            .border_set(border::THICK);

        let workers = {
            let workers = self.workers.read().unwrap();
            workers.clone()
        }; // pour relacher le lock
            
        let mut lines = vec![
            Line::from(vec![
                "ID".bold(),
                "    STATUS".bold(),
                "          CURRENT TASK".bold(),
                "                  COMPLETED".bold(),
            ]),
            Line::from("─".repeat(75)),
        ];

        for worker in workers.iter() {
            let status = match worker.status {
                WorkState::Idle => "IDLE".green(),
                WorkState::Processing => "PROCESSING".yellow(),
                WorkState::Offline => "OFFLINE".red(),
            };

            let task = worker
                .current_task
                .map(|id| id.to_string())
                .unwrap_or_else(|| "-".to_string());

            lines.push(Line::from(vec![
                format!("{:<4}", worker.id).into(),
                format!("{:<16}", status).into(),
                format!("{:<38}", task).into(),
                format!("{}", worker.completed_task).into(),
            ]));
        }

        Paragraph::new(lines)
            .block(block)
            .render(area, buf);
    }
}
