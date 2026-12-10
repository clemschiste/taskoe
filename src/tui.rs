use std::io;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind};

use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::Stylize,
    text::Line,
    widgets::{Paragraph, Widget},
    DefaultTerminal,
};

use crate::broker::channels::{BrokerCommand, BrokerHandle, BrokerSnapshot};
use crate::worker::thread::WorkState;

impl BrokerHandle {
    pub fn run(self, terminal: &mut DefaultTerminal) -> io::Result<()> {
        let mut running = true;

        while running {
            // Le broker a demandé l'arrêt (via HTTP /shutdown ou autre) : on quitte le TUI.
            if self.shutdown_flag.load(Ordering::Acquire) {
                break;
            }

            // Récupère une copie du dernier état publié par le broker.
            let snapshot = self.snapshot_rx.borrow().clone();

            // Dessine la TUI à partir du snapshot.
            terminal.draw(|frame| {
                frame.render_widget(&snapshot, frame.area());
            })?;

            // Gestion des événements clavier.
            if event::poll(Duration::from_millis(100))?
            && let Event::Key(key_event) = event::read()?
            && key_event.kind == KeyEventKind::Press {

                running = self.handle_key_event(key_event);
            }
                
            
        }

        Ok(())
    }

    fn handle_key_event(&self, key_event: KeyEvent) -> bool {
        match key_event.code {
            KeyCode::Char('q') => {
                // Demande au broker de s'arrêter.
                let _ = self.command_tx.try_send(BrokerCommand::Shutdown);

                false
            }
            _ => true,
        }
    }
}

impl Widget for &BrokerSnapshot {
    fn render(self, area: Rect, buf: &mut Buffer) {
        let title = Line::from(vec![" TASKOE ".bold(), "WORKER MONITOR".dark_gray()]);

        let mut lines = vec![
            title,
            Line::from(""),
            Line::from(vec![
                format!("{:<12}", "WORKER").dark_gray().bold(),
                format!("{:<12}", "STATUS").dark_gray().bold(),
                format!("{:<12}", "TASK").dark_gray().bold(),
                "COMPLETED".dark_gray().bold(),
            ]),
            Line::from("─".repeat(42)).dark_gray(),
        ];

        for worker in &self.workers {
            // On affiche seulement les 8 premiers caractères.
            // L'UUID complet reste utilisé dans le programme.
            let id = worker.id.to_string();
            let short_id = &id[..8];

            let status = match &worker.status {
                WorkState::Idle => "IDLE".green(),
                WorkState::Processing => "PROCESSING".yellow(),
                WorkState::Offline => "OFFLINE".red(),
            };

            let task_id = {
                if let Some(task) = &worker.current_task {
                    &task.to_string()[..8]
                } else {
                    "NO TASK"
                }
            };

            lines.push(Line::from(vec![
                format!("{:<12}", short_id).cyan(),
                format!("{:<12}", status).into(),
                format!("{:<12}", task_id).green(),
                format!("{}", worker.completed_task).into(),
            ]));
        }

        lines.push(Line::from(""));
        lines.push(Line::from(vec![
            format!(" {} workers ", self.workers.len()).dark_gray(),
            "Q".yellow().bold(),
            " quit".dark_gray(),
        ]));

        Paragraph::new(lines).render(area, buf);
    }
}
