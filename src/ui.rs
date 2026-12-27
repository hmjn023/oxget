use ratatui::{
    Frame,
    layout::{Constraint, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Gauge, Paragraph, Row, Table, Wrap},
};

use crate::{
    control::{Action, Placement},
    input, ipc,
    model::Status,
};
use anyhow::Result;
use crossterm::{
    event::{
        DisableBracketedPaste, EnableBracketedPaste, Event, EventStream, KeyCode, KeyEvent,
        KeyEventKind, KeyModifiers,
    },
    execute,
};
use futures_util::StreamExt;
use ratatui::widgets::TableState;
use serde::Deserialize;
use std::{path::Path, time::Duration};

#[derive(Deserialize)]
struct JobView {
    id: u64,
    file_name: String,
    url: String,
    #[serde(rename = "state", deserialize_with = "parse_status")]
    status: Status,
    #[serde(rename = "downloaded_bytes")]
    downloaded: u64,
    #[serde(rename = "total_bytes")]
    total: Option<u64>,
    connections: usize,
    speed_bytes_per_second: f64,
    error: Option<String>,
    transfer_note: Option<String>,
}

fn parse_status<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Status, D::Error> {
    use clap::ValueEnum;
    Status::from_str(&String::deserialize(d)?, false).map_err(serde::de::Error::custom)
}

#[derive(Default, Deserialize)]
struct QueueView {
    jobs: Vec<JobView>,
    #[serde(rename = "queue_paused")]
    held: bool,
    overall: serde_json::Value,
    parallel: Option<usize>,
    connection_limit: Option<usize>,
}

#[derive(Default)]
struct Session {
    queue: QueueView,
    table: TableState,
    input: Option<String>,
    message: String,
}

enum Intent {
    Stay,
    Detach,
    Stop,
    Send(Action),
}

impl Session {
    fn update(&mut self, data: serde_json::Value) -> Result<()> {
        let index = self.table.selected().unwrap_or(0);
        let selected = self.queue.jobs.get(index).map(|j| j.id);
        self.queue = serde_json::from_value(data)?;
        let jobs = &self.queue.jobs;
        self.table.select(
            selected
                .and_then(|id| jobs.iter().position(|job| job.id == id))
                .or_else(|| (!jobs.is_empty()).then(|| index.min(jobs.len() - 1))),
        );
        Ok(())
    }

    fn select(&mut self, delta: isize) {
        if self.queue.jobs.is_empty() {
            self.table.select(None);
            return;
        }
        let current = self.table.selected().unwrap_or(0);
        self.table.select(Some(
            current
                .saturating_add_signed(delta)
                .min(self.queue.jobs.len() - 1),
        ));
    }

    fn toggle_selected(&self) -> Intent {
        let Some(job) = self.table.selected().and_then(|i| self.queue.jobs.get(i)) else {
            return Intent::Stay;
        };
        let ids = vec![job.id];
        let action = match job.status {
            Status::Downloading | Status::Verifying | Status::Queued => {
                Action::Pause { ids, all: false }
            }
            Status::Paused => Action::Resume { ids, all: false },
            Status::Failed | Status::VerificationFailed => Action::Retry { ids, failed: false },
            Status::Done => return Intent::Stay,
        };
        Intent::Send(action)
    }

    fn toggle_all(&self) -> Intent {
        let action = if self.queue.held {
            Action::Resume {
                ids: vec![],
                all: true,
            }
        } else {
            Action::Pause {
                ids: vec![],
                all: true,
            }
        };
        Intent::Send(action)
    }

    fn key(&mut self, key: KeyEvent) -> Intent {
        if key.kind == KeyEventKind::Release {
            return Intent::Stay;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return Intent::Stop;
        }
        if let Some(value) = &mut self.input {
            match key.code {
                KeyCode::Esc => {
                    self.input = None;
                }
                KeyCode::Backspace => {
                    value.pop();
                }
                KeyCode::Enter => {
                    let value = self.input.take().unwrap_or_default();
                    match input::expand(&[value.trim().to_owned()]) {
                        Ok(urls) => {
                            return Intent::Send(Action::Add {
                                urls,
                                paused: false,
                                sha256: Default::default(),
                            });
                        }
                        Err(error) => {
                            self.message = format!("{error:#}");
                        }
                    }
                }
                KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => value.push(c),
                _ => {}
            }
            return Intent::Stay;
        }
        if matches!(
            (key.code, key.modifiers),
            (KeyCode::Char('d'), KeyModifiers::NONE) | (KeyCode::Char('z'), KeyModifiers::CONTROL)
        ) {
            return Intent::Detach;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => return Intent::Stop,
            KeyCode::Down | KeyCode::Char('j') => self.select(1),
            KeyCode::Up | KeyCode::Char('k') => self.select(-1),
            KeyCode::Char(' ') => return self.toggle_selected(),
            KeyCode::Char('p' | 'P') => return self.toggle_all(),
            KeyCode::Char('a') => {
                self.input = Some(String::new());
            }
            KeyCode::Char('K') | KeyCode::Char('J') => {
                if let Some(index) = self.table.selected() {
                    let target = if key.code == KeyCode::Char('K') {
                        index.checked_sub(1)
                    } else {
                        index.checked_add(1)
                    };
                    if let Some(other) = target.and_then(|i| self.queue.jobs.get(i)) {
                        let placement = if key.code == KeyCode::Char('K') {
                            Placement::Before(other.id)
                        } else {
                            Placement::After(other.id)
                        };
                        return Intent::Send(Action::Move {
                            id: self.queue.jobs[index].id,
                            placement,
                        });
                    }
                }
            }
            KeyCode::Char('r') => {
                if let Some(job) = self.table.selected().and_then(|i| self.queue.jobs.get(i))
                    && job.status.failed()
                {
                    return Intent::Send(Action::Retry {
                        ids: vec![job.id],
                        failed: false,
                    });
                }
            }
            _ => {}
        }
        Intent::Stay
    }
}
struct TerminalGuard;
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = execute!(std::io::stdout(), DisableBracketedPaste);
        ratatui::restore();
    }
}

pub fn bytes(value: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    let mut n = value as f64;
    let mut unit = 0;
    while n >= 1024.0 && unit + 1 < UNITS.len() {
        n /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{value} B")
    } else {
        format!("{n:.1} {}", UNITS[unit])
    }
}

fn eta(remaining: u64, speed: f64) -> String {
    if speed < 1.0 {
        return "—".into();
    }
    let secs = (remaining as f64 / speed) as u64;
    if secs >= 3600 {
        format!("{}h {:02}m", secs / 3600, secs % 3600 / 60)
    } else {
        format!("{}m {:02}s", secs / 60, secs % 60)
    }
}

fn color(status: Status) -> Color {
    match status {
        Status::Queued => Color::Gray,
        Status::Downloading | Status::Verifying => Color::Cyan,
        Status::Paused => Color::Yellow,
        Status::Done => Color::Green,
        Status::Failed | Status::VerificationFailed => Color::Red,
    }
}

fn draw(frame: &mut Frame, app: &mut Session) {
    let areas = Layout::vertical([
        Constraint::Length(3),
        Constraint::Min(4),
        Constraint::Length(5),
        Constraint::Length(if app.input.is_some() { 3 } else { 2 }),
        Constraint::Length(2),
    ])
    .split(frame.area());
    let completed = app
        .queue
        .jobs
        .iter()
        .filter(|job| job.status == Status::Done)
        .count();
    let speed: f64 = app
        .queue
        .jobs
        .iter()
        .map(|job| job.speed_bytes_per_second)
        .sum();
    let limits = match (app.queue.connection_limit, app.queue.parallel) {
        (Some(c), Some(j)) => format!("   -c {c}  -j {j}"),
        _ => String::new(),
    };
    let state = if app.queue.held { "  ALL PAUSED" } else { "" };
    let overall = &app.queue.overall;
    let percent = overall["percent"]
        .as_f64()
        .map_or_else(|| "?".into(), |n| format!("{n:.1}%"));
    let remaining = overall["eta_seconds"]
        .as_u64()
        .map_or_else(|| "unknown".into(), |n| eta(n, 1.0));
    let header = Layout::vertical([Constraint::Length(1), Constraint::Length(2)]).split(areas[0]);
    frame.render_widget(
        Line::from(vec![
            Span::styled(
                " oxget ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(format!(
                "  {completed}/{} done   {} active   {}/s{limits}",
                app.queue.jobs.len(),
                app.queue
                    .jobs
                    .iter()
                    .filter(|j| j.status.transferring())
                    .count(),
                bytes(speed as u64),
            )),
            Span::styled(state, Style::default().fg(Color::Yellow)),
        ]),
        header[0],
    );
    let label = if app.queue.jobs.is_empty() {
        "Waiting for downloads".to_owned()
    } else {
        format!(
            " Overall {percent}   {} / {}   ETA {remaining} ",
            bytes(overall["downloaded_bytes"].as_u64().unwrap_or(0)),
            overall["total_bytes"]
                .as_u64()
                .map(bytes)
                .unwrap_or_else(|| "unknown".into())
        )
    };
    let ratio = if app.queue.jobs.is_empty() {
        0.0
    } else {
        overall["percent"].as_f64().unwrap_or(0.0) / 100.0
    };
    frame.render_widget(
        Gauge::default()
            .block(Block::default().borders(Borders::BOTTOM))
            .gauge_style(Style::default().fg(Color::Cyan))
            .ratio(ratio)
            .label(label),
        header[1],
    );

    let narrow = frame.area().width < 110;
    let rows: Vec<Row> = app
        .queue
        .jobs
        .iter()
        .map(|job| {
            let speed = job.speed_bytes_per_second;
            let percent = job.total.map(|size| {
                if size == 0 {
                    if job.status == Status::Done {
                        100.0
                    } else {
                        0.0
                    }
                } else {
                    (job.downloaded as f64 / size as f64 * 100.0).min(100.0)
                }
            });
            let mut cells = vec![
                Cell::from(format!("#{} {}", job.id, job.file_name)),
                Cell::from(job.status.label()).style(Style::default().fg(color(job.status))),
                Cell::from(percent.map_or_else(|| "—".into(), |p| format!("{p:5.1}%"))),
                Cell::from(format!(
                    "{} / {}",
                    bytes(job.downloaded),
                    job.total.map(bytes).unwrap_or_else(|| "?".into())
                )),
                Cell::from(if speed > 0.0 {
                    format!("{}/s", bytes(speed as u64))
                } else {
                    "—".into()
                }),
                Cell::from(
                    job.total
                        .filter(|_| job.status == Status::Downloading)
                        .map_or_else(
                            || "—".into(),
                            |total| eta(total.saturating_sub(job.downloaded), speed),
                        ),
                ),
                Cell::from(if job.connections > 0 {
                    job.connections.to_string()
                } else {
                    "—".into()
                }),
            ];
            if narrow {
                cells.remove(6);
                cells.remove(5);
                cells.remove(3);
            }
            Row::new(cells)
        })
        .collect();
    let widths = if narrow {
        vec![
            Constraint::Fill(1),
            Constraint::Length(12),
            Constraint::Length(7),
            Constraint::Length(13),
        ]
    } else {
        vec![
            Constraint::Fill(1),
            Constraint::Length(12),
            Constraint::Length(7),
            Constraint::Length(24),
            Constraint::Length(13),
            Constraint::Length(10),
            Constraint::Length(4),
        ]
    };
    let headings = if narrow {
        vec!["ID / File", "Status", "%", "Speed"]
    } else {
        vec![
            "ID / File",
            "Status",
            "%",
            "Downloaded / Size",
            "Speed",
            "ETA",
            "Conn",
        ]
    };
    let table = Table::new(rows, widths)
        .header(
            Row::new(headings)
                .style(Style::default().add_modifier(Modifier::BOLD))
                .bottom_margin(1),
        )
        .block(Block::bordered().title(" Download queue "))
        .row_highlight_style(
            Style::default()
                .bg(Color::DarkGray)
                .add_modifier(Modifier::BOLD),
        )
        .highlight_symbol("› ");
    frame.render_stateful_widget(table, areas[1], &mut app.table);

    if let Some(job) = app.table.selected().and_then(|i| app.queue.jobs.get(i)) {
        let detail =
            Layout::vertical([Constraint::Length(3), Constraint::Length(2)]).split(areas[2]);
        let ratio = job.total.filter(|n| *n > 0).map_or(
            if job.status == Status::Done { 1.0 } else { 0.0 },
            |total| (job.downloaded as f64 / total as f64).clamp(0.0, 1.0),
        );
        frame.render_widget(
            Gauge::default()
                .block(Block::bordered().title(format!(" {} ", job.file_name)))
                .gauge_style(Style::default().fg(color(job.status)))
                .ratio(ratio)
                .label(format!(
                    "{}   {}",
                    job.status.label(),
                    bytes(job.downloaded)
                )),
            detail[0],
        );
        let text = job
            .error
            .as_deref()
            .or(job.transfer_note.as_deref())
            .unwrap_or(&job.url);
        frame.render_widget(
            Paragraph::new(text)
                .style(Style::default().fg(if job.error.is_some() {
                    Color::Red
                } else {
                    Color::Gray
                }))
                .wrap(Wrap { trim: true }),
            detail[1],
        );
    } else {
        frame.render_widget(
            Paragraph::new("Your queue is empty. Press a to add a URL or URL list file.")
                .block(Block::bordered()),
            areas[2],
        );
    }
    if let Some(value) = &app.input {
        frame.render_widget(
            Paragraph::new(format!("> {value}▏"))
                .block(
                    Block::bordered().title(" Add URL or list path · Enter confirm · Esc cancel "),
                )
                .style(Style::default().fg(Color::Cyan)),
            areas[3],
        );
    } else {
        frame.render_widget(
            Paragraph::new(app.message.as_str()).wrap(Wrap { trim: true }),
            areas[3],
        );
    }
    frame.render_widget(Paragraph::new("↑/↓ j/k select · Space pause/resume · K/J move up/down · a add\np pause all · r retry failed · d/Ctrl+Z background · q save & quit").style(Style::default().fg(Color::Gray)), areas[4]);
}

pub(crate) async fn attach(root: &Path, initial: serde_json::Value) -> Result<()> {
    let pid = initial["pid"]
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("Missing worker PID"))?;
    let mut session = Session {
        message: "Connected · d to detach · q to stop the worker".into(),
        ..Session::default()
    };
    session.update(initial)?;
    let mut terminal = ratatui::try_init()?;
    let _guard = TerminalGuard;
    execute!(std::io::stdout(), EnableBracketedPaste)?;
    let mut events = EventStream::new();
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let signal = crate::app::shutdown_signal();
    tokio::pin!(signal);
    loop {
        terminal.draw(|frame| draw(frame, &mut session))?;
        let intent = tokio::select! {
            _ = &mut signal => Intent::Stop,
            _ = tick.tick() => Intent::Send(Action::Status { id: None }),
            event = events.next() => match event.transpose()? {
                Some(Event::Key(key)) => session.key(key),
                Some(Event::Paste(text)) => {
                    if let Some(value) = &mut session.input { value.push_str(text.trim()); }
                    Intent::Stay
                }
                None => Intent::Detach,
                _ => Intent::Stay,
            }
        };
        let action = match intent {
            Intent::Stay => continue,
            Intent::Detach => break,
            Intent::Stop => Action::Stop,
            Intent::Send(action) => action,
        };
        let reply = match ipc::request_for_worker(root, &action, pid).await {
            Ok(reply) => reply,
            Err(_) if !root.join("worker.json").exists() => break,
            Err(error) => return Err(error),
        };
        if let Some(error) = reply.error {
            if error.code == "worker_unavailable" {
                break;
            }
            session.message = error.message;
            continue;
        }
        if reply.data["running"] != true {
            break;
        }
        if matches!(action, Action::Status { .. }) {
            session.update(reply.data)?;
        } else {
            if matches!(action, Action::Add { .. }) {
                session.message = format!(
                    "Added {} download(s)",
                    reply.data["added_ids"].as_array().map_or(0, Vec::len)
                );
            }
            tick.reset_immediately();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        app::App,
        control::Change,
        download::Options,
        model::{Queue, Store},
    };

    #[test]
    fn detach_shortcuts_only_apply_outside_url_input() {
        let mut session = Session {
            input: Some(String::new()),
            ..Session::default()
        };
        let detach = KeyEvent::new(KeyCode::Char('d'), KeyModifiers::NONE);
        let ctrl_z = KeyEvent::new(KeyCode::Char('z'), KeyModifiers::CONTROL);
        assert!(matches!(session.key(detach), Intent::Stay));
        assert!(matches!(session.key(ctrl_z), Intent::Stay));
        assert_eq!(session.input.take().as_deref(), Some("d"));
        for key in [detach, ctrl_z] {
            assert!(matches!(session.key(key), Intent::Detach));
        }
        assert!(matches!(
            session.key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE)),
            Intent::Stop
        ));
    }

    #[tokio::test]
    async fn pause_resume_reorder_and_global_pause_preserve_individual_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut queue = Queue::default();
        queue.add(
            vec![
                "https://example.org/a".into(),
                "https://example.org/b".into(),
            ],
            dir.path(),
        );
        let mut app = App::new(
            queue,
            Store::open(dir.path()).unwrap(),
            dir.path().into(),
            1,
            Options {
                connections: 4,
                retries: 0,
            },
        )
        .unwrap();
        let mut session = Session::default();
        let status = Action::Status { id: None };
        session
            .update(app.snapshot(&status, &Change::default()))
            .unwrap();
        for (key, expected) in [
            (' ', Status::Paused),
            ('p', Status::Paused),
            ('p', Status::Paused),
            (' ', Status::Queued),
            ('J', Status::Queued),
        ] {
            let Intent::Send(action) =
                session.key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE))
            else {
                panic!("expected command")
            };
            app.command(&action).await.unwrap();
            session
                .update(app.snapshot(&status, &Change::default()))
                .unwrap();
            assert_eq!(session.queue.jobs[0].status, expected);
        }
        assert_eq!(session.queue.jobs[0].file_name, "b");
        assert_eq!(session.table.selected(), Some(1));
    }
}
