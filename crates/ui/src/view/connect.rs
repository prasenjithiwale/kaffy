use kaffy_kafka::{ConnectState, Connector};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span, Text};
use ratatui::widgets::{Cell, Paragraph, Row, Wrap};

use super::kit;

use crate::groups::REFRESH_EVERY;
use crate::state::AppState;
use crate::theme;

pub fn render_list(frame: &mut Frame, area: Rect, state: &mut AppState) {
    let view = &state.connect;
    let visible = view.visible();
    let total = view.cluster.as_ref().map_or(0, |c| c.connectors.len());

    let refresh = if view.refresh.in_flight() && view.cluster.is_some() {
        "↻ refreshing…".to_owned()
    } else {
        format!("↻ every {}s", REFRESH_EVERY.as_secs())
    };
    let mut block =
        kit::counted("Kafka Connect connectors", total).title(kit::note(refresh, theme::faint()));
    if let Some(version) = view.cluster.as_ref().and_then(|c| c.version.as_deref()) {
        block = block.title(kit::note(format!("Connect {version}"), theme::dim()));
    }
    if view.cluster.is_some() {
        if let Some(error) = &view.error {
            block = block.title_bottom(Line::styled(format!(" ✗ {error} "), theme::error()));
        }
    }
    if !view.filter.is_empty() {
        block = block.title(kit::filter_note(&view.filter, visible.len()));
    }
    if visible.is_empty() {
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let text = match (&view.cluster, &view.error) {
            (None, Some(error)) => error.as_str(),
            (None, None) => "◌ Loading connectors…",
            (Some(c), _) if c.connectors.is_empty() => "The Connect cluster has no connectors",
            (Some(_), _) => "No connectors match the filter · esc clears it",
        };
        super::placeholder(frame, inner, text);
        return;
    }

    let name_width = visible
        .iter()
        .map(|c| c.name.len())
        .max()
        .unwrap_or(0)
        .max(9) as u16;
    let rows: Vec<Row> = visible
        .iter()
        .map(|c| {
            Row::new(vec![
                Cell::from(c.name.clone()),
                Cell::from(c.kind.label().to_owned()).style(theme::dim()),
                Cell::from(state_chip(&c.state)),
                Cell::from(task_summary(c)),
                Cell::from(c.short_class().unwrap_or("").to_owned()).style(theme::dim()),
            ])
        })
        .collect();
    let table = kit::table(
        rows,
        [
            Constraint::Length(name_width),
            Constraint::Length(6),
            Constraint::Length(12),
            Constraint::Length(22),
            Constraint::Fill(1),
        ],
    )
    .header(kit::header([
        kit::head("CONNECTOR", false),
        kit::head("TYPE", false),
        kit::head("STATE", false),
        kit::head("TASKS", false),
        kit::head("CLASS", false),
    ]))
    .block(block);
    frame.render_stateful_widget(table, area, &mut state.connect.table);
}

pub fn render_detail(frame: &mut Frame, area: Rect, state: &mut AppState) {
    let Some(view) = state.connector.as_mut() else {
        return;
    };
    let Some(connector) = view.connector.as_ref() else {
        let block = kit::panel(view.name.clone());
        let inner = block.inner(area);
        frame.render_widget(block, area);
        super::placeholder(frame, inner, "◌ Loading the connector…");
        return;
    };

    let summary = summary_lines(connector);
    let [top, bottom] = Layout::vertical([
        Constraint::Length(summary.len() as u16 + 2),
        Constraint::Min(0),
    ])
    .areas(area);
    frame.render_widget(
        Paragraph::new(summary)
            .wrap(Wrap { trim: false })
            .block(kit::panel(connector.name.clone())),
        top,
    );

    let [left, right] =
        Layout::horizontal([Constraint::Percentage(45), Constraint::Min(0)]).areas(bottom);
    let trace = view
        .selected_task()
        .and_then(|t| t.trace.clone().map(|trace| (t.id, trace)));
    let tasks_height = (connector.tasks.len() as u16 + 3).max(4);
    let [tasks_area, trace_area] = if trace.is_some() {
        Layout::vertical([Constraint::Length(tasks_height), Constraint::Min(0)]).areas(left)
    } else {
        [left, Rect::default()]
    };

    let rows: Vec<Row> = connector
        .tasks
        .iter()
        .map(|t| {
            Row::new(vec![
                kit::num(t.id.to_string()),
                Cell::from(state_chip(&t.state)),
                Cell::from(t.worker.clone()).style(theme::dim()),
            ])
        })
        .collect();
    let tasks = kit::table(
        rows,
        [
            Constraint::Length(4),
            Constraint::Length(12),
            Constraint::Fill(1),
        ],
    )
    .header(kit::header([
        kit::head("TASK", true),
        kit::head("STATE", false),
        kit::head("WORKER", false),
    ]))
    .block(kit::counted("Tasks", connector.tasks.len()));
    let config = connector.config.clone();
    frame.render_stateful_widget(tasks, tasks_area, &mut view.table);

    if let Some((id, trace)) = trace {
        frame.render_widget(
            Paragraph::new(Text::from(trace_lines(&trace)))
                .wrap(Wrap { trim: false })
                .block(kit::panel(format!("Task {id} error"))),
            trace_area,
        );
    }

    let key_width = config.iter().map(|c| c.name.len()).max().unwrap_or(0) + 2;
    let lines: Vec<Line> = config
        .iter()
        .map(|c| {
            Line::from(vec![
                Span::styled(format!("{:<key_width$}", c.name), theme::label()),
                match &c.value {
                    Some(v) => Span::styled(v.clone(), theme::text()),
                    None => Span::styled("(hidden)", theme::faint()),
                },
            ])
        })
        .collect();
    let max = lines.len().saturating_sub(1) as u16;
    view.scroll = view.scroll.min(max);
    frame.render_widget(
        Paragraph::new(Text::from(lines))
            .wrap(Wrap { trim: false })
            .scroll((view.scroll, 0))
            .block(kit::counted("Config", config.len()).title(kit::note(
                "secrets hidden · pgup/pgdn scroll",
                theme::faint(),
            ))),
        right,
    );
}

fn summary_lines(connector: &Connector) -> Vec<Line<'static>> {
    let mut lines = vec![
        Line::from(vec![
            label("State"),
            state_chip(&connector.state),
            Span::styled(format!("  on {}", connector.worker), theme::dim()),
        ]),
        Line::from(vec![
            label("Type"),
            Span::raw(connector.kind.label().to_owned()),
            Span::styled(
                format!("  {}", connector.class().unwrap_or("")),
                theme::dim(),
            ),
        ]),
        Line::from(vec![label("Tasks"), task_summary(connector)]),
    ];
    let topics = connector.topics.clone().or_else(|| {
        connector
            .config_value("topics")
            .map(|t| t.split(',').map(|s| s.trim().to_owned()).collect())
    });
    if let Some(topics) = topics.filter(|t| !t.is_empty()) {
        lines.push(Line::from(vec![
            label("Topics"),
            Span::raw(topics.join(", ")),
        ]));
    }
    if let Some(group) = connector.group() {
        lines.push(Line::from(vec![
            label("Group"),
            Span::raw(group),
            Span::styled("  c opens it", theme::faint()),
        ]));
    }
    if let Some(trace) = &connector.trace {
        lines.push(Line::from(vec![
            label("Error"),
            Span::styled(
                trace.lines().next().unwrap_or("").to_owned(),
                theme::error(),
            ),
        ]));
    }
    lines
}

/// A Java stack trace with what went wrong first: the exception and each
/// `Caused by:`, then the stack frames, faint.
fn trace_lines(trace: &str) -> Vec<Line<'static>> {
    let (causes, frames): (Vec<&str>, Vec<&str>) = trace.lines().enumerate().fold(
        (Vec::new(), Vec::new()),
        |(mut causes, mut frames), (i, line)| {
            if i == 0 || line.starts_with("Caused by:") {
                causes.push(line);
            } else {
                frames.push(line.trim());
            }
            (causes, frames)
        },
    );
    let mut lines: Vec<Line> = causes
        .into_iter()
        .map(|l| Line::styled(l.to_owned(), theme::error()))
        .collect();
    if !frames.is_empty() {
        lines.push(Line::raw(""));
        lines.extend(
            frames
                .into_iter()
                .map(|l| Line::styled(l.to_owned(), theme::faint())),
        );
    }
    lines
}

fn label(name: &str) -> Span<'static> {
    Span::styled(format!("{name:<8}"), theme::label())
}

/// `3/3 running`, with failures first when there are any.
fn task_summary(connector: &Connector) -> Span<'static> {
    let total = connector.tasks.len();
    let running = connector.tasks_in(&ConnectState::Running);
    let failed = connector.tasks_in(&ConnectState::Failed);
    let paused = connector.tasks_in(&ConnectState::Paused);
    if failed > 0 {
        Span::styled(
            format!("{failed} failed · {running}/{total} running"),
            theme::error(),
        )
    } else if paused > 0 {
        Span::styled(format!("{paused}/{total} paused"), theme::warning())
    } else if total == 0 {
        Span::styled("no tasks", theme::dim())
    } else {
        let style = if running == total {
            theme::ok()
        } else {
            theme::dim()
        };
        Span::styled(format!("{running}/{total} running"), style)
    }
}

/// The state with a glyph, so it reads without color too.
pub(super) fn state_chip(state: &ConnectState) -> Span<'static> {
    let (glyph, style): (&str, Style) = match state {
        ConnectState::Running => ("●", theme::ok()),
        ConnectState::Paused => ("‖", theme::warning()),
        ConnectState::Stopped => ("■", theme::faint()),
        ConnectState::Failed => ("✕", theme::error()),
        ConnectState::Unassigned => ("○", theme::dim()),
        ConnectState::Restarting => ("◐", theme::special()),
        ConnectState::Other(_) => ("?", theme::faint()),
    };
    Span::styled(format!("{glyph} {}", state.label()), style)
}
