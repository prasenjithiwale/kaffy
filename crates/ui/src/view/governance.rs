use chrono::{Local, TimeZone};
use kaffy_kafka::{AccessRule, AtlasTopic, AuditLog, LineageNode, RuleEffect};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Wrap};

use super::kit;
use crate::state::{AppState, GovernanceView};
use crate::theme;

const NO_RANGER: &str = "Not configured · add ranger = { url, service } to the profile";
const NO_ATLAS: &str = "Not configured · add atlas = { url, cluster } to the profile";
const NO_AUDIT: &str = "Not configured · add ranger_audit = { solr_url } to the profile";

pub fn render(frame: &mut Frame, area: Rect, state: &mut AppState) {
    let Some(view) = state.governance.as_mut() else {
        return;
    };
    let Some(answer) = &view.answer else {
        let block = kit::panel(format!("{} · access", view.topic));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        super::placeholder(frame, inner, "◌ Asking Ranger, Atlas and Solr…");
        return;
    };

    let about = match &answer.atlas {
        None => vec![Line::styled(NO_ATLAS, theme::faint())],
        Some(Err(e)) => vec![Line::styled(format!("✗ {e}"), theme::error())],
        Some(Ok(None)) => vec![Line::styled(
            "Atlas has no entity for this topic",
            theme::dim(),
        )],
        Some(Ok(Some(topic))) => about_lines(topic),
    };
    // Long lineage wraps; a little room for that, but the tables matter more.
    let width = usize::from(area.width.saturating_sub(4)).max(1);
    let lines: usize = about.iter().map(|l| l.width().div_ceil(width)).sum();
    let height = (lines as u16 + 2).min(area.height / 3 + 2);
    let about = Paragraph::new(about)
        .wrap(Wrap { trim: false })
        .block(kit::panel(format!("{} · Atlas", view.topic)));
    let [top, middle, bottom] = Layout::vertical([
        Constraint::Length(height),
        Constraint::Fill(1),
        Constraint::Fill(1),
    ])
    .areas(area);
    frame.render_widget(about, top);
    render_access(frame, middle, view);
    render_audit(frame, bottom, view);
}

fn about_lines(topic: &AtlasTopic) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    let mut tags: Vec<Span> = vec![label("Tags")];
    for tag in &topic.classifications {
        tags.push(Span::styled(tag.name.clone(), theme::warning()));
        tags.push(Span::styled(
            if tag.propagated {
                " (inherited)  "
            } else {
                "  "
            },
            theme::faint(),
        ));
    }
    if topic.classifications.is_empty() {
        tags.push(Span::styled("none", theme::dim()));
    }
    lines.push(Line::from(tags));
    lines.push(Line::from(vec![
        label("Owner"),
        match &topic.owner {
            Some(owner) => Span::raw(owner.clone()),
            None => Span::styled("not set", theme::dim()),
        },
        Span::styled(format!("  {}", topic.qualified_name), theme::faint()),
    ]));
    if let Some(description) = &topic.description {
        lines.push(Line::from(vec![
            label("About"),
            Span::raw(description.clone()),
        ]));
    }
    if !topic.terms.is_empty() {
        lines.push(Line::from(vec![
            label("Terms"),
            Span::raw(topic.terms.join(", ")),
        ]));
    }
    match &topic.lineage_error {
        Some(error) => lines.push(Line::from(vec![
            label("Lineage"),
            Span::styled(format!("✗ {error}"), theme::error()),
        ])),
        None => {
            lines.push(lineage("From", "←", &topic.upstream));
            lines.push(lineage("To", "→", &topic.downstream));
        }
    }
    lines
}

/// `← ingest (spark_process) ← shop.orders (rdbms_table)`; entities equally far
/// from the topic are separated by commas.
fn lineage(title: &str, arrow: &str, nodes: &[LineageNode]) -> Line<'static> {
    let mut spans = vec![label(title)];
    let mut distance = 0;
    for node in nodes {
        spans.push(if node.distance == distance {
            Span::raw(", ")
        } else {
            Span::styled(format!("{arrow} "), theme::accent())
        });
        distance = node.distance;
        spans.push(Span::raw(node.name.clone()));
        spans.push(Span::styled(format!(" ({}) ", node.kind), theme::faint()));
    }
    if nodes.is_empty() {
        spans.push(Span::styled("nothing recorded", theme::dim()));
    }
    Line::from(spans)
}

fn render_access(frame: &mut Frame, area: Rect, view: &mut GovernanceView) {
    let answer = view.answer.as_ref().expect("checked by render");
    let rules = match &answer.access {
        None => return message(frame, area, "Who can access it · Ranger", NO_RANGER, false),
        Some(Err(e)) => return message(frame, area, "Who can access it · Ranger", e, true),
        Some(Ok(rules)) if rules.is_empty() => {
            return message(
                frame,
                area,
                "Who can access it · Ranger",
                "No policy covers this topic: Ranger refuses everyone but Kafka's super users",
                false,
            );
        }
        Some(Ok(rules)) => rules,
    };
    let mut block = kit::counted("Who can access it · Ranger", rules.len());
    let tagged = matches!(&answer.atlas, Some(Ok(Some(t))) if !t.classifications.is_empty());
    // The screen must not look complete when it may not be.
    block = block.title(if tagged {
        kit::note(
            "tag-based policies may also apply; not shown",
            theme::warning(),
        )
    } else {
        kit::note("resource policies only", theme::faint())
    });
    let rows: Vec<Row> = rules.iter().map(rule_row).collect();
    let table = kit::table(
        rows,
        [
            Constraint::Length(14),
            Constraint::Fill(3),
            Constraint::Fill(3),
            Constraint::Fill(2),
            Constraint::Fill(1),
        ],
    )
    .header(kit::header([
        kit::head("RULE", false),
        kit::head("WHO", false),
        kit::head("ACCESS", false),
        kit::head("POLICY", false),
        kit::head("TOPICS", false),
    ]));
    let selected = rules
        .get(view.table.selected().unwrap_or(0))
        .map(rule_text)
        .unwrap_or_default();
    let inner = block.inner(area);
    frame.render_widget(block, area);
    // The full text gives way when there is hardly room for the table.
    let detail = if inner.height >= 6 { 2 } else { 0 };
    let [list, full] =
        Layout::vertical([Constraint::Min(0), Constraint::Length(detail)]).areas(inner);
    frame.render_stateful_widget(table, list, &mut view.table);
    frame.render_widget(
        Paragraph::new(Line::styled(selected, theme::dim())).wrap(Wrap { trim: true }),
        full,
    );
}

fn rule_row(rule: &AccessRule) -> Row<'static> {
    let (text, style) = match rule.effect {
        RuleEffect::Deny => ("✕ deny", theme::error()),
        RuleEffect::DenyExcept => ("○ not denied", theme::warning()),
        RuleEffect::Allow => ("● allow", theme::ok()),
        RuleEffect::AllowExcept => ("○ not allowed", theme::warning()),
    };
    // Notes first: they change what the rule means, so they must not be cut off.
    let mut policy: Vec<Span> = notes(rule)
        .into_iter()
        .map(|note| Span::styled(format!("{note} "), theme::warning()))
        .collect();
    policy.push(Span::raw(rule.policy.clone()));
    policy.push(Span::styled(
        format!(" #{}", rule.policy_id),
        theme::faint(),
    ));
    let row = Row::new(vec![
        Cell::from(Span::styled(
            text,
            if rule.enabled { style } else { theme::faint() },
        )),
        Cell::from(who(rule)),
        Cell::from(rule.accesses.join(", ")),
        Cell::from(Line::from(policy)),
        Cell::from(rule.topics.clone()).style(theme::dim()),
    ]);
    if rule.enabled {
        row
    } else {
        row.style(theme::faint())
    }
}

fn who(rule: &AccessRule) -> String {
    let names: Vec<String> = [
        ("", &rule.users),
        ("group ", &rule.groups),
        ("role ", &rule.roles),
    ]
    .into_iter()
    .flat_map(|(prefix, names)| names.iter().map(move |n| format!("{prefix}{n}")))
    .collect();
    names.join(", ")
}

fn notes(rule: &AccessRule) -> Vec<&'static str> {
    [
        (!rule.enabled, "disabled"),
        (rule.conditional, "conditional"),
        (rule.overrides, "override"),
    ]
    .into_iter()
    .filter_map(|(applies, note)| applies.then_some(note))
    .collect()
}

/// The selected rule in full; the table cuts off long lists of names.
fn rule_text(rule: &AccessRule) -> String {
    format!(
        "{}: {} · policy {} on {}",
        who(rule),
        rule.accesses.join(", "),
        rule.policy,
        rule.topics
    )
}

fn render_audit(frame: &mut Frame, area: Rect, view: &GovernanceView) {
    const TITLE: &str = "Recent access · Ranger audit";
    let answer = view.answer.as_ref().expect("checked by render");
    let log: &AuditLog = match &answer.audit {
        None => return message(frame, area, TITLE, NO_AUDIT, false),
        Some(Err(e)) => return message(frame, area, TITLE, e, true),
        Some(Ok(log)) if log.entries.is_empty() => {
            return message(frame, area, TITLE, "No access recorded", false);
        }
        Some(Ok(log)) => log,
    };
    let mut block = kit::counted(TITLE, log.total as usize);
    block = block.title(kit::note(
        format!("{} denied · pgup/pgdn scroll", log.denied),
        if log.denied > 0 {
            theme::warning()
        } else {
            theme::faint()
        },
    ));
    let rows: Vec<Row> = log
        .entries
        .iter()
        .skip(view.audit_offset)
        .map(|e| {
            let time = Local
                .timestamp_millis_opt(e.time_ms)
                .single()
                .map(|t| t.format("%Y-%m-%d %H:%M:%S").to_string())
                .unwrap_or_default();
            Row::new(vec![
                Cell::from(time).style(theme::dim()),
                Cell::from(if e.allowed {
                    Span::styled("● allowed", theme::ok())
                } else {
                    Span::styled("✕ denied", theme::error())
                }),
                Cell::from(e.user.clone()),
                Cell::from(e.access.clone()),
                Cell::from(e.client_ip.clone()).style(theme::dim()),
                Cell::from(
                    e.policy_id
                        .map_or("no policy".to_owned(), |id| format!("#{id}")),
                )
                .style(theme::faint()),
            ])
        })
        .collect();
    let table = kit::table(
        rows,
        [
            Constraint::Length(19),
            Constraint::Length(9),
            Constraint::Fill(2),
            Constraint::Fill(1),
            Constraint::Fill(1),
            Constraint::Length(9),
        ],
    )
    .header(kit::header([
        kit::head("TIME", false),
        kit::head("RESULT", false),
        kit::head("USER", false),
        kit::head("ACCESS", false),
        kit::head("FROM", false),
        kit::head("POLICY", false),
    ]))
    .block(block);
    frame.render_widget(table, area);
}

/// A panel with only a line of text: nothing to show, or why.
fn message(frame: &mut Frame, area: Rect, title: &str, text: &str, error: bool) {
    let line = if error {
        Line::styled(format!("✗ {text}"), theme::error())
    } else {
        Line::styled(text.to_owned(), theme::dim())
    };
    frame.render_widget(
        Paragraph::new(line)
            .wrap(Wrap { trim: false })
            .block(kit::panel(title.to_owned())),
        area,
    );
}

fn label(name: &str) -> Span<'static> {
    Span::styled(format!("{name:<9}"), theme::label())
}
