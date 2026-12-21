//! Application state and the reducer that updates it.
//!
//! Key presses and Kafka events both become [`Action`]s. [`AppState::update`]
//! applies an action and may return an [`Effect`] for the app to carry out
//! (send a Kafka command, copy to the clipboard). Rendering only reads state.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use kaffy_config::NameFilter;
use kaffy_kafka::{
    AccessRule, AuditLog, Command, ConfigEntry, ConfigSource, ConnectState, ConnectorAction, Event,
    Governance, NewTopic, Operation, ProduceRequest, Record, RecordFilter, ReplayEnd, ResetTarget,
    StartAt, TopicInfo,
};
use kaffy_schema::Rendered;
use ratatui::widgets::TableState;

use crate::brokers::BrokersView;
use crate::connect::{ConnectView, ConnectorView};
use crate::dialog::{ChoicePurpose, Confirm, Dialog};
use crate::export::{self, ExportFormat};
use crate::filter::{Filter, Subject};
use crate::groups::{GroupDetailView, GroupsView};
use crate::keymap::Keymap;
use crate::palette::{self, Entry, Palette, PaletteKey, Target};
use crate::schemas::{self, SchemasView, SubjectView};
use crate::{fmt, template};

/// Records kept per tail; older ones are dropped.
pub const BUFFER_CAPACITY: usize = 5_000;
/// Records read per page when looking back (from the start, an offset or a
/// time). Smaller than the buffer, so records still in flight when the
/// partitions pause don't push the page's first rows out.
pub const PAGE_SIZE: usize = BUFFER_CAPACITY * 9 / 10;
/// Where a tail starts when a topic is opened.
pub const DEFAULT_START: StartAt = StartAt::LastN(100);
/// Characters kept for the table previews.
const PREVIEW_CHARS: usize = 400;
const FLASH_TTL: Duration = Duration::from_secs(6);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Screen {
    Topics,
    Messages,
    Detail,
    Groups,
    GroupDetail,
    TopicConfig,
    Governance,
    Schemas,
    SchemaDetail,
    Brokers,
    Connectors,
    ConnectorDetail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputKind {
    Filter,
    SeekOffset,
    SeekTimestamp,
    ResetTime,
    ResetOffset,
    ResetTopic,
    ReplayTarget,
    ReplayStart,
    ReplayEnd,
    NewTopicName,
    NewTopicPartitions,
    NewTopicReplication,
    TruncateBefore,
    ConfigValue,
    SubjectName,
}

impl InputKind {
    pub fn prompt(self) -> &'static str {
        match self {
            Self::Filter => "/",
            Self::SeekOffset => "seek to offset: ",
            Self::SeekTimestamp => "seek to time (-15m, 2026-10-13 09:30, RFC 3339, epoch ms): ",
            Self::ResetTime => {
                "reset to the first message at or after (-1h, 2026-10-13 09:30, ...): "
            }
            Self::ResetOffset => "reset every partition to offset: ",
            Self::ResetTopic => "reset which topic (its name, or part of it): ",
            Self::ReplayTarget => "replay into topic: ",
            Self::ReplayStart => "replay from (beginning, an offset, or a time like -1h): ",
            Self::ReplayEnd => "replay until (now, an offset, or a time): ",
            Self::NewTopicName => "new topic name: ",
            Self::NewTopicPartitions => "partitions: ",
            Self::NewTopicReplication => "replication factor: ",
            Self::TruncateBefore => {
                "delete records before (an offset, a time like -7d, or end for all): "
            }
            Self::ConfigValue => "new value: ",
            Self::SubjectName => "new subject (usually <topic>-value): ",
        }
    }
}

/// Answers collected by multi-step prompts.
#[derive(Debug, Clone)]
enum Wizard {
    Reset {
        group: String,
        topic: Option<String>,
    },
    /// Picking one of a group's many topics by name.
    ResetTopic {
        group: String,
        topics: Vec<String>,
    },
    Replay {
        source: String,
        target: Option<String>,
        start: Option<StartAt>,
    },
    CreateTopic {
        name: Option<String>,
        partitions: Option<i32>,
    },
    Truncate {
        topic: String,
    },
    ConfigEdit {
        topic: String,
        name: String,
        old: Option<String>,
    },
    NewSubject,
}

/// The config screen of one topic.
#[derive(Debug, Clone)]
pub struct TopicConfigView {
    pub topic: String,
    pub entries: Option<Vec<ConfigEntry>>,
    pub table: TableState,
}

/// Who may use a topic, its metadata and its access audit.
#[derive(Debug, Clone)]
pub struct GovernanceView {
    pub topic: String,
    pub answer: Option<Governance>,
    /// The access rules.
    pub table: TableState,
    /// First audit entry shown.
    pub audit_offset: usize,
}

/// The template handed to `$EDITOR`, to tell an untouched new message from an edit.
#[derive(Debug, Clone)]
struct Editing {
    template: String,
    fresh: bool,
    purpose: EditPurpose,
}

#[derive(Debug, Clone)]
enum EditPurpose {
    Produce,
    Schema {
        subject: String,
        schema_type: kaffy_kafka::SchemaType,
    },
}

#[derive(Debug, Clone)]
pub struct Input {
    pub kind: InputKind,
    pub buffer: String,
    /// Filter value to restore if the input is cancelled.
    previous: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Quit,
    Up,
    Down,
    PageUp,
    PageDown,
    Top,
    Bottom,
    Open,
    Back,
    Refresh,
    TogglePause,
    Seek(StartAt),
    BeginInput(InputKind),
    InputChar(char),
    InputBackspace,
    InputSubmit,
    InputCancel,
    CopyKey,
    CopyValue,
    Tick,
    ShowTopics,
    ShowGroups,
    /// Write a new message in `$EDITOR`.
    Produce,
    /// Edit the selected message in `$EDITOR` and produce the result.
    EditProduce,
    Replay,
    Export,
    ResetOffsets,
    /// Keys while a dialog is open.
    DialogKey(char),
    DialogEnter,
    DialogBackspace,
    DialogCancel,
    /// The text saved in `$EDITOR`.
    Edited(String),
    ToggleHelp,
    CreateTopic,
    DeleteTopic,
    /// Delete records before a position.
    Truncate,
    ShowConfig,
    ShowGovernance,
    /// Reset the selected config to its inherited value.
    ResetConfig,
    /// Produce a tombstone for the selected message's key.
    Tombstone,
    ShowSchemas,
    ShowBrokers,
    OpenPalette,
    Palette(PaletteKey),
    /// Open a topic, group or subject by name.
    GoTo(Target),
    /// Show the change from the previous schema version.
    ToggleDiff,
    /// Edit the latest schema and register the result as a new version.
    EditSchema,
    NewSubject,
    ShowConnect,
    PauseConnector,
    ResumeConnector,
    /// Restart the connector and its tasks, or only the failed ones.
    RestartConnector,
    /// Restart the selected task.
    RestartTask,
    /// Open the consumer group of the sink connector.
    ConnectorGroup,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Kafka(Command),
    Copy {
        what: &'static str,
        text: String,
    },
    /// Several effects, in order.
    Many(Vec<Effect>),
    /// Suspend the UI, open `template` in `$EDITOR`, then dispatch [`Action::Edited`].
    Edit {
        template: String,
    },
    /// Write `contents` to `path` in the working directory.
    WriteFile {
        path: String,
        contents: String,
        summary: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Connection {
    Connecting,
    Connected { brokers: usize },
}

#[derive(Debug, Clone)]
pub struct Flash {
    pub text: String,
    pub error: bool,
    at: Instant,
}

/// A record plus the strings the table needs, computed once on arrival.
#[derive(Debug, Clone)]
pub struct Row {
    pub record: Record,
    pub key_preview: String,
    pub value_preview: String,
    /// Text the filter searches; binary payloads are converted lossily.
    key_text: String,
    value_text: String,
    /// One `name=value` line per header.
    headers_text: String,
}

impl Row {
    fn new(record: Record) -> Self {
        let key_preview = record
            .key
            .as_deref()
            .map(|k| kaffy_schema::preview(k, record.key_decoded.as_ref(), PREVIEW_CHARS))
            .unwrap_or_default();
        let value_preview = record
            .value
            .as_deref()
            .map(|v| kaffy_schema::preview(v, record.value_decoded.as_ref(), PREVIEW_CHARS))
            .unwrap_or_default();
        let lossy = |bytes: Option<&[u8]>| {
            bytes
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default()
        };
        let headers_text = record
            .headers
            .iter()
            .map(|h| format!("{}={}", h.key, lossy(h.value.as_deref())))
            .collect::<Vec<_>>()
            .join("\n");
        Self {
            key_text: record
                .key
                .as_deref()
                .map(|k| search_text(k, record.key_decoded.as_ref()))
                .unwrap_or_default(),
            value_text: record
                .value
                .as_deref()
                .map(|v| search_text(v, record.value_decoded.as_ref()))
                .unwrap_or_default(),
            headers_text,
            record,
            key_preview,
            value_preview,
        }
    }

    fn subject(&self) -> Subject<'_> {
        Subject {
            key: &self.key_text,
            value: &self.value_text,
            headers: &self.headers_text,
            partition: self.record.partition,
            timestamp_ms: self.record.timestamp_ms,
        }
    }

    fn id(&self) -> (i32, i64) {
        (self.record.partition, self.record.offset)
    }
}

#[derive(Debug, Clone)]
pub struct TailView {
    pub topic: String,
    pub session: u64,
    pub start: StartAt,
    pub partitions: Option<usize>,
    pub rows: VecDeque<Row>,
    pub received: u64,
    pub paused: bool,
    /// Partitions of a paged tail that read their share and hold more;
    /// `space` reads the next page.
    pub waiting: usize,
    /// The filter as typed; see [`crate::filter`] for the syntax.
    pub filter: String,
    compiled: Result<Filter, String>,
    /// Keep the newest record selected as records arrive.
    pub follow: bool,
    /// (partition, offset) of the selected record when not following.
    selected: Option<(i32, i64)>,
    /// First visible row, maintained by the view.
    pub scroll: usize,
}

impl TailView {
    fn new(topic: String, session: u64, start: StartAt) -> Self {
        Self {
            topic,
            session,
            start,
            partitions: None,
            rows: VecDeque::new(),
            received: 0,
            paused: false,
            waiting: 0,
            filter: String::new(),
            compiled: Ok(Filter::default()),
            follow: true,
            selected: None,
            scroll: 0,
        }
    }

    /// Indices into `rows` that match the filter. An invalid filter shows everything.
    pub fn visible(&self) -> Vec<usize> {
        match &self.compiled {
            Ok(filter) if !filter.is_empty() => self
                .rows
                .iter()
                .enumerate()
                .filter(|(_, row)| filter.matches(&row.subject()))
                .map(|(i, _)| i)
                .collect(),
            _ => (0..self.rows.len()).collect(),
        }
    }

    pub fn filter_error(&self) -> Option<&str> {
        self.compiled.as_ref().err().map(String::as_str)
    }

    fn set_filter(&mut self, text: String) {
        self.compiled = Filter::parse(&text, fmt::now_ms());
        self.filter = text;
    }

    /// Position of the selected row within `visible`.
    pub fn selected_position(&self, visible: &[usize]) -> Option<usize> {
        if visible.is_empty() {
            return None;
        }
        if self.follow {
            return Some(visible.len() - 1);
        }
        let found = self
            .selected
            .and_then(|id| visible.iter().position(|&i| self.rows[i].id() == id));
        // The selected record was evicted or filtered out: fall back to the top.
        Some(found.unwrap_or(0))
    }

    pub fn selected_row(&self) -> Option<&Row> {
        let visible = self.visible();
        self.selected_position(&visible)
            .map(|pos| &self.rows[visible[pos]])
    }

    fn move_selection(&mut self, delta: isize) {
        let visible = self.visible();
        let Some(current) = self.selected_position(&visible) else {
            return;
        };
        let last = visible.len() - 1;
        let target = current.saturating_add_signed(delta).min(last);
        self.select_position(&visible, target);
    }

    fn select_position(&mut self, visible: &[usize], position: usize) {
        if visible.is_empty() {
            return;
        }
        self.follow = position == visible.len() - 1;
        self.selected = Some(self.rows[visible[position]].id());
    }

    fn push(&mut self, record: Record) {
        if self.rows.len() == BUFFER_CAPACITY {
            self.rows.pop_front();
            self.scroll = self.scroll.saturating_sub(1);
        }
        self.rows.push_back(Row::new(record));
        self.received += 1;
    }
}

#[derive(Debug, Clone)]
pub struct DetailView {
    pub record: Record,
    pub key: Option<Rendered>,
    pub value: Option<Rendered>,
    pub scroll: u16,
}

impl DetailView {
    fn new(record: Record) -> Self {
        let key = record
            .key
            .as_deref()
            .map(|k| kaffy_schema::render(k, record.key_decoded.as_ref()));
        let value = record
            .value
            .as_deref()
            .map(|v| kaffy_schema::render(v, record.value_decoded.as_ref()));
        Self {
            key,
            value,
            record,
            scroll: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AppState {
    pub profile: String,
    pub read_only: bool,
    pub prod: bool,
    pub screen: Screen,
    pub connection: Connection,
    pub topics: Option<Vec<TopicInfo>>,
    pub topic_filter: String,
    /// The profile's `topics` patterns; other topics are never shown.
    pub topic_scope: NameFilter,
    pub topic_table: TableState,
    pub tail: Option<TailView>,
    pub detail: Option<DetailView>,
    pub input: Option<Input>,
    pub flash: Option<Flash>,
    pub should_quit: bool,
    pub groups: GroupsView,
    pub group_detail: Option<GroupDetailView>,
    pub topic_config: Option<TopicConfigView>,
    pub governance: Option<GovernanceView>,
    pub schemas: SchemasView,
    pub subject: Option<SubjectView>,
    pub brokers: BrokersView,
    pub connect: ConnectView,
    pub connector: Option<ConnectorView>,
    pub keymap: Keymap,
    pub palette: Option<Palette>,
    pub dialog: Option<Dialog>,
    pub show_help: bool,
    wizard: Option<Wizard>,
    editing: Option<Editing>,
    next_session: u64,
    next_request: u64,
}

impl GovernanceView {
    pub fn rules(&self) -> &[AccessRule] {
        match self.answer.as_ref().and_then(|a| a.access.as_ref()) {
            Some(Ok(rules)) => rules,
            _ => &[],
        }
    }

    pub fn audit(&self) -> Option<&AuditLog> {
        self.answer.as_ref()?.audit.as_ref()?.as_ref().ok()
    }
}

impl AppState {
    pub fn new(profile: impl Into<String>, read_only: bool, prod: bool) -> Self {
        Self {
            profile: profile.into(),
            read_only,
            prod,
            screen: Screen::Topics,
            connection: Connection::Connecting,
            topics: None,
            topic_filter: String::new(),
            topic_scope: NameFilter::default(),
            topic_table: TableState::default().with_selected(0),
            tail: None,
            detail: None,
            input: None,
            flash: None,
            should_quit: false,
            groups: GroupsView::default(),
            group_detail: None,
            topic_config: None,
            governance: None,
            schemas: SchemasView::default(),
            subject: None,
            brokers: BrokersView::default(),
            connect: ConnectView::default(),
            connector: None,
            keymap: Keymap::default(),
            palette: None,
            dialog: None,
            show_help: false,
            wizard: None,
            editing: None,
            next_session: 0,
            next_request: 0,
        }
    }

    pub fn visible_topics(&self) -> Vec<&TopicInfo> {
        let needle = self.topic_filter.to_lowercase();
        self.topics
            .iter()
            .flatten()
            .filter(|t| t.name.to_lowercase().contains(&needle))
            .collect()
    }

    pub fn flash_info(&mut self, text: impl Into<String>) {
        self.flash = Some(Flash {
            text: text.into(),
            error: false,
            at: Instant::now(),
        });
    }

    pub fn flash_error(&mut self, text: impl Into<String>) {
        self.flash = Some(Flash {
            text: text.into(),
            error: true,
            at: Instant::now(),
        });
    }

    /// Applies a worker event; some ask for a follow-up request.
    pub fn on_event(&mut self, event: Event) -> Option<Effect> {
        match event {
            Event::Metadata {
                brokers,
                mut topics,
            } => {
                self.connection = Connection::Connected { brokers };
                topics.retain(|t| self.topic_scope.matches(&t.name));
                self.topics = Some(topics);
                self.clamp_topic_selection();
            }
            Event::Cluster(cluster) => {
                self.brokers.refresh.answered();
                self.connection = Connection::Connected {
                    brokers: cluster.brokers.len(),
                };
                self.brokers.cluster = Some(cluster);
                self.brokers.clamp_selection();
            }
            Event::TailStarted {
                session,
                partitions,
            } => {
                if let Some(tail) = self.tail.as_mut().filter(|t| t.session == session) {
                    tail.partitions = Some(partitions);
                }
            }
            Event::Record { session, record } => {
                if let Some(tail) = self.tail.as_mut().filter(|t| t.session == session) {
                    tail.push(*record);
                }
            }
            Event::TailPage { session, waiting } => {
                if let Some(tail) = self.tail.as_mut().filter(|t| t.session == session) {
                    tail.waiting = waiting;
                }
            }
            Event::Groups(mut list) => {
                self.groups.refresh.answered();
                list.retain(|g| self.groups.scope.matches(&g.name));
                for group in &list {
                    if let Some(lag) = group.lag {
                        self.groups.record_lag(&group.name, lag);
                    }
                }
                self.groups.list = Some(list);
                self.groups.clamp_selection();
            }
            Event::GroupDetail(detail) => {
                if let Some(view) = self.group_detail.as_mut().filter(|v| v.name == detail.name) {
                    view.refresh.answered();
                    let lag = detail.total_lag();
                    view.detail = Some(detail);
                    let name = view.name.clone();
                    self.groups.record_lag(&name, lag);
                }
            }
            Event::ResetPlan(plan) => {
                if self.pending(Operation::PlanReset) {
                    let mut confirm = Confirm::new(self.prod, &plan.group);
                    if !matches!(
                        plan.state,
                        kaffy_kafka::GroupState::Empty | kaffy_kafka::GroupState::Dead
                    ) {
                        confirm = confirm.blocked(format!(
                            "{} is {}: stop its consumers before resetting offsets",
                            plan.group,
                            plan.state.label()
                        ));
                    }
                    self.dialog = Some(Dialog::ResetPlan { plan, confirm });
                }
            }
            Event::ResetApplied { group, partitions } => {
                if self.pending(Operation::ApplyReset) {
                    self.dialog = None;
                }
                self.flash_info(format!("reset {partitions} partition(s) of {group}"));
                if let Some(view) = self.group_detail.as_mut() {
                    view.refresh.expire();
                }
            }
            Event::Produced {
                topic,
                partition,
                offset,
                ..
            } => {
                if self.pending(Operation::Produce) {
                    self.dialog = None;
                }
                self.flash_info(format!(
                    "produced to {topic} partition {partition} at offset {offset}"
                ));
            }
            Event::ReplayPlan(plan) => {
                if self.pending(Operation::PlanReplay) {
                    let filter = self
                        .tail
                        .as_ref()
                        .filter(|t| t.filter_error().is_none() && !t.filter.trim().is_empty())
                        .map(|t| t.filter.clone());
                    let confirm = Confirm::new(self.prod, &plan.target);
                    self.dialog = Some(Dialog::ReplayPlan {
                        plan,
                        filter,
                        confirm,
                    });
                }
            }
            Event::ReplayProgress(update) => {
                if let Some(Dialog::ReplayProgress { progress, .. }) = self.dialog.as_mut() {
                    if progress.id == update.id {
                        *progress = update;
                        return None;
                    }
                }
                if update.done {
                    match &update.error {
                        Some(e) => self.flash_error(format!("replay stopped: {e}")),
                        None => self.flash_info(format!(
                            "replay finished: {} message(s) produced",
                            update.produced
                        )),
                    }
                }
            }
            Event::Connectors(cluster) => {
                self.connect.refresh.answered();
                self.connect.error = None;
                self.connect.cluster = Some(cluster);
                self.connect.clamp_selection();
            }
            Event::ConnectorDetail(connector) => {
                if let Some(view) = self.connector.as_mut().filter(|v| v.name == connector.name) {
                    view.refresh.answered();
                    let len = connector.tasks.len();
                    let selected = view.table.selected().unwrap_or(0);
                    view.table.select(Some(selected.min(len.saturating_sub(1))));
                    view.connector = Some(connector);
                }
            }
            Event::ConnectorPlan(plan) => {
                if self.pending(Operation::PlanConnectorAction) {
                    let mut confirm = Confirm::new(self.prod, &plan.connector.name);
                    if let Some(reason) = &plan.nothing_to_do {
                        confirm = confirm.blocked(format!("Nothing to do: {reason}."));
                    }
                    self.dialog = Some(Dialog::ConnectorPlan { plan, confirm });
                }
            }
            Event::ConnectorChanged {
                connector,
                action,
                steps,
            } => {
                self.close_pending(Operation::ApplyConnectorPlan);
                self.flash_info(match action {
                    ConnectorAction::Pause => format!("paused {connector}"),
                    ConnectorAction::Resume => format!("resumed {connector}"),
                    ConnectorAction::Restart { .. } => {
                        format!("restarted {connector} ({steps} restart(s) requested)")
                    }
                    ConnectorAction::RestartTask(id) => {
                        format!("restarted task {id} of {connector}")
                    }
                });
                // Workers apply changes asynchronously; look again soon.
                self.connect.refresh.expire();
                if let Some(view) = self.connector.as_mut() {
                    view.refresh.expire();
                }
            }
            Event::Failed { operation, message } => {
                match operation {
                    Operation::ListConnectors => {
                        self.connect.refresh.answered();
                        // Shown in place of the list rather than flashed on every refresh.
                        if self.screen == Screen::Connectors {
                            self.connect.error = Some(message);
                            return None;
                        }
                    }
                    Operation::DescribeConnector => {
                        if let Some(view) = self.connector.as_mut() {
                            view.refresh.answered();
                        }
                    }
                    Operation::DescribeCluster => self.brokers.refresh.answered(),
                    Operation::ListGroups => self.groups.refresh.answered(),
                    Operation::DescribeGroup => {
                        if let Some(view) = self.group_detail.as_mut() {
                            view.refresh.answered();
                        }
                    }
                    _ => {}
                }
                if self.pending(operation) {
                    self.dialog = None;
                }
                if let Some(Dialog::ReplayProgress { progress, .. }) = self.dialog.as_mut() {
                    if operation == Operation::Replay {
                        progress.done = true;
                        progress.error = Some(message.clone());
                    }
                }
                self.flash_error(message);
            }
            Event::Error(message) => self.flash_error(message),
            Event::TopicCreated { name } => {
                self.close_pending(Operation::CreateTopic);
                if self.topic_scope.matches(&name) {
                    self.flash_info(format!("created topic {name}"));
                } else {
                    self.flash_info(format!(
                        "created topic {name}; it is hidden by this profile's topics patterns"
                    ));
                }
                return Some(Effect::Kafka(Command::ListTopics));
            }
            Event::TopicDeleted { name } => {
                self.close_pending(Operation::DeleteTopic);
                self.flash_info(format!("deleted topic {name}"));
                return Some(Effect::Kafka(Command::ListTopics));
            }
            Event::TopicConfig { topic, entries } => {
                if let Some(view) = self.topic_config.as_mut().filter(|v| v.topic == topic) {
                    view.entries = Some(entries);
                    let len = view.entries.as_ref().map_or(0, Vec::len);
                    let selected = view.table.selected().unwrap_or(0);
                    view.table.select(Some(selected.min(len.saturating_sub(1))));
                }
            }
            Event::Governance(answer) => {
                if let Some(view) = self.governance.as_mut().filter(|v| v.topic == answer.topic) {
                    let selected = view.table.selected().unwrap_or(0);
                    view.answer = Some(*answer);
                    let rules = view.rules().len();
                    view.table
                        .select(Some(selected.min(rules.saturating_sub(1))));
                    view.audit_offset = 0;
                }
            }
            Event::TopicConfigAltered { topic, changed } => {
                self.close_pending(Operation::AlterTopicConfig);
                self.flash_info(format!("changed {changed} setting(s) of {topic}"));
                return Some(Effect::Kafka(Command::DescribeTopicConfig(topic)));
            }
            Event::DeleteRecordsPlan(plan) => {
                if self.pending(Operation::PlanDeleteRecords) {
                    let confirm = Confirm::typed(&plan.topic);
                    self.dialog = Some(Dialog::DeleteRecords { plan, confirm });
                }
            }
            Event::RecordsDeleted { topic, records } => {
                self.close_pending(Operation::DeleteRecords);
                self.flash_info(format!("deleted {records} record(s) from {topic}"));
            }
            Event::Subjects(list) => {
                self.schemas.list = Some(list);
                self.schemas.clamp_selection();
            }
            Event::SubjectDetail {
                subject,
                versions,
                compatibility,
            } => {
                let view = self.subject.as_mut().filter(|v| v.subject == subject)?;
                view.table.select(Some(versions.len().saturating_sub(1)));
                view.versions = Some(versions);
                view.compatibility = Some(compatibility);
                return self.fetch_shown_versions();
            }
            Event::SchemaVersion(schema) => {
                if let Some(view) = self
                    .subject
                    .as_mut()
                    .filter(|v| v.subject == schema.subject)
                {
                    view.schemas.insert(schema.version, schema);
                }
            }
            Event::SchemaChecked {
                subject,
                schema_type,
                schema,
                compatibility,
            } => {
                if self.pending(Operation::CheckSchema) {
                    let latest = self
                        .subject
                        .as_ref()
                        .filter(|v| v.subject == subject)
                        .and_then(|v| v.latest())
                        .map(|l| l.schema.clone());
                    let diff = schemas::diff(schema_type, latest.as_deref().unwrap_or(""), &schema);
                    let mut confirm = Confirm::new(self.prod, &subject);
                    if !compatibility.compatible {
                        confirm = confirm.blocked(
                            "The registry would reject this schema; fix it and try again.",
                        );
                    }
                    self.dialog = Some(Dialog::RegisterSchema {
                        subject,
                        schema_type,
                        schema,
                        is_new: latest.is_none(),
                        diff,
                        compatibility,
                        confirm,
                    });
                }
            }
            Event::SchemaRegistered {
                subject,
                id,
                version,
            } => {
                self.close_pending(Operation::RegisterSchema);
                self.flash_info(format!(
                    "registered {subject} version {version} (schema id {id})"
                ));
                return Some(match &self.subject {
                    Some(view) if view.subject == subject => {
                        Effect::Kafka(Command::DescribeSubject(subject))
                    }
                    _ => Effect::Kafka(Command::ListSubjects),
                });
            }
        }
        None
    }

    /// Fetches the selected version, and the one before it in diff mode, if not cached.
    fn fetch_shown_versions(&mut self) -> Option<Effect> {
        let view = self.subject.as_ref()?;
        let mut wanted = vec![view.selected_version()?];
        if view.diff {
            wanted.extend(view.previous_version());
        }
        let effects: Vec<Effect> = wanted
            .into_iter()
            .filter(|v| !view.schemas.contains_key(v))
            .map(|v| {
                Effect::Kafka(Command::FetchSchema {
                    subject: view.subject.clone(),
                    version: Some(v),
                })
            })
            .collect();
        match effects.len() {
            0 => None,
            1 => effects.into_iter().next(),
            _ => Some(Effect::Many(effects)),
        }
    }

    fn close_pending(&mut self, operation: Operation) {
        if self.pending(operation) {
            self.dialog = None;
        }
    }

    /// Whether a dialog is waiting for `operation`.
    fn pending(&self, operation: Operation) -> bool {
        matches!(&self.dialog, Some(Dialog::Pending { operation: op, .. }) if *op == operation)
    }

    pub fn update(&mut self, action: Action) -> Option<Effect> {
        match action {
            Action::Quit => {
                self.should_quit = true;
                None
            }
            Action::Tick => {
                if self
                    .flash
                    .as_ref()
                    .is_some_and(|f| f.at.elapsed() > FLASH_TTL)
                {
                    self.flash = None;
                }
                self.refresh_groups_if_due()
            }
            Action::DialogKey(_)
            | Action::DialogEnter
            | Action::DialogBackspace
            | Action::DialogCancel => self.update_dialog(action),
            Action::Edited(text) => self.edited(text),
            Action::ToggleHelp => {
                self.show_help = !self.show_help;
                None
            }
            Action::ShowTopics => self.show_topics(),
            Action::ShowGroups => self.show_groups(),
            Action::ShowSchemas => self.show_schemas(),
            Action::ShowBrokers => self.show_brokers(),
            Action::ShowConnect => self.show_connect(),
            Action::OpenPalette => {
                self.show_help = false;
                self.palette = Some(Palette::default());
                None
            }
            Action::Palette(key) => self.update_palette(key),
            Action::GoTo(target) => self.go_to(target),
            Action::BeginInput(kind) => {
                let current = match kind {
                    InputKind::Filter => self.filter().to_owned(),
                    InputKind::ReplayTarget => match &self.wizard {
                        Some(Wizard::Replay { source, .. }) => source.clone(),
                        _ => String::new(),
                    },
                    InputKind::ReplayStart => "beginning".to_owned(),
                    InputKind::ReplayEnd => "now".to_owned(),
                    InputKind::NewTopicPartitions => "3".to_owned(),
                    InputKind::NewTopicReplication => match self.connection {
                        Connection::Connected { brokers } => brokers.clamp(1, 3).to_string(),
                        Connection::Connecting => "1".to_owned(),
                    },
                    _ => String::new(),
                };
                self.input = Some(Input {
                    kind,
                    buffer: current.clone(),
                    previous: current,
                });
                None
            }
            Action::InputChar(c) => {
                let input = self.input.as_mut()?;
                input.buffer.push(c);
                self.sync_live_filter();
                None
            }
            Action::InputBackspace => {
                let input = self.input.as_mut()?;
                input.buffer.pop();
                self.sync_live_filter();
                None
            }
            Action::InputCancel => {
                let input = self.input.take()?;
                if input.kind == InputKind::Filter {
                    self.set_filter(input.previous);
                }
                self.wizard = None;
                None
            }
            Action::InputSubmit => self.submit_input(),
            _ => match self.screen {
                Screen::Topics => self.update_topics(action),
                Screen::Messages => self.update_messages(action),
                Screen::Detail => self.update_detail(action),
                Screen::Groups => self.update_groups(action),
                Screen::GroupDetail => self.update_group_detail(action),
                Screen::TopicConfig => self.update_topic_config(action),
                Screen::Governance => self.update_governance(action),
                Screen::Schemas => self.update_schemas(action),
                Screen::SchemaDetail => self.update_subject(action),
                Screen::Brokers => self.update_brokers(action),
                Screen::Connectors => self.update_connectors(action),
                Screen::ConnectorDetail => self.update_connector(action),
            },
        }
    }

    fn update_governance(&mut self, action: Action) -> Option<Effect> {
        let view = self.governance.as_mut()?;
        let len = view.rules().len();
        let last_audit = view
            .audit()
            .map_or(0, |a| a.entries.len().saturating_sub(1));
        let selected = view.table.selected().unwrap_or(0);
        let mut select = |i: usize| view.table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::PageUp => view.audit_offset = view.audit_offset.saturating_sub(10),
            Action::PageDown => view.audit_offset = (view.audit_offset + 10).min(last_audit),
            Action::Refresh => {
                return Some(Effect::Kafka(Command::DescribeGovernance(
                    view.topic.clone(),
                )));
            }
            Action::Back => {
                self.governance = None;
                self.screen = Screen::Topics;
            }
            _ => {}
        }
        None
    }

    fn update_topic_config(&mut self, action: Action) -> Option<Effect> {
        let view = self.topic_config.as_mut()?;
        let len = view.entries.as_ref().map_or(0, Vec::len);
        let selected = view.table.selected().unwrap_or(0);
        let mut select = |i: usize| view.table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::PageUp => select(selected.saturating_sub(10)),
            Action::PageDown => select(selected + 10),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::Refresh => {
                return Some(Effect::Kafka(Command::DescribeTopicConfig(
                    view.topic.clone(),
                )));
            }
            Action::Back => {
                self.topic_config = None;
                self.governance = None;
                self.screen = Screen::Topics;
            }
            Action::Open => {
                let entry = view.entries.as_ref()?.get(selected)?.clone();
                let topic = view.topic.clone();
                if entry.read_only {
                    self.flash_error(format!("{} is read-only", entry.name));
                    return None;
                }
                if !self.check_writable("changing configs") {
                    return None;
                }
                self.wizard = Some(Wizard::ConfigEdit {
                    topic,
                    name: entry.name.clone(),
                    old: entry.value.clone(),
                });
                self.input = Some(Input {
                    kind: InputKind::ConfigValue,
                    buffer: entry.value.clone().unwrap_or_default(),
                    previous: String::new(),
                });
            }
            Action::ResetConfig => {
                let entry = view.entries.as_ref()?.get(selected)?.clone();
                let topic = view.topic.clone();
                if entry.source != ConfigSource::Topic {
                    self.flash_info(format!(
                        "{} is not set on this topic; it already uses the inherited value",
                        entry.name
                    ));
                    return None;
                }
                if !self.check_writable("changing configs") {
                    return None;
                }
                let confirm = Confirm::new(self.prod, &topic);
                self.dialog = Some(Dialog::ConfigChange {
                    topic,
                    name: entry.name,
                    old: entry.value,
                    new: None,
                    confirm,
                });
            }
            _ => {}
        }
        None
    }

    fn show_topics(&mut self) -> Option<Effect> {
        match self.screen {
            Screen::Topics => None,
            Screen::Messages | Screen::Detail => self.leave_tail(Screen::Topics),
            Screen::Groups
            | Screen::GroupDetail
            | Screen::TopicConfig
            | Screen::Governance
            | Screen::Schemas
            | Screen::SchemaDetail
            | Screen::Brokers
            | Screen::Connectors
            | Screen::ConnectorDetail => {
                self.group_detail = None;
                self.topic_config = None;
                self.governance = None;
                self.subject = None;
                self.connector = None;
                self.screen = Screen::Topics;
                Some(Effect::Kafka(Command::ListTopics))
            }
        }
    }

    fn show_groups(&mut self) -> Option<Effect> {
        let leave = match self.screen {
            Screen::Groups => return None,
            Screen::Messages | Screen::Detail => self.leave_tail(Screen::Groups),
            Screen::Topics
            | Screen::GroupDetail
            | Screen::TopicConfig
            | Screen::Governance
            | Screen::Schemas
            | Screen::SchemaDetail
            | Screen::Brokers
            | Screen::Connectors
            | Screen::ConnectorDetail => None,
        };
        self.topic_config = None;
        self.governance = None;
        self.subject = None;
        self.connector = None;
        self.screen = Screen::Groups;
        self.group_detail = None;
        self.groups.refresh.sent();
        let list = Effect::Kafka(Command::ListGroups);
        Some(match leave {
            Some(stop) => Effect::Many(vec![stop, list]),
            None => list,
        })
    }

    fn update_palette(&mut self, key: PaletteKey) -> Option<Effect> {
        let palette = self.palette.as_mut()?;
        match key {
            PaletteKey::Char(c) => {
                palette.query.push(c);
                palette.selected = 0;
            }
            PaletteKey::Backspace => {
                palette.query.pop();
                palette.selected = 0;
            }
            PaletteKey::Up => palette.selected = palette.selected.saturating_sub(1),
            PaletteKey::Down => palette.selected += 1,
            PaletteKey::Cancel => self.palette = None,
            PaletteKey::Submit => {
                let palette = self.palette.take()?;
                let chosen = palette::matches(self, &palette.query)
                    .into_iter()
                    .nth(palette.selected)?;
                return match chosen.entry {
                    Entry::Command(_) => {
                        let command = chosen.entry.command()?;
                        self.update((command.action)())
                    }
                    Entry::Go(target) => self.update(Action::GoTo(target)),
                };
            }
        }
        let len = palette::matches(self, &self.palette.as_ref()?.query)
            .len()
            .min(palette::MAX_RESULTS);
        let palette = self.palette.as_mut()?;
        palette.selected = palette.selected.min(len.saturating_sub(1));
        None
    }

    /// Leaves the current screen and opens `target`.
    fn go_to(&mut self, target: Target) -> Option<Effect> {
        let leave = match self.screen {
            Screen::Messages | Screen::Detail => self.leave_tail(Screen::Topics),
            _ => None,
        };
        self.topic_config = None;
        self.governance = None;
        self.group_detail = None;
        self.subject = None;
        self.connector = None;
        let open = match target {
            Target::Topic(name) => {
                // Keep the list in step, so going back lands on this topic.
                self.topic_filter.clear();
                if let Some(i) = self.visible_topics().iter().position(|t| t.name == name) {
                    self.topic_table.select(Some(i));
                }
                self.screen = Screen::Messages;
                self.start_tail(name, DEFAULT_START)
            }
            Target::Group(name) => {
                self.groups.filter.clear();
                self.open_group(name)
            }
            Target::Subject(name) => {
                self.schemas.filter.clear();
                self.open_subject(name)
            }
            Target::Connector(name) => {
                self.connect.filter.clear();
                self.open_connector(name)
            }
        };
        Some(match leave {
            Some(stop) => Effect::Many(vec![stop, open]),
            None => open,
        })
    }

    fn show_brokers(&mut self) -> Option<Effect> {
        let leave = match self.screen {
            Screen::Brokers => return None,
            Screen::Messages | Screen::Detail => self.leave_tail(Screen::Brokers),
            _ => None,
        };
        self.topic_config = None;
        self.governance = None;
        self.group_detail = None;
        self.subject = None;
        self.connector = None;
        self.screen = Screen::Brokers;
        self.brokers.refresh.sent();
        let describe = Effect::Kafka(Command::DescribeCluster);
        Some(match leave {
            Some(stop) => Effect::Many(vec![stop, describe]),
            None => describe,
        })
    }

    fn update_brokers(&mut self, action: Action) -> Option<Effect> {
        let len = self
            .brokers
            .cluster
            .as_ref()
            .map_or(0, |c| c.problems().len());
        let selected = self.brokers.table.selected().unwrap_or(0);
        let table = &mut self.brokers.table;
        let mut select = |i: usize| table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::PageUp => select(selected.saturating_sub(10)),
            Action::PageDown => select(selected + 10),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::Refresh => {
                self.brokers.refresh.sent();
                return Some(Effect::Kafka(Command::DescribeCluster));
            }
            Action::Back => return self.show_topics(),
            _ => {}
        }
        None
    }

    fn show_schemas(&mut self) -> Option<Effect> {
        let leave = match self.screen {
            Screen::Schemas => return None,
            Screen::Messages | Screen::Detail => self.leave_tail(Screen::Schemas),
            _ => None,
        };
        self.topic_config = None;
        self.governance = None;
        self.group_detail = None;
        self.subject = None;
        self.connector = None;
        self.screen = Screen::Schemas;
        let list = Effect::Kafka(Command::ListSubjects);
        Some(match leave {
            Some(stop) => Effect::Many(vec![stop, list]),
            None => list,
        })
    }

    fn update_schemas(&mut self, action: Action) -> Option<Effect> {
        let len = self.schemas.visible().len();
        let selected = self.schemas.table.selected().unwrap_or(0);
        let table = &mut self.schemas.table;
        let mut select = |i: usize| table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::PageUp => select(selected.saturating_sub(10)),
            Action::PageDown => select(selected + 10),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::Refresh => return Some(Effect::Kafka(Command::ListSubjects)),
            Action::Back if !self.schemas.filter.is_empty() => self.set_filter(String::new()),
            Action::Back => return self.show_topics(),
            Action::Open => {
                let subject = self.schemas.selected()?.subject.clone();
                return Some(self.open_subject(subject));
            }
            Action::NewSubject => {
                if !self.check_writable("registering schemas") {
                    return None;
                }
                self.wizard = Some(Wizard::NewSubject);
                return self.update(Action::BeginInput(InputKind::SubjectName));
            }
            _ => {}
        }
        None
    }

    fn open_subject(&mut self, subject: String) -> Effect {
        self.subject = Some(SubjectView::new(subject.clone()));
        self.screen = Screen::SchemaDetail;
        Effect::Kafka(Command::DescribeSubject(subject))
    }

    fn update_subject(&mut self, action: Action) -> Option<Effect> {
        let view = self.subject.as_mut()?;
        let len = view.versions.as_ref().map_or(0, Vec::len);
        let selected = view.table.selected().unwrap_or(len.saturating_sub(1));
        let select = |view: &mut SubjectView, i: usize| {
            view.table.select(Some(i.min(len.saturating_sub(1))));
            view.scroll = 0;
        };
        match action {
            Action::Up => select(view, selected.saturating_sub(1)),
            Action::Down => select(view, selected + 1),
            Action::Top => select(view, 0),
            Action::Bottom => select(view, len),
            Action::PageDown => view.scroll = view.scroll.saturating_add(10),
            Action::PageUp => view.scroll = view.scroll.saturating_sub(10),
            Action::ToggleDiff => {
                view.diff = !view.diff;
                view.scroll = 0;
            }
            Action::Refresh => {
                return Some(Effect::Kafka(Command::DescribeSubject(
                    view.subject.clone(),
                )));
            }
            Action::Back => {
                self.subject = None;
                self.screen = Screen::Schemas;
                return Some(Effect::Kafka(Command::ListSubjects));
            }
            Action::EditSchema => {
                let Some(latest) = view.latest().cloned() else {
                    self.flash_error("the latest version is still loading");
                    return None;
                };
                if !self.check_writable("registering schemas") {
                    return None;
                }
                let template =
                    kaffy_schema::pretty_schema(latest.schema_type, &latest.schema) + "\n";
                self.editing = Some(Editing {
                    template: template.clone(),
                    fresh: false,
                    purpose: EditPurpose::Schema {
                        subject: latest.subject,
                        schema_type: latest.schema_type,
                    },
                });
                return Some(Effect::Edit { template });
            }
            _ => return None,
        }
        self.fetch_shown_versions()
    }

    fn show_connect(&mut self) -> Option<Effect> {
        let leave = match self.screen {
            Screen::Connectors => return None,
            Screen::Messages | Screen::Detail => self.leave_tail(Screen::Connectors),
            _ => None,
        };
        self.topic_config = None;
        self.governance = None;
        self.group_detail = None;
        self.subject = None;
        self.connector = None;
        self.screen = Screen::Connectors;
        self.connect.refresh.sent();
        let list = Effect::Kafka(Command::ListConnectors);
        Some(match leave {
            Some(stop) => Effect::Many(vec![stop, list]),
            None => list,
        })
    }

    fn update_connectors(&mut self, action: Action) -> Option<Effect> {
        let len = self.connect.visible().len();
        let selected = self.connect.table.selected().unwrap_or(0);
        let table = &mut self.connect.table;
        let mut select = |i: usize| table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::PageUp => select(selected.saturating_sub(10)),
            Action::PageDown => select(selected + 10),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::Refresh => {
                self.connect.refresh.sent();
                return Some(Effect::Kafka(Command::ListConnectors));
            }
            Action::Back if !self.connect.filter.is_empty() => self.set_filter(String::new()),
            Action::Back => return self.show_topics(),
            Action::Open => {
                let name = self.connect.selected()?.name.clone();
                return Some(self.open_connector(name));
            }
            Action::PauseConnector | Action::ResumeConnector | Action::RestartConnector => {
                let connector = self.connect.selected()?.clone();
                return self.begin_connector_action(&connector, action);
            }
            _ => {}
        }
        None
    }

    fn open_connector(&mut self, name: String) -> Effect {
        let mut view = ConnectorView::new(name.clone());
        view.refresh.sent();
        self.connector = Some(view);
        self.screen = Screen::ConnectorDetail;
        Effect::Kafka(Command::DescribeConnector(name))
    }

    fn update_connector(&mut self, action: Action) -> Option<Effect> {
        let view = self.connector.as_mut()?;
        let len = view.connector.as_ref().map_or(0, |c| c.tasks.len());
        let selected = view.table.selected().unwrap_or(0);
        let select = |view: &mut ConnectorView, i: usize| {
            view.table.select(Some(i.min(len.saturating_sub(1))));
        };
        match action {
            Action::Up => select(view, selected.saturating_sub(1)),
            Action::Down => select(view, selected + 1),
            Action::Top => select(view, 0),
            Action::Bottom => select(view, len),
            Action::PageDown => view.scroll = view.scroll.saturating_add(10),
            Action::PageUp => view.scroll = view.scroll.saturating_sub(10),
            Action::Refresh => {
                view.refresh.sent();
                return Some(Effect::Kafka(Command::DescribeConnector(view.name.clone())));
            }
            Action::Back => {
                self.connector = None;
                self.screen = Screen::Connectors;
                self.connect.refresh.sent();
                return Some(Effect::Kafka(Command::ListConnectors));
            }
            Action::PauseConnector
            | Action::ResumeConnector
            | Action::RestartConnector
            | Action::RestartTask => {
                let Some(connector) = view.connector.clone() else {
                    self.flash_error("the connector is still loading");
                    return None;
                };
                if action == Action::RestartTask {
                    let id = view.selected_task()?.id;
                    if !self.check_writable("restarting tasks") {
                        return None;
                    }
                    return Some(
                        self.plan_connector_action(
                            connector.name,
                            ConnectorAction::RestartTask(id),
                        ),
                    );
                }
                return self.begin_connector_action(&connector, action);
            }
            Action::ConnectorGroup => {
                let Some(connector) = view.connector.as_ref() else {
                    self.flash_error("the connector is still loading");
                    return None;
                };
                let Some(group) = connector.group() else {
                    let message = format!(
                        "{} is a {} connector: only sinks read with a consumer group",
                        connector.name,
                        connector.kind.label()
                    );
                    self.flash_error(message);
                    return None;
                };
                return self.go_to(Target::Group(group));
            }
            _ => {}
        }
        None
    }

    /// Pause, resume or restart: checks the profile, asks what to restart, then plans.
    fn begin_connector_action(
        &mut self,
        connector: &kaffy_kafka::Connector,
        action: Action,
    ) -> Option<Effect> {
        if !self.check_writable("changing connectors") {
            return None;
        }
        let name = connector.name.clone();
        let action = match action {
            Action::PauseConnector => ConnectorAction::Pause,
            Action::ResumeConnector => ConnectorAction::Resume,
            Action::RestartConnector => {
                let failed = connector.tasks_in(&ConnectState::Failed)
                    + usize::from(connector.state == ConnectState::Failed);
                self.dialog = Some(Dialog::Choice {
                    title: format!("Restart {name}"),
                    options: vec![
                        ('f', format!("only what failed ({failed} now)")),
                        (
                            'a',
                            format!("the connector and all {} task(s)", connector.tasks.len()),
                        ),
                    ],
                    purpose: ChoicePurpose::RestartScope { connector: name },
                });
                return None;
            }
            _ => return None,
        };
        Some(self.plan_connector_action(name, action))
    }

    fn plan_connector_action(&mut self, connector: String, action: ConnectorAction) -> Effect {
        self.dialog = Some(Dialog::Pending {
            title: format!("Checking {connector}…"),
            operation: Operation::PlanConnectorAction,
        });
        Effect::Kafka(Command::PlanConnectorAction { connector, action })
    }

    fn leave_tail(&mut self, to: Screen) -> Option<Effect> {
        self.tail = None;
        self.detail = None;
        self.screen = to;
        Some(Effect::Kafka(Command::StopTail))
    }

    fn refresh_groups_if_due(&mut self) -> Option<Effect> {
        if self.dialog.is_some() {
            return None;
        }
        match self.screen {
            Screen::Brokers if self.brokers.refresh.due() => {
                self.brokers.refresh.sent();
                Some(Effect::Kafka(Command::DescribeCluster))
            }
            Screen::Groups if self.groups.refresh.due() => {
                self.groups.refresh.sent();
                Some(Effect::Kafka(Command::ListGroups))
            }
            Screen::Connectors if self.connect.refresh.due() => {
                self.connect.refresh.sent();
                Some(Effect::Kafka(Command::ListConnectors))
            }
            Screen::ConnectorDetail => {
                let view = self.connector.as_mut()?;
                if !view.refresh.due() {
                    return None;
                }
                view.refresh.sent();
                Some(Effect::Kafka(Command::DescribeConnector(view.name.clone())))
            }
            Screen::GroupDetail => {
                let view = self.group_detail.as_mut()?;
                if !view.refresh.due() {
                    return None;
                }
                view.refresh.sent();
                Some(Effect::Kafka(Command::DescribeGroup(view.name.clone())))
            }
            _ => None,
        }
    }

    fn update_groups(&mut self, action: Action) -> Option<Effect> {
        let len = self.groups.visible().len();
        let selected = self.groups.table.selected().unwrap_or(0);
        let table = &mut self.groups.table;
        let mut select = |i: usize| table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::PageUp => select(selected.saturating_sub(10)),
            Action::PageDown => select(selected + 10),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::Refresh => {
                self.groups.refresh.sent();
                return Some(Effect::Kafka(Command::ListGroups));
            }
            Action::Back if !self.groups.filter.is_empty() => self.set_filter(String::new()),
            Action::Back => return self.show_topics(),
            Action::Open => {
                let name = self.groups.selected()?.name.clone();
                return Some(self.open_group(name));
            }
            Action::ResetOffsets => {
                let group = self.groups.selected()?.clone();
                return self.begin_reset(group.name, group.topics);
            }
            _ => {}
        }
        None
    }

    fn open_group(&mut self, name: String) -> Effect {
        let mut view = GroupDetailView::new(name.clone());
        view.refresh.sent();
        self.group_detail = Some(view);
        self.screen = Screen::GroupDetail;
        Effect::Kafka(Command::DescribeGroup(name))
    }

    fn update_group_detail(&mut self, action: Action) -> Option<Effect> {
        let view = self.group_detail.as_mut()?;
        let len = view.detail.as_ref().map_or(0, |d| d.partitions.len());
        let selected = view.table.selected().unwrap_or(0);
        let mut select = |i: usize| view.table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(selected.saturating_sub(1)),
            Action::Down => select(selected + 1),
            Action::PageUp => select(selected.saturating_sub(10)),
            Action::PageDown => select(selected + 10),
            Action::Top => select(0),
            Action::Bottom => select(len),
            Action::Refresh => {
                view.refresh.sent();
                return Some(Effect::Kafka(Command::DescribeGroup(view.name.clone())));
            }
            Action::Back => {
                self.group_detail = None;
                self.screen = Screen::Groups;
                self.groups.refresh.sent();
                return Some(Effect::Kafka(Command::ListGroups));
            }
            Action::ResetOffsets => {
                let (name, mut topics) = (view.name.clone(), view.topics());
                // The selected row's topic comes first, as key 1.
                let current = view
                    .detail
                    .as_ref()
                    .and_then(|d| d.partitions.get(selected))
                    .map(|p| p.topic.clone());
                if let Some(i) = current.and_then(|t| topics.iter().position(|x| *x == t)) {
                    let topic = topics.remove(i);
                    topics.insert(0, topic);
                }
                return self.begin_reset(name, topics);
            }
            _ => {}
        }
        None
    }

    /// Writes need a writable profile; says why not otherwise.
    fn check_writable(&mut self, what: &str) -> bool {
        if self.read_only {
            self.flash_error(format!(
                "{what} is disabled: profile {} is read-only (set read_only = false to allow changes)",
                self.profile
            ));
        }
        !self.read_only
    }

    fn begin_reset(&mut self, group: String, topics: Vec<String>) -> Option<Effect> {
        if !self.check_writable("resetting offsets") {
            return None;
        }
        if topics.len() > 1 {
            let mut options = vec![('a', format!("all {} topics", topics.len()))];
            options.extend(
                topics
                    .iter()
                    .take(9)
                    .enumerate()
                    .map(|(i, t)| (char::from(b'1' + i as u8), t.clone())),
            );
            if topics.len() > 9 {
                options.push((
                    '/',
                    format!(
                        "another of its topics… ({} more; type a name)",
                        topics.len() - 9
                    ),
                ));
            }
            self.dialog = Some(Dialog::Choice {
                title: format!("Reset offsets of {group}: which topics?"),
                options,
                purpose: ChoicePurpose::ResetScope { group, topics },
            });
        } else {
            self.choose_reset_target(group, topics.into_iter().next());
        }
        None
    }

    fn choose_reset_target(&mut self, group: String, topic: Option<String>) {
        let scope = topic
            .as_deref()
            .map_or_else(|| "all topics".to_owned(), str::to_owned);
        self.dialog = Some(Dialog::Choice {
            title: format!("Reset {group} on {scope} to:"),
            options: vec![
                (
                    'e',
                    "earliest: reprocess everything still retained".to_owned(),
                ),
                ('l', "latest: skip everything not yet consumed".to_owned()),
                ('t', "a time…".to_owned()),
                ('o', "an offset…".to_owned()),
            ],
            purpose: ChoicePurpose::ResetTarget { group, topic },
        });
    }

    fn plan_reset(
        &mut self,
        group: String,
        topic: Option<String>,
        target: ResetTarget,
    ) -> Option<Effect> {
        self.dialog = Some(Dialog::Pending {
            title: format!("Working out new offsets for {group}…"),
            operation: Operation::PlanReset,
        });
        Some(Effect::Kafka(Command::PlanReset {
            group,
            topic,
            target,
        }))
    }

    fn update_dialog(&mut self, action: Action) -> Option<Effect> {
        let dialog = self.dialog.as_mut()?;
        match (dialog, action) {
            (Dialog::Pending { .. }, _) => None,
            (Dialog::ReplayProgress { progress, .. }, action) => {
                if progress.done {
                    if matches!(action, Action::DialogCancel | Action::DialogEnter) {
                        self.dialog = None;
                    }
                    return None;
                }
                match action {
                    Action::DialogKey('c') => Some(Effect::Kafka(Command::CancelReplay)),
                    // Esc hides the dialog; the replay keeps running and reports when done.
                    Action::DialogCancel => {
                        self.dialog = None;
                        self.flash_info("replay continues in the background");
                        None
                    }
                    _ => None,
                }
            }
            (_, Action::DialogCancel) => {
                if let Some(Dialog::Choice {
                    purpose: ChoicePurpose::TemplateError { .. },
                    ..
                }) = &self.dialog
                {
                    self.flash_info("discarded the edited message");
                }
                self.dialog = None;
                None
            }
            (
                Dialog::Choice {
                    options, purpose, ..
                },
                Action::DialogKey(c),
            ) => {
                if !options.iter().any(|(k, _)| *k == c) {
                    return None;
                }
                let purpose = purpose.clone();
                self.dialog = None;
                self.choose(purpose, c)
            }
            (
                Dialog::ResetPlan { confirm, .. }
                | Dialog::ReplayPlan { confirm, .. }
                | Dialog::ProduceReview { confirm, .. }
                | Dialog::CreateTopic { confirm, .. }
                | Dialog::DeleteTopic { confirm, .. }
                | Dialog::DeleteRecords { confirm, .. }
                | Dialog::ConfigChange { confirm, .. }
                | Dialog::RegisterSchema { confirm, .. }
                | Dialog::ConnectorPlan { confirm, .. },
                action,
            ) => {
                let confirmed = match action {
                    Action::DialogKey(c) => confirm.key(c),
                    Action::DialogEnter => confirm.enter(),
                    Action::DialogBackspace => {
                        confirm.backspace();
                        false
                    }
                    _ => false,
                };
                if confirmed { self.confirmed() } else { None }
            }
            _ => None,
        }
    }

    fn choose(&mut self, purpose: ChoicePurpose, c: char) -> Option<Effect> {
        match purpose {
            ChoicePurpose::ResetScope { group, topics } => {
                let topic = match c {
                    'a' => None,
                    '/' => {
                        self.wizard = Some(Wizard::ResetTopic { group, topics });
                        return self.update(Action::BeginInput(InputKind::ResetTopic));
                    }
                    n => topics
                        .get(usize::from((n as u8).wrapping_sub(b'1')))
                        .cloned(),
                };
                self.choose_reset_target(group, topic);
                None
            }
            ChoicePurpose::ResetTarget { group, topic } => match c {
                'e' => self.plan_reset(group, topic, ResetTarget::Earliest),
                'l' => self.plan_reset(group, topic, ResetTarget::Latest),
                't' | 'o' => {
                    self.wizard = Some(Wizard::Reset { group, topic });
                    let kind = if c == 't' {
                        InputKind::ResetTime
                    } else {
                        InputKind::ResetOffset
                    };
                    self.update(Action::BeginInput(kind))
                }
                _ => None,
            },
            ChoicePurpose::ExportFormat => {
                let format = match c {
                    'j' => ExportFormat::Json,
                    'n' => ExportFormat::Ndjson,
                    _ => ExportFormat::Csv,
                };
                self.export(format)
            }
            ChoicePurpose::NewSubjectType { subject } => {
                let schema_type = match c {
                    'j' => kaffy_kafka::SchemaType::Json,
                    'p' => kaffy_kafka::SchemaType::Protobuf,
                    _ => kaffy_kafka::SchemaType::Avro,
                };
                let template = schemas::skeleton(schema_type, &subject);
                self.editing = Some(Editing {
                    template: template.clone(),
                    fresh: true,
                    purpose: EditPurpose::Schema {
                        subject,
                        schema_type,
                    },
                });
                Some(Effect::Edit { template })
            }
            ChoicePurpose::RestartScope { connector } => Some(self.plan_connector_action(
                connector,
                ConnectorAction::Restart {
                    only_failed: c == 'f',
                },
            )),
            ChoicePurpose::TemplateError { text } => {
                self.editing = Some(Editing {
                    template: text.clone(),
                    fresh: false,
                    purpose: EditPurpose::Produce,
                });
                Some(Effect::Edit { template: text })
            }
        }
    }

    /// The open plan or review was confirmed: send it.
    fn confirmed(&mut self) -> Option<Effect> {
        match self.dialog.take()? {
            Dialog::ResetPlan { plan, .. } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Committing new offsets for {}…", plan.group),
                    operation: Operation::ApplyReset,
                });
                Some(Effect::Kafka(Command::ApplyReset {
                    offsets: plan.offsets(),
                    group: plan.group,
                }))
            }
            Dialog::ReplayPlan { plan, filter, .. } => {
                self.next_request += 1;
                let id = self.next_request;
                let filter = filter
                    .and_then(|text| Filter::parse(&text, fmt::now_ms()).ok())
                    .map(|filter| {
                        RecordFilter::new(move |record: &Record| {
                            filter.matches(&Row::new(record.clone()).subject())
                        })
                    });
                self.dialog = Some(Dialog::ReplayProgress {
                    plan: plan.clone(),
                    progress: kaffy_kafka::ReplayProgress {
                        id,
                        scanned: 0,
                        produced: 0,
                        done: false,
                        error: None,
                    },
                });
                Some(Effect::Kafka(Command::Replay { id, plan, filter }))
            }
            Dialog::ProduceReview { request, .. } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Producing to {}…", request.topic),
                    operation: Operation::Produce,
                });
                Some(Effect::Kafka(Command::Produce(request)))
            }
            Dialog::CreateTopic { spec, .. } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Creating {}…", spec.name),
                    operation: Operation::CreateTopic,
                });
                Some(Effect::Kafka(Command::CreateTopic(spec)))
            }
            Dialog::DeleteTopic { topic, .. } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Deleting {topic}…"),
                    operation: Operation::DeleteTopic,
                });
                Some(Effect::Kafka(Command::DeleteTopic(topic)))
            }
            Dialog::DeleteRecords { plan, .. } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Deleting records from {}…", plan.topic),
                    operation: Operation::DeleteRecords,
                });
                Some(Effect::Kafka(Command::DeleteRecords {
                    offsets: plan.offsets(),
                    topic: plan.topic,
                }))
            }
            Dialog::RegisterSchema {
                subject,
                schema_type,
                schema,
                ..
            } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Registering a new version of {subject}…"),
                    operation: Operation::RegisterSchema,
                });
                Some(Effect::Kafka(Command::RegisterSchema {
                    subject,
                    schema_type,
                    schema,
                }))
            }
            Dialog::ConfigChange {
                topic, name, new, ..
            } => {
                self.dialog = Some(Dialog::Pending {
                    title: format!("Changing {name} of {topic}…"),
                    operation: Operation::AlterTopicConfig,
                });
                Some(Effect::Kafka(Command::AlterTopicConfig {
                    topic,
                    changes: vec![(name, new)],
                }))
            }
            Dialog::ConnectorPlan { plan, .. } => {
                let connector = plan.connector.name;
                self.dialog = Some(Dialog::Pending {
                    title: format!("Updating {connector}…"),
                    operation: Operation::ApplyConnectorPlan,
                });
                Some(Effect::Kafka(Command::ApplyConnectorPlan {
                    connector,
                    action: plan.action,
                    steps: plan.steps,
                }))
            }
            other => {
                self.dialog = Some(other);
                None
            }
        }
    }

    fn begin_produce(&mut self, record: Option<Record>) -> Option<Effect> {
        if !self.check_writable("producing") {
            return None;
        }
        let (template, fresh) = match &record {
            Some(record) => (template::from_record(record), false),
            None => (template::new_message(&self.tail.as_ref()?.topic), true),
        };
        self.editing = Some(Editing {
            template: template.clone(),
            fresh,
            purpose: EditPurpose::Produce,
        });
        Some(Effect::Edit { template })
    }

    fn edited(&mut self, text: String) -> Option<Effect> {
        let editing = self.editing.take()?;
        if let EditPurpose::Schema {
            subject,
            schema_type,
        } = editing.purpose
        {
            if text.trim() == editing.template.trim() {
                self.flash_info("nothing to register: the schema was not changed");
                return None;
            }
            if text.trim().is_empty() {
                self.flash_info("cancelled: the schema was left empty");
                return None;
            }
            self.dialog = Some(Dialog::Pending {
                title: format!("Checking compatibility with {subject}…"),
                operation: Operation::CheckSchema,
            });
            return Some(Effect::Kafka(Command::CheckSchema {
                subject,
                schema_type,
                schema: text,
            }));
        }
        if editing.fresh && text == editing.template {
            self.flash_info("nothing to produce: the template was not changed");
            return None;
        }
        self.next_request += 1;
        match template::parse(&text, self.next_request) {
            Ok(None) => {
                self.flash_info("cancelled: the message was left empty");
                None
            }
            Ok(Some(request)) => {
                let confirm = Confirm::new(self.prod, &request.topic);
                self.dialog = Some(Dialog::ProduceReview { request, confirm });
                None
            }
            Err(error) => {
                self.dialog = Some(Dialog::Choice {
                    title: format!("The message can't be sent: {error}"),
                    options: vec![('e', "edit it again".to_owned())],
                    purpose: ChoicePurpose::TemplateError { text },
                });
                None
            }
        }
    }

    fn begin_replay(&mut self) -> Option<Effect> {
        if !self.check_writable("replaying") {
            return None;
        }
        let source = self.tail.as_ref()?.topic.clone();
        self.wizard = Some(Wizard::Replay {
            source,
            target: None,
            start: None,
        });
        self.update(Action::BeginInput(InputKind::ReplayTarget))
    }

    fn export(&mut self, format: ExportFormat) -> Option<Effect> {
        let tail = self.tail.as_ref()?;
        let records: Vec<&Record> = tail
            .visible()
            .into_iter()
            .map(|i| &tail.rows[i].record)
            .collect();
        if records.is_empty() {
            self.flash_error("nothing to export: no messages are shown");
            return None;
        }
        let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
        let path = format!(
            "kaffy-{}-{stamp}.{}",
            sanitize(&tail.topic),
            format.extension()
        );
        let summary = format!("{} message(s)", records.len());
        Some(Effect::WriteFile {
            contents: export::export(&records, format),
            path,
            summary,
        })
    }

    fn update_topics(&mut self, action: Action) -> Option<Effect> {
        let len = self.visible_topics().len();
        let selected = self.topic_table.selected().unwrap_or(0);
        let select =
            |table: &mut TableState, i: usize| table.select(Some(i.min(len.saturating_sub(1))));
        match action {
            Action::Up => select(&mut self.topic_table, selected.saturating_sub(1)),
            Action::Down => select(&mut self.topic_table, selected + 1),
            Action::PageUp => select(&mut self.topic_table, selected.saturating_sub(10)),
            Action::PageDown => select(&mut self.topic_table, selected + 10),
            Action::Top => select(&mut self.topic_table, 0),
            Action::Bottom => select(&mut self.topic_table, len),
            Action::Refresh => return Some(Effect::Kafka(Command::ListTopics)),
            Action::Back if !self.topic_filter.is_empty() => self.set_filter(String::new()),
            Action::Open => {
                let topic = self.visible_topics().get(selected)?.name.clone();
                self.screen = Screen::Messages;
                self.tail = None;
                return Some(self.start_tail(topic, DEFAULT_START));
            }
            Action::CreateTopic => {
                if !self.check_writable("creating topics") {
                    return None;
                }
                self.wizard = Some(Wizard::CreateTopic {
                    name: None,
                    partitions: None,
                });
                return self.update(Action::BeginInput(InputKind::NewTopicName));
            }
            Action::DeleteTopic => {
                let topic = self.visible_topics().get(selected).map(|t| (*t).clone())?;
                if !self.check_writable("deleting topics") {
                    return None;
                }
                self.dialog = Some(Dialog::DeleteTopic {
                    confirm: Confirm::typed(&topic.name),
                    partitions: topic.partitions.len(),
                    topic: topic.name,
                });
            }
            Action::Truncate => {
                let topic = self.visible_topics().get(selected)?.name.clone();
                if !self.check_writable("deleting records") {
                    return None;
                }
                self.wizard = Some(Wizard::Truncate { topic });
                return self.update(Action::BeginInput(InputKind::TruncateBefore));
            }
            Action::ShowConfig => {
                let topic = self.visible_topics().get(selected)?.name.clone();
                self.topic_config = Some(TopicConfigView {
                    topic: topic.clone(),
                    entries: None,
                    table: TableState::default().with_selected(0),
                });
                self.screen = Screen::TopicConfig;
                return Some(Effect::Kafka(Command::DescribeTopicConfig(topic)));
            }
            Action::ShowGovernance => {
                let topic = self.visible_topics().get(selected)?.name.clone();
                self.governance = Some(GovernanceView {
                    topic: topic.clone(),
                    answer: None,
                    table: TableState::default().with_selected(0),
                    audit_offset: 0,
                });
                self.screen = Screen::Governance;
                return Some(Effect::Kafka(Command::DescribeGovernance(topic)));
            }
            _ => {}
        }
        None
    }

    fn update_messages(&mut self, action: Action) -> Option<Effect> {
        let tail = self.tail.as_mut()?;
        match action {
            Action::Up => tail.move_selection(-1),
            Action::Down => tail.move_selection(1),
            Action::PageUp => tail.move_selection(-20),
            Action::PageDown => tail.move_selection(20),
            Action::Top => {
                let visible = tail.visible();
                tail.select_position(&visible, 0);
            }
            Action::Bottom => tail.follow = true,
            Action::Open => {
                let record = tail.selected_row()?.record.clone();
                self.detail = Some(DetailView::new(record));
                self.screen = Screen::Detail;
            }
            Action::Back if !tail.filter.is_empty() => tail.set_filter(String::new()),
            Action::Back => {
                self.tail = None;
                self.screen = Screen::Topics;
                return Some(Effect::Kafka(Command::StopTail));
            }
            Action::TogglePause if !tail.paused && tail.waiting > 0 => {
                tail.waiting = 0;
                // Pages replace each other, and the new one is read from its top.
                tail.rows.clear();
                tail.scroll = 0;
                tail.follow = false;
                tail.selected = None;
                self.flash_info("reading the next page");
                return Some(Effect::Kafka(Command::NextPage));
            }
            Action::TogglePause => {
                tail.paused = !tail.paused;
                let command = if tail.paused {
                    Command::Pause
                } else {
                    Command::Resume
                };
                return Some(Effect::Kafka(command));
            }
            Action::Seek(start) => {
                let topic = tail.topic.clone();
                return Some(self.restart_tail(topic, start));
            }
            Action::Refresh => {
                let (topic, start) = (tail.topic.clone(), tail.start);
                return Some(self.restart_tail(topic, start));
            }
            Action::CopyKey | Action::CopyValue => {
                let record = tail.selected_row()?.record.clone();
                return copy(&record, action == Action::CopyKey);
            }
            Action::Produce => return self.begin_produce(None),
            Action::EditProduce => {
                let record = tail.selected_row()?.record.clone();
                return self.begin_produce(Some(record));
            }
            Action::Tombstone => {
                let record = tail.selected_row()?.record.clone();
                return self.begin_tombstone(&record);
            }
            Action::Replay => return self.begin_replay(),
            Action::Export => {
                self.dialog = Some(Dialog::Choice {
                    title: format!("Export the {} shown message(s) as:", tail.visible().len()),
                    options: vec![
                        ('j', "JSON (one array)".to_owned()),
                        ('n', "NDJSON (one message per line)".to_owned()),
                        ('c', "CSV".to_owned()),
                    ],
                    purpose: ChoicePurpose::ExportFormat,
                });
            }
            _ => {}
        }
        None
    }

    fn update_detail(&mut self, action: Action) -> Option<Effect> {
        let detail = self.detail.as_mut()?;
        match action {
            Action::Up => detail.scroll = detail.scroll.saturating_sub(1),
            Action::Down => detail.scroll = detail.scroll.saturating_add(1),
            Action::PageUp => detail.scroll = detail.scroll.saturating_sub(20),
            Action::PageDown => detail.scroll = detail.scroll.saturating_add(20),
            Action::Top => detail.scroll = 0,
            Action::Back => {
                self.detail = None;
                self.screen = Screen::Messages;
            }
            Action::CopyKey | Action::CopyValue => {
                return copy(&detail.record, action == Action::CopyKey);
            }
            Action::EditProduce => {
                let record = detail.record.clone();
                return self.begin_produce(Some(record));
            }
            Action::Produce => return self.begin_produce(None),
            Action::Tombstone => {
                let record = detail.record.clone();
                return self.begin_tombstone(&record);
            }
            _ => {}
        }
        None
    }

    /// A null value for the record's key, which compaction treats as a delete.
    fn begin_tombstone(&mut self, record: &Record) -> Option<Effect> {
        if !self.check_writable("producing tombstones") {
            return None;
        }
        let Some(key) = record.key.clone() else {
            self.flash_error("this message has no key; a tombstone needs one");
            return None;
        };
        self.next_request += 1;
        let request = ProduceRequest {
            id: self.next_request,
            topic: record.topic.clone(),
            partition: Some(record.partition),
            key: Some(key),
            value: None,
            headers: Vec::new(),
        };
        let confirm = Confirm::new(self.prod, &request.topic);
        self.dialog = Some(Dialog::ProduceReview { request, confirm });
        None
    }

    fn submit_input(&mut self) -> Option<Effect> {
        let input = self.input.take()?;
        let text = input.buffer.trim();
        let now = fmt::now_ms();
        match (input.kind, self.wizard.take()) {
            (InputKind::ResetTime, Some(Wizard::Reset { group, topic })) => {
                return match fmt::parse_timestamp(text, now) {
                    Some(ms) => self.plan_reset(group, topic, ResetTarget::Timestamp(ms)),
                    None => {
                        self.flash_error(format!("not a time: {text:?}"));
                        None
                    }
                };
            }
            (InputKind::ResetTopic, Some(Wizard::ResetTopic { group, topics })) => {
                // The exact name, or a part of it that only one topic contains.
                let matching: Vec<&String> = match topics.iter().find(|t| *t == text) {
                    Some(exact) => vec![exact],
                    None => topics.iter().filter(|t| t.contains(text)).collect(),
                };
                match matching.as_slice() {
                    [topic] if !text.is_empty() => {
                        let topic = (*topic).clone();
                        self.choose_reset_target(group, Some(topic));
                    }
                    [] | [_] => {
                        self.flash_error(format!("{group} has no offsets on a topic like {text:?}"))
                    }
                    many => self.flash_error(format!(
                        "{text:?} matches {} of {group}'s topics; type more of the name",
                        many.len()
                    )),
                }
                return None;
            }
            (InputKind::ResetOffset, Some(Wizard::Reset { group, topic })) => {
                return match text.parse::<i64>() {
                    Ok(n) if n >= 0 => self.plan_reset(group, topic, ResetTarget::Offset(n)),
                    _ => {
                        self.flash_error(format!("not an offset: {text:?}"));
                        None
                    }
                };
            }
            (InputKind::ReplayTarget, Some(Wizard::Replay { source, .. })) => {
                if text.is_empty() {
                    self.flash_error("replay needs a target topic");
                    return None;
                }
                self.wizard = Some(Wizard::Replay {
                    source,
                    target: Some(text.to_owned()),
                    start: None,
                });
                return self.update(Action::BeginInput(InputKind::ReplayStart));
            }
            (InputKind::ReplayStart, Some(Wizard::Replay { source, target, .. })) => {
                let start = match text {
                    "beginning" | "earliest" | "" => Some(StartAt::Beginning),
                    "end" | "now" | "latest" => Some(StartAt::End),
                    _ => match text.parse::<i64>() {
                        Ok(n) if n >= 0 => Some(StartAt::Offset(n)),
                        _ => fmt::parse_timestamp(text, now).map(StartAt::Timestamp),
                    },
                };
                let Some(start) = start else {
                    self.flash_error(format!(
                        "not a start: {text:?} (beginning, an offset or a time)"
                    ));
                    return None;
                };
                self.wizard = Some(Wizard::Replay {
                    source,
                    target,
                    start: Some(start),
                });
                return self.update(Action::BeginInput(InputKind::ReplayEnd));
            }
            (
                InputKind::ReplayEnd,
                Some(Wizard::Replay {
                    source,
                    target: Some(target),
                    start: Some(start),
                }),
            ) => {
                let end = match text {
                    "now" | "end" | "latest" | "" => Some(ReplayEnd::Now),
                    _ => match text.parse::<i64>() {
                        Ok(n) if n >= 0 => Some(ReplayEnd::Offset(n)),
                        _ => fmt::parse_timestamp(text, now).map(ReplayEnd::Timestamp),
                    },
                };
                let Some(end) = end else {
                    self.flash_error(format!("not an end: {text:?} (now, an offset or a time)"));
                    return None;
                };
                self.dialog = Some(Dialog::Pending {
                    title: format!("Counting messages to replay from {source}…"),
                    operation: Operation::PlanReplay,
                });
                return Some(Effect::Kafka(Command::PlanReplay {
                    source,
                    target,
                    start,
                    end,
                }));
            }
            (InputKind::NewTopicName, Some(Wizard::CreateTopic { .. })) => {
                if text.is_empty() || text.contains(char::is_whitespace) {
                    self.flash_error("a topic name can't be empty or contain spaces");
                    return None;
                }
                if self.topics.iter().flatten().any(|t| t.name == text) {
                    self.flash_error(format!("topic {text} already exists"));
                    return None;
                }
                self.wizard = Some(Wizard::CreateTopic {
                    name: Some(text.to_owned()),
                    partitions: None,
                });
                return self.update(Action::BeginInput(InputKind::NewTopicPartitions));
            }
            (InputKind::NewTopicPartitions, Some(Wizard::CreateTopic { name, .. })) => {
                let Some(partitions) = text.parse::<i32>().ok().filter(|p| *p >= 1) else {
                    self.flash_error(format!("not a partition count: {text:?}"));
                    return None;
                };
                self.wizard = Some(Wizard::CreateTopic {
                    name,
                    partitions: Some(partitions),
                });
                return self.update(Action::BeginInput(InputKind::NewTopicReplication));
            }
            (
                InputKind::NewTopicReplication,
                Some(Wizard::CreateTopic {
                    name: Some(name),
                    partitions: Some(partitions),
                }),
            ) => {
                let Some(replication) = text.parse::<i32>().ok().filter(|r| *r >= 1) else {
                    self.flash_error(format!("not a replication factor: {text:?}"));
                    return None;
                };
                let confirm = Confirm::new(self.prod, &name);
                self.dialog = Some(Dialog::CreateTopic {
                    spec: NewTopic {
                        name,
                        partitions,
                        replication,
                        configs: Vec::new(),
                    },
                    confirm,
                });
                return None;
            }
            (InputKind::TruncateBefore, Some(Wizard::Truncate { topic })) => {
                let before = match text {
                    "end" | "all" | "now" => Some(StartAt::End),
                    _ => match text.parse::<i64>() {
                        Ok(n) if n >= 0 => Some(StartAt::Offset(n)),
                        _ => fmt::parse_timestamp(text, now).map(StartAt::Timestamp),
                    },
                };
                let Some(before) = before else {
                    self.flash_error(format!("not an offset or time: {text:?}"));
                    return None;
                };
                self.dialog = Some(Dialog::Pending {
                    title: format!("Counting records to delete from {topic}…"),
                    operation: Operation::PlanDeleteRecords,
                });
                return Some(Effect::Kafka(Command::PlanDeleteRecords { topic, before }));
            }
            (InputKind::ConfigValue, Some(Wizard::ConfigEdit { topic, name, old })) => {
                if old.as_deref() == Some(text) {
                    self.flash_info(format!("{name} is already {text}"));
                    return None;
                }
                let confirm = Confirm::new(self.prod, &topic);
                self.dialog = Some(Dialog::ConfigChange {
                    topic,
                    name,
                    old,
                    new: Some(text.to_owned()),
                    confirm,
                });
                return None;
            }
            (InputKind::SubjectName, Some(Wizard::NewSubject)) => {
                if text.is_empty() || text.contains(char::is_whitespace) {
                    self.flash_error("a subject name can't be empty or contain spaces");
                    return None;
                }
                if self
                    .schemas
                    .list
                    .iter()
                    .flatten()
                    .any(|s| s.subject == text)
                {
                    self.flash_error(format!(
                        "{text} already exists; open it and press e to add a version"
                    ));
                    return None;
                }
                self.dialog = Some(Dialog::Choice {
                    title: format!("Schema type for {text}:"),
                    options: vec![
                        ('a', "Avro".to_owned()),
                        ('j', "JSON Schema".to_owned()),
                        ('p', "Protobuf".to_owned()),
                    ],
                    purpose: ChoicePurpose::NewSubjectType {
                        subject: text.to_owned(),
                    },
                });
                return None;
            }
            (_, wizard) => self.wizard = wizard,
        }
        let start = match input.kind {
            InputKind::Filter => return None,
            InputKind::SeekOffset => match text.parse::<i64>() {
                Ok(offset) if offset >= 0 => StartAt::Offset(offset),
                _ => {
                    self.flash_error(format!("not an offset: {text:?}"));
                    return None;
                }
            },
            InputKind::SeekTimestamp => match fmt::parse_timestamp(text, fmt::now_ms()) {
                Some(ms) => StartAt::Timestamp(ms),
                None => {
                    self.flash_error(format!("not a time: {text:?}"));
                    return None;
                }
            },
            _ => return None,
        };
        let topic = self.tail.as_ref()?.topic.clone();
        Some(self.restart_tail(topic, start))
    }

    fn start_tail(&mut self, topic: String, start: StartAt) -> Effect {
        self.next_session += 1;
        let session = self.next_session;
        self.tail = Some(TailView::new(topic.clone(), session, start));
        Effect::Kafka(Command::Tail {
            session,
            topic,
            start,
            page: start.reads_history().then_some(PAGE_SIZE),
        })
    }

    /// Like `start_tail` but keeps the filter.
    fn restart_tail(&mut self, topic: String, start: StartAt) -> Effect {
        let filter = self.tail.take().map(|t| t.filter).unwrap_or_default();
        let effect = self.start_tail(topic, start);
        if let Some(tail) = self.tail.as_mut() {
            tail.set_filter(filter);
        }
        self.flash_info(format!("reading from {}", fmt::start_at(start)));
        effect
    }

    /// The filter of the current screen.
    fn filter(&self) -> &str {
        match (self.screen, &self.tail) {
            (Screen::Messages | Screen::Detail, Some(tail)) => &tail.filter,
            (Screen::Groups | Screen::GroupDetail, _) => &self.groups.filter,
            (Screen::Schemas | Screen::SchemaDetail, _) => &self.schemas.filter,
            (Screen::Connectors | Screen::ConnectorDetail, _) => &self.connect.filter,
            _ => &self.topic_filter,
        }
    }

    fn set_filter(&mut self, value: String) {
        match (self.screen, self.tail.as_mut()) {
            (Screen::Messages | Screen::Detail, Some(tail)) => tail.set_filter(value),
            (Screen::Groups | Screen::GroupDetail, _) => {
                self.groups.filter = value;
                self.groups.clamp_selection();
            }
            (Screen::Schemas | Screen::SchemaDetail, _) => {
                self.schemas.filter = value;
                self.schemas.clamp_selection();
            }
            (Screen::Connectors | Screen::ConnectorDetail, _) => {
                self.connect.filter = value;
                self.connect.clamp_selection();
            }
            _ => {
                self.topic_filter = value;
                self.clamp_topic_selection();
            }
        }
    }

    fn sync_live_filter(&mut self) {
        if let Some(input) = &self.input {
            if input.kind == InputKind::Filter {
                self.set_filter(input.buffer.clone());
            }
        }
    }

    fn clamp_topic_selection(&mut self) {
        let len = self.visible_topics().len();
        let selected = self.topic_table.selected().unwrap_or(0);
        self.topic_table
            .select(Some(selected.min(len.saturating_sub(1))));
    }
}

/// A file-name-safe version of a topic name.
fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// What the filter searches: decoded JSON, or for payloads that failed to
/// decode, the same "schema N not decoded" wording the table shows plus the error.
fn search_text(bytes: &[u8], decoded: Option<&kaffy_schema::Decoded>) -> String {
    match decoded {
        Some(kaffy_schema::Decoded {
            schema_id,
            result: Err(error),
            ..
        }) => format!("schema {schema_id} not decoded: {error}"),
        _ => kaffy_schema::plain_text(bytes, decoded),
    }
}

fn copy(record: &Record, key: bool) -> Option<Effect> {
    let (what, bytes, decoded) = if key {
        ("key", record.key.as_deref(), record.key_decoded.as_ref())
    } else {
        (
            "value",
            record.value.as_deref(),
            record.value_decoded.as_ref(),
        )
    };
    let bytes = bytes?;
    let text = match (decoded, kaffy_schema::detect(bytes)) {
        (
            Some(kaffy_schema::Decoded {
                result: Ok(value), ..
            }),
            _,
        ) => serde_json::to_string_pretty(value).expect("a Value always serializes"),
        (None, kaffy_schema::Format::Json | kaffy_schema::Format::Text) => {
            String::from_utf8_lossy(bytes).into_owned()
        }
        _ => kaffy_schema::hex_dump(bytes),
    };
    Some(Effect::Copy { what, text })
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaffy_kafka::{PartitionInfo, TopicInfo};

    fn topic(name: &str) -> TopicInfo {
        TopicInfo {
            name: name.to_owned(),
            partitions: vec![PartitionInfo {
                id: 0,
                leader: 1,
                replicas: vec![1],
                isr: vec![1],
            }],
        }
    }

    fn record(offset: i64, value: &str) -> Record {
        Record {
            topic: "orders".to_owned(),
            partition: 0,
            offset,
            timestamp_ms: Some(0),
            key: Some(b"k".to_vec()),
            value: Some(value.as_bytes().to_vec()),
            headers: Vec::new(),
            ..Default::default()
        }
    }

    fn with_topics() -> AppState {
        let mut state = AppState::new("test", true, false);
        state.on_event(Event::Metadata {
            brokers: 1,
            topics: vec![topic("orders"), topic("payments")],
        });
        state
    }

    fn open_orders(state: &mut AppState) -> u64 {
        match state.update(Action::Open) {
            Some(Effect::Kafka(Command::Tail { session, topic, .. })) => {
                assert_eq!(topic, "orders");
                session
            }
            other => panic!("expected a tail command, got {other:?}"),
        }
    }

    #[test]
    fn profile_scope_hides_topics_and_groups_everywhere() {
        let mut state = AppState::new("test", true, false);
        state.topic_scope = NameFilter::parse_list("orders*,!*.dlq").unwrap();
        state.groups.scope = NameFilter::parse_list("checkout-*").unwrap();
        state.on_event(Event::Metadata {
            brokers: 1,
            topics: vec![topic("orders"), topic("orders.dlq"), topic("payments")],
        });
        let names: Vec<&str> = state
            .visible_topics()
            .iter()
            .map(|t| t.name.as_str())
            .collect();
        assert_eq!(names, ["orders"]);

        let group = |name: &str| kaffy_kafka::GroupSummary {
            name: name.into(),
            state: kaffy_kafka::GroupState::Empty,
            members: 0,
            topics: vec!["orders".into()],
            lag: Some(1),
        };
        state.on_event(Event::Groups(vec![group("checkout-api"), group("billing")]));
        let names: Vec<&str> = state
            .groups
            .visible()
            .iter()
            .map(|g| g.name.as_str())
            .collect();
        assert_eq!(names, ["checkout-api"]);
        assert!(!state.groups.history.contains_key("billing"));

        // The palette only offers what the scope lets through.
        for hidden in ["payments", "billing"] {
            let found = palette::matches(&state, hidden);
            assert!(found.iter().all(|m| m.entry.text() != hidden), "{hidden}");
        }
        assert!(!palette::matches(&state, "checkout-api").is_empty());
    }

    #[test]
    fn topic_filter_is_live_and_cancel_restores() {
        let mut state = with_topics();
        state.update(Action::BeginInput(InputKind::Filter));
        state.update(Action::InputChar('p'));
        state.update(Action::InputChar('a'));
        assert_eq!(state.visible_topics().len(), 1);
        state.update(Action::InputCancel);
        assert_eq!(state.visible_topics().len(), 2);
    }

    #[test]
    fn stale_sessions_are_ignored() {
        let mut state = with_topics();
        let first = open_orders(&mut state);
        let Some(Effect::Kafka(Command::Tail {
            session: second, ..
        })) = state.update(Action::Seek(StartAt::Beginning))
        else {
            panic!("seek should restart the tail");
        };
        state.on_event(Event::Record {
            session: first,
            record: Box::new(record(1, "old")),
        });
        state.on_event(Event::Record {
            session: second,
            record: Box::new(record(0, "new")),
        });
        let tail = state.tail.as_ref().unwrap();
        assert_eq!(tail.rows.len(), 1);
        assert_eq!(tail.rows[0].value_preview, "new");
    }

    #[test]
    fn selection_follows_until_moved() {
        let mut state = with_topics();
        let session = open_orders(&mut state);
        for i in 0..5 {
            state.on_event(Event::Record {
                session,
                record: Box::new(record(i, "x")),
            });
        }
        state.update(Action::Up);
        let tail = state.tail.as_ref().unwrap();
        assert!(!tail.follow);
        assert_eq!(tail.selected_row().unwrap().record.offset, 3);

        // New records don't move a pinned selection.
        state.on_event(Event::Record {
            session,
            record: Box::new(record(5, "x")),
        });
        assert_eq!(
            state
                .tail
                .as_ref()
                .unwrap()
                .selected_row()
                .unwrap()
                .record
                .offset,
            3
        );

        state.update(Action::Bottom);
        assert_eq!(
            state
                .tail
                .as_ref()
                .unwrap()
                .selected_row()
                .unwrap()
                .record
                .offset,
            5
        );
    }

    #[test]
    fn looking_back_reads_a_page_live_starts_do_not() {
        let mut state = with_topics();
        let Some(Effect::Kafka(Command::Tail { page, .. })) = state.update(Action::Open) else {
            panic!("expected a tail");
        };
        assert_eq!(page, None, "the default start follows new messages");
        for (start, expected) in [
            (StartAt::Beginning, Some(PAGE_SIZE)),
            (StartAt::Offset(1000), Some(PAGE_SIZE)),
            (StartAt::Timestamp(0), Some(PAGE_SIZE)),
            (StartAt::End, None),
        ] {
            let Some(Effect::Kafka(Command::Tail { page, .. })) = state.update(Action::Seek(start))
            else {
                panic!("expected a tail for {start:?}");
            };
            assert_eq!(page, expected, "{start:?}");
        }
    }

    #[test]
    fn space_reads_the_next_page_once_partitions_wait() {
        let mut state = with_topics();
        state.update(Action::Open);
        let Some(Effect::Kafka(Command::Tail { session, .. })) =
            state.update(Action::Seek(StartAt::Beginning))
        else {
            panic!("expected a tail");
        };
        for i in 0..3 {
            state.on_event(Event::Record {
                session,
                record: Box::new(record(i, "x")),
            });
        }
        state.on_event(Event::TailPage {
            session,
            waiting: 2,
        });
        assert_eq!(state.tail.as_ref().unwrap().waiting, 2);
        // Stale sessions don't touch the current tail.
        state.on_event(Event::TailPage {
            session: session + 99,
            waiting: 0,
        });
        assert_eq!(state.tail.as_ref().unwrap().waiting, 2);

        assert_eq!(
            state.update(Action::TogglePause),
            Some(Effect::Kafka(Command::NextPage))
        );
        let tail = state.tail.as_ref().unwrap();
        assert_eq!(tail.waiting, 0);
        assert!(tail.rows.is_empty(), "the next page replaces this one");
        assert!(!tail.follow, "a page is read from its top");
        assert_eq!(tail.received, 3);

        // With nothing waiting, space pauses as before; resuming resumes.
        assert_eq!(
            state.update(Action::TogglePause),
            Some(Effect::Kafka(Command::Pause))
        );
        state.on_event(Event::TailPage {
            session,
            waiting: 1,
        });
        assert_eq!(
            state.update(Action::TogglePause),
            Some(Effect::Kafka(Command::Resume)),
            "a user pause comes first"
        );
    }

    #[test]
    fn ring_buffer_is_bounded() {
        let mut state = with_topics();
        let session = open_orders(&mut state);
        for i in 0..(BUFFER_CAPACITY as i64 + 10) {
            state.on_event(Event::Record {
                session,
                record: Box::new(record(i, "x")),
            });
        }
        let tail = state.tail.as_ref().unwrap();
        assert_eq!(tail.rows.len(), BUFFER_CAPACITY);
        assert_eq!(tail.rows[0].record.offset, 10);
        assert_eq!(tail.received, BUFFER_CAPACITY as u64 + 10);
    }

    #[test]
    fn message_filter_matches_value() {
        let mut state = with_topics();
        let session = open_orders(&mut state);
        state.on_event(Event::Record {
            session,
            record: Box::new(record(0, r#"{"status":"PAID"}"#)),
        });
        state.on_event(Event::Record {
            session,
            record: Box::new(record(1, r#"{"status":"SHIPPED"}"#)),
        });
        state.update(Action::BeginInput(InputKind::Filter));
        for c in "paid".chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);
        assert_eq!(state.tail.as_ref().unwrap().visible(), vec![0]);
        // Esc clears the filter before leaving the screen.
        assert_eq!(state.update(Action::Back), None);
        assert_eq!(state.screen, Screen::Messages);
        assert_eq!(
            state.update(Action::Back),
            Some(Effect::Kafka(Command::StopTail))
        );
    }

    #[test]
    fn filter_searches_decoded_payloads() {
        let mut state = with_topics();
        let session = open_orders(&mut state);
        let decoded = |result| kaffy_schema::Decoded {
            schema_id: 7,
            schema_type: Some(kaffy_schema::SchemaType::Avro),
            message: None,
            result,
        };
        let avro = |offset, result| Record {
            topic: "orders".to_owned(),
            offset,
            value: Some(vec![0, 0, 0, 0, 7, 2]),
            value_decoded: Some(decoded(result)),
            ..Default::default()
        };
        state.on_event(Event::Record {
            session,
            record: Box::new(avro(0, Ok(serde_json::json!({"status": "PAID"})))),
        });
        state.on_event(Event::Record {
            session,
            record: Box::new(avro(1, Err("schema registry: 404 Not Found".to_owned()))),
        });
        let visible_for = |state: &mut AppState, filter: &str| {
            state.update(Action::BeginInput(InputKind::Filter));
            for _ in 0..40 {
                state.update(Action::InputBackspace);
            }
            for c in filter.chars() {
                state.update(Action::InputChar(c));
            }
            state.update(Action::InputSubmit);
            state.tail.as_ref().unwrap().visible()
        };
        assert_eq!(visible_for(&mut state, r#"~"status":"PAID""#), vec![0]);
        assert_eq!(visible_for(&mut state, "not decoded"), vec![1]);
        assert_eq!(visible_for(&mut state, "404"), vec![1]);
    }

    #[test]
    fn brokers_refresh_while_open() {
        let mut state = writable(false);
        assert_eq!(
            state.update(Action::ShowBrokers),
            Some(Effect::Kafka(Command::DescribeCluster))
        );
        assert_eq!(state.update(Action::Tick), None, "just refreshed");
        state.brokers.refresh.answered_long_ago();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::DescribeCluster))
        );
        assert_eq!(
            state.update(Action::Refresh),
            Some(Effect::Kafka(Command::DescribeCluster))
        );
        assert_eq!(
            state.update(Action::Back),
            Some(Effect::Kafka(Command::ListTopics))
        );
        assert_eq!(state.screen, Screen::Topics);
        state.brokers.refresh.answered_long_ago();
        assert_eq!(
            state.update(Action::Tick),
            None,
            "only while the screen is open"
        );
    }

    fn writable(prod: bool) -> AppState {
        let mut state = AppState::new("test", false, prod);
        state.on_event(Event::Metadata {
            brokers: 1,
            topics: vec![topic("orders"), topic("payments")],
        });
        state
    }

    fn group_list(state: &mut AppState, group_state: kaffy_kafka::GroupState) {
        state.on_event(Event::Groups(vec![kaffy_kafka::GroupSummary {
            name: "billing".into(),
            state: group_state,
            members: 0,
            topics: vec!["orders".into()],
            lag: Some(10),
        }]));
    }

    fn reset_plan(group_state: kaffy_kafka::GroupState) -> kaffy_kafka::ResetPlan {
        kaffy_kafka::ResetPlan {
            group: "billing".into(),
            state: group_state,
            target: ResetTarget::Earliest,
            rows: vec![kaffy_kafka::ResetRow {
                topic: "orders".into(),
                partition: 0,
                current: Some(40),
                new: 0,
                end: 50,
            }],
        }
    }

    /// A writable state on the groups tab with one group on `topics`.
    fn wide_group(topics: &[&str]) -> AppState {
        let mut state = writable(false);
        state.update(Action::ShowGroups);
        state.on_event(Event::Groups(vec![kaffy_kafka::GroupSummary {
            name: "wide".into(),
            state: kaffy_kafka::GroupState::Empty,
            members: 0,
            topics: topics.iter().map(|t| (*t).to_owned()).collect(),
            lag: Some(1),
        }]));
        state
    }

    fn reset_target_title(state: &AppState) -> Option<&str> {
        match &state.dialog {
            Some(Dialog::Choice {
                title,
                purpose: ChoicePurpose::ResetTarget { .. },
                ..
            }) => Some(title),
            _ => None,
        }
    }

    fn type_input(state: &mut AppState, text: &str) {
        for c in text.chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);
    }

    #[test]
    fn reset_reaches_every_topic_of_a_wide_group() {
        let topics: Vec<String> = (1..=12).map(|i| format!("orders-{i:02}")).collect();
        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        let mut state = wide_group(&names);
        state.update(Action::ResetOffsets);
        let Some(Dialog::Choice { options, .. }) = &state.dialog else {
            panic!("expected the scope menu");
        };
        assert_eq!(
            options.len(),
            1 + 9 + 1,
            "all, nine topics, and type a name"
        );
        assert_eq!(options.last().unwrap().0, '/');

        state.update(Action::DialogKey('/'));
        assert_eq!(
            state.input.as_ref().map(|i| i.kind),
            Some(InputKind::ResetTopic)
        );
        type_input(&mut state, "11");
        assert_eq!(
            reset_target_title(&state),
            Some("Reset wide on orders-11 to:")
        );

        // Ambiguous and unknown names explain themselves and stop.
        let mut state = wide_group(&names);
        state.update(Action::ResetOffsets);
        state.update(Action::DialogKey('/'));
        type_input(&mut state, "orders-1");
        assert!(state.dialog.is_none());
        assert!(state.flash.as_ref().unwrap().text.contains("matches 3"));

        let mut state = wide_group(&names);
        state.update(Action::ResetOffsets);
        state.update(Action::DialogKey('/'));
        type_input(&mut state, "payments");
        assert!(state.flash.as_ref().unwrap().text.contains("no offsets"));

        // The exact name wins even when it is part of others.
        let mut state = wide_group(&names);
        state.update(Action::ResetOffsets);
        state.update(Action::DialogKey('/'));
        type_input(&mut state, "orders-01");
        assert_eq!(
            reset_target_title(&state),
            Some("Reset wide on orders-01 to:")
        );
    }

    #[test]
    fn reset_from_group_detail_offers_the_selected_topic_first() {
        let mut state = wide_group(&["audit", "billing", "orders"]);
        state.update(Action::Open);
        let lag = |topic: &str| kaffy_kafka::PartitionLag {
            topic: topic.into(),
            partition: 0,
            committed: 1,
            end: 2,
        };
        state.on_event(Event::GroupDetail(kaffy_kafka::GroupDetail {
            name: "wide".into(),
            state: kaffy_kafka::GroupState::Empty,
            members: Vec::new(),
            partitions: vec![lag("audit"), lag("billing"), lag("orders")],
        }));
        state.update(Action::Down);
        state.update(Action::Down);
        state.update(Action::ResetOffsets);
        let Some(Dialog::Choice { options, .. }) = &state.dialog else {
            panic!("expected the scope menu");
        };
        assert_eq!(options[1], ('1', "orders".to_owned()));
    }

    #[test]
    fn reset_is_previewed_then_applied() {
        let mut state = writable(false);
        assert!(matches!(
            state.update(Action::ShowGroups),
            Some(Effect::Kafka(Command::ListGroups))
        ));
        group_list(&mut state, kaffy_kafka::GroupState::Empty);
        // One topic: straight to the target menu.
        assert_eq!(state.update(Action::ResetOffsets), None);
        assert!(matches!(
            &state.dialog,
            Some(Dialog::Choice {
                purpose: ChoicePurpose::ResetTarget { .. },
                ..
            })
        ));
        assert_eq!(
            state.update(Action::DialogKey('z')),
            None,
            "unknown keys are ignored"
        );
        assert_eq!(
            state.update(Action::DialogKey('e')),
            Some(Effect::Kafka(Command::PlanReset {
                group: "billing".into(),
                topic: Some("orders".into()),
                target: ResetTarget::Earliest,
            }))
        );
        state.on_event(Event::ResetPlan(reset_plan(kaffy_kafka::GroupState::Empty)));
        assert!(matches!(&state.dialog, Some(Dialog::ResetPlan { .. })));
        let Some(Effect::Kafka(Command::ApplyReset { group, offsets })) =
            state.update(Action::DialogKey('y'))
        else {
            panic!("y should apply the plan");
        };
        assert_eq!((group.as_str(), offsets[0].offset), ("billing", 0));
        state.on_event(Event::ResetApplied {
            group,
            partitions: 1,
        });
        assert!(state.dialog.is_none());
        assert!(!state.flash.as_ref().unwrap().error);
    }

    #[test]
    fn reset_of_active_group_is_blocked() {
        let mut state = writable(false);
        state.update(Action::ShowGroups);
        group_list(&mut state, kaffy_kafka::GroupState::Stable);
        state.update(Action::ResetOffsets);
        state.update(Action::DialogKey('l'));
        state.on_event(Event::ResetPlan(reset_plan(
            kaffy_kafka::GroupState::Stable,
        )));
        let Some(Dialog::ResetPlan { confirm, .. }) = &state.dialog else {
            panic!("plan shown")
        };
        assert!(
            confirm
                .blocked
                .as_deref()
                .unwrap()
                .contains("stop its consumers")
        );
        assert_eq!(state.update(Action::DialogKey('y')), None);
        assert_eq!(state.update(Action::DialogCancel), None);
        assert!(state.dialog.is_none());
    }

    #[test]
    fn production_needs_the_name_typed() {
        let mut state = writable(true);
        state.update(Action::ShowGroups);
        group_list(&mut state, kaffy_kafka::GroupState::Empty);
        state.update(Action::ResetOffsets);
        state.update(Action::DialogKey('e'));
        state.on_event(Event::ResetPlan(reset_plan(kaffy_kafka::GroupState::Empty)));
        assert_eq!(
            state.update(Action::DialogKey('y')),
            None,
            "y alone is not enough"
        );
        state.update(Action::DialogBackspace);
        for c in "billin".chars() {
            state.update(Action::DialogKey(c));
        }
        assert_eq!(state.update(Action::DialogEnter), None, "partial name");
        state.update(Action::DialogKey('g'));
        assert!(matches!(
            state.update(Action::DialogEnter),
            Some(Effect::Kafka(Command::ApplyReset { .. }))
        ));
    }

    #[test]
    fn read_only_profiles_refuse_writes() {
        let mut state = with_topics();
        open_orders(&mut state);
        for action in [Action::Produce, Action::Replay] {
            assert_eq!(state.update(action), None);
            assert!(state.flash.as_ref().unwrap().text.contains("read-only"));
        }
        state.update(Action::ShowGroups);
        group_list(&mut state, kaffy_kafka::GroupState::Empty);
        assert_eq!(state.update(Action::ResetOffsets), None);
        assert!(state.dialog.is_none());
        // Export does not write to Kafka, so it stays available.
        state.update(Action::ShowTopics);
        open_orders(&mut state);
        state.update(Action::Export);
        assert!(state.dialog.is_some());
    }

    #[test]
    fn produce_goes_through_the_editor_and_a_review() {
        let mut state = writable(false);
        state.update(Action::Open);
        let Some(Effect::Edit { template }) = state.update(Action::Produce) else {
            panic!("p opens the editor");
        };
        assert_eq!(state.update(Action::Edited(template.clone())), None);
        assert!(state.flash.as_ref().unwrap().text.contains("not changed"));

        let Some(Effect::Edit { template }) = state.update(Action::Produce) else {
            panic!()
        };
        // A broken edit can be reopened with the text kept.
        assert_eq!(state.update(Action::Edited("no separator".into())), None);
        assert_eq!(
            state.update(Action::DialogKey('e')),
            Some(Effect::Edit {
                template: "no separator".into()
            })
        );
        let edited = template.replace("key: \n", "key: cust-9\n") + "{\"id\": 1}";
        assert_eq!(state.update(Action::Edited(edited)), None);
        let Some(Dialog::ProduceReview { request, .. }) = &state.dialog else {
            panic!("review shown")
        };
        assert_eq!(request.key.as_deref(), Some(&b"cust-9"[..]));
        let Some(Effect::Kafka(Command::Produce(request))) = state.update(Action::DialogKey('y'))
        else {
            panic!("y sends it");
        };
        state.on_event(Event::Produced {
            id: request.id,
            topic: "orders".into(),
            partition: 1,
            offset: 77,
        });
        assert!(state.dialog.is_none());
        assert!(state.flash.as_ref().unwrap().text.contains("offset 77"));
    }

    #[test]
    fn replay_wizard_carries_the_filter() {
        let mut state = writable(false);
        let session = open_orders(&mut state);
        for (i, value) in ["PAID", "SHIPPED", "PAID"].iter().enumerate() {
            state.on_event(Event::Record {
                session,
                record: Box::new(record(i as i64, value)),
            });
        }
        state.update(Action::BeginInput(InputKind::Filter));
        for c in "paid".chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);

        state.update(Action::Replay);
        assert_eq!(
            state.input.as_ref().unwrap().buffer,
            "orders",
            "target defaults to the source"
        );
        state.update(Action::InputSubmit);
        assert_eq!(state.input.as_ref().unwrap().buffer, "beginning");
        state.update(Action::InputSubmit);
        assert_eq!(state.input.as_ref().unwrap().buffer, "now");
        assert_eq!(
            state.update(Action::InputSubmit),
            Some(Effect::Kafka(Command::PlanReplay {
                source: "orders".into(),
                target: "orders".into(),
                start: StartAt::Beginning,
                end: ReplayEnd::Now,
            }))
        );
        let plan = kaffy_kafka::ReplayPlan {
            source: "orders".into(),
            target: "orders".into(),
            ranges: vec![kaffy_kafka::PartitionRange {
                partition: 0,
                from: 0,
                to: 3,
            }],
            target_partitions: 1,
            keep_partitions: true,
        };
        state.on_event(Event::ReplayPlan(plan));
        let Some(Dialog::ReplayPlan { filter, .. }) = &state.dialog else {
            panic!("plan shown")
        };
        assert_eq!(filter.as_deref(), Some("paid"));
        let Some(Effect::Kafka(Command::Replay {
            id,
            filter: Some(filter),
            ..
        })) = state.update(Action::DialogKey('y'))
        else {
            panic!("y starts the replay with the filter");
        };
        assert!(filter.matches(&record(0, "PAID")));
        assert!(!filter.matches(&record(1, "SHIPPED")));

        state.on_event(Event::ReplayProgress(kaffy_kafka::ReplayProgress {
            id,
            scanned: 3,
            produced: 2,
            done: true,
            error: None,
        }));
        let Some(Dialog::ReplayProgress { progress, .. }) = &state.dialog else {
            panic!("progress shown")
        };
        assert_eq!(progress.produced, 2);
        state.update(Action::DialogCancel);
        assert!(state.dialog.is_none());
    }

    #[test]
    fn export_writes_the_shown_messages() {
        let mut state = with_topics();
        let session = open_orders(&mut state);
        for i in 0..3 {
            state.on_event(Event::Record {
                session,
                record: Box::new(record(i, "x")),
            });
        }
        state.update(Action::Export);
        let Some(Effect::WriteFile {
            path,
            contents,
            summary,
        }) = state.update(Action::DialogKey('n'))
        else {
            panic!("n exports NDJSON");
        };
        assert!(
            path.starts_with("kaffy-orders-") && path.ends_with(".ndjson"),
            "{path}"
        );
        assert_eq!(contents.lines().count(), 3);
        assert_eq!(summary, "3 message(s)");
    }

    #[test]
    fn auto_refresh_waits_for_the_answer() {
        let mut state = with_topics();
        state.update(Action::ShowGroups);
        // In flight: no new request, however long it takes.
        state.groups.refresh.expire();
        assert_eq!(state.update(Action::Tick), None, "still waiting");
        // The answer restarts the interval.
        group_list(&mut state, kaffy_kafka::GroupState::Stable);
        assert_eq!(state.update(Action::Tick), None, "just answered");
        state.groups.refresh.answered_long_ago();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::ListGroups))
        );
        // A failure ends the request too.
        state.groups.refresh.expire();
        assert_eq!(state.update(Action::Tick), None, "in flight again");
        state.on_event(Event::Failed {
            operation: Operation::ListGroups,
            message: "timed out".into(),
        });
        state.groups.refresh.expire();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::ListGroups))
        );
        // The user can always ask, even with a request in flight.
        assert_eq!(
            state.update(Action::Refresh),
            Some(Effect::Kafka(Command::ListGroups))
        );
    }

    #[test]
    fn brokers_refresh_waits_for_a_failed_answer() {
        let mut state = writable(false);
        state.update(Action::ShowBrokers);
        state.brokers.refresh.expire();
        assert_eq!(state.update(Action::Tick), None);
        state.on_event(Event::Failed {
            operation: Operation::DescribeCluster,
            message: "cluster: timed out".into(),
        });
        state.brokers.refresh.expire();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::DescribeCluster))
        );
    }

    #[test]
    fn groups_refresh_while_open() {
        let mut state = with_topics();
        state.update(Action::ShowGroups);
        assert_eq!(state.update(Action::Tick), None, "just refreshed");
        state.groups.refresh.answered_long_ago();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::ListGroups))
        );
        group_list(&mut state, kaffy_kafka::GroupState::Stable);
        assert_eq!(
            state.groups.history["billing"]
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![10]
        );
        assert_eq!(
            state.update(Action::Open),
            Some(Effect::Kafka(Command::DescribeGroup("billing".into())))
        );
        state
            .group_detail
            .as_mut()
            .unwrap()
            .refresh
            .answered_long_ago();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::DescribeGroup("billing".into())))
        );
        assert!(matches!(
            state.update(Action::Back),
            Some(Effect::Kafka(Command::ListGroups))
        ));
        assert_eq!(state.screen, Screen::Groups);
    }

    fn type_and_enter(state: &mut AppState, text: &str) -> Option<Effect> {
        for c in text.chars() {
            state.update(Action::DialogKey(c));
        }
        state.update(Action::DialogEnter)
    }

    #[test]
    fn create_topic_wizard() {
        let mut state = writable(false);
        state.update(Action::CreateTopic);
        assert_eq!(state.input.as_ref().unwrap().kind, InputKind::NewTopicName);
        for c in "orders".chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);
        assert!(
            state
                .flash
                .as_ref()
                .unwrap()
                .text
                .contains("already exists"),
            "existing names are caught early"
        );
        state.update(Action::CreateTopic);
        for c in "audit".chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);
        assert_eq!(
            state.input.as_ref().unwrap().buffer,
            "3",
            "partitions default"
        );
        state.update(Action::InputSubmit);
        assert_eq!(
            state.input.as_ref().unwrap().buffer,
            "1",
            "replication defaults to the broker count"
        );
        state.update(Action::InputSubmit);
        assert!(matches!(&state.dialog, Some(Dialog::CreateTopic { .. })));
        let Some(Effect::Kafka(Command::CreateTopic(spec))) = state.update(Action::DialogKey('y'))
        else {
            panic!("y creates it");
        };
        assert_eq!(
            (spec.name.as_str(), spec.partitions, spec.replication),
            ("audit", 3, 1)
        );
        assert_eq!(
            state.on_event(Event::TopicCreated {
                name: "audit".into()
            }),
            Some(Effect::Kafka(Command::ListTopics)),
            "the list refreshes"
        );
        assert!(state.dialog.is_none());
    }

    #[test]
    fn permanent_changes_always_need_the_name_typed() {
        let mut state = writable(false);
        state.update(Action::DeleteTopic);
        assert_eq!(
            state.update(Action::DialogKey('y')),
            None,
            "y is not enough, even off prod"
        );
        state.update(Action::DialogBackspace);
        assert_eq!(
            type_and_enter(&mut state, "orders"),
            Some(Effect::Kafka(Command::DeleteTopic("orders".into())))
        );

        state.dialog = None;
        state.update(Action::Truncate);
        for c in "-7d".chars() {
            state.update(Action::InputChar(c));
        }
        let Some(Effect::Kafka(Command::PlanDeleteRecords {
            topic,
            before: StartAt::Timestamp(_),
        })) = state.update(Action::InputSubmit)
        else {
            panic!("a time plans the delete");
        };
        let plan = kaffy_kafka::DeleteRecordsPlan {
            topic,
            rows: vec![kaffy_kafka::TruncateRow {
                partition: 0,
                low: 0,
                high: 10,
                new_low: 4,
            }],
        };
        state.on_event(Event::DeleteRecordsPlan(plan));
        assert_eq!(state.update(Action::DialogKey('y')), None);
        state.update(Action::DialogBackspace);
        assert_eq!(
            type_and_enter(&mut state, "orders"),
            Some(Effect::Kafka(Command::DeleteRecords {
                topic: "orders".into(),
                offsets: vec![(0, 4)]
            }))
        );
    }

    #[test]
    fn config_edit_and_reset() {
        let mut state = writable(false);
        assert_eq!(
            state.update(Action::ShowConfig),
            Some(Effect::Kafka(Command::DescribeTopicConfig("orders".into())))
        );
        let entry = |name: &str, value: &str, source| ConfigEntry {
            name: name.into(),
            value: Some(value.into()),
            source,
            read_only: false,
            sensitive: false,
        };
        state.on_event(Event::TopicConfig {
            topic: "orders".into(),
            entries: vec![
                entry("cleanup.policy", "delete", ConfigSource::Default),
                entry("retention.ms", "3600000", ConfigSource::Topic),
            ],
        });
        // Resetting an inherited value has nothing to do.
        assert_eq!(state.update(Action::ResetConfig), None);
        assert!(state.dialog.is_none());

        state.update(Action::Open);
        assert_eq!(
            state.input.as_ref().unwrap().buffer,
            "delete",
            "edit starts from the current value"
        );
        state.update(Action::InputBackspace);
        for c in "compact".chars() {
            state.update(Action::InputChar(c));
        }
        // buffer is now "deletcompact": replace it entirely
        state.input.as_mut().unwrap().buffer = "compact".into();
        state.update(Action::InputSubmit);
        assert_eq!(
            state.update(Action::DialogKey('y')),
            Some(Effect::Kafka(Command::AlterTopicConfig {
                topic: "orders".into(),
                changes: vec![("cleanup.policy".into(), Some("compact".into()))],
            }))
        );
        assert_eq!(
            state.on_event(Event::TopicConfigAltered {
                topic: "orders".into(),
                changed: 1
            }),
            Some(Effect::Kafka(Command::DescribeTopicConfig("orders".into())))
        );

        state.update(Action::Down);
        state.update(Action::ResetConfig);
        assert_eq!(
            state.update(Action::DialogKey('y')),
            Some(Effect::Kafka(Command::AlterTopicConfig {
                topic: "orders".into(),
                changes: vec![("retention.ms".into(), None)],
            }))
        );
    }

    #[test]
    fn tombstone_for_the_selected_key() {
        let mut state = writable(false);
        let session = open_orders(&mut state);
        state.on_event(Event::Record {
            session,
            record: Box::new(record(3, "x")),
        });
        state.update(Action::Tombstone);
        let Some(Dialog::ProduceReview { request, .. }) = &state.dialog else {
            panic!("review shown")
        };
        assert_eq!(
            (request.key.as_deref(), &request.value, request.partition),
            (Some(&b"k"[..]), &None, Some(0))
        );
    }

    fn subject_schema(version: i32, schema: &str) -> kaffy_kafka::SubjectSchema {
        kaffy_kafka::SubjectSchema {
            subject: "orders-value".into(),
            version,
            id: 10 + version as u32,
            schema_type: kaffy_kafka::SchemaType::Avro,
            schema: schema.into(),
            references: Vec::new(),
        }
    }

    const ORDER_V1: &str =
        r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}"#;
    const ORDER_V2: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"n","type":"int","default":0}]}"#;

    /// Opens orders-value with versions 1 and 2, the latest fetched.
    fn open_subject(state: &mut AppState) {
        assert_eq!(
            state.update(Action::ShowSchemas),
            Some(Effect::Kafka(Command::ListSubjects))
        );
        state.on_event(Event::Subjects(vec![subject_schema(2, ORDER_V2)]));
        assert_eq!(
            state.update(Action::Open),
            Some(Effect::Kafka(Command::DescribeSubject(
                "orders-value".into()
            )))
        );
        assert_eq!(
            state.on_event(Event::SubjectDetail {
                subject: "orders-value".into(),
                versions: vec![1, 2],
                compatibility: "BACKWARD".into(),
            }),
            Some(Effect::Kafka(Command::FetchSchema {
                subject: "orders-value".into(),
                version: Some(2)
            })),
            "the latest version is fetched"
        );
        state.on_event(Event::SchemaVersion(subject_schema(2, ORDER_V2)));
    }

    #[test]
    fn browse_and_diff_versions() {
        let mut state = writable(false);
        open_subject(&mut state);
        assert_eq!(
            state.update(Action::ToggleDiff),
            Some(Effect::Kafka(Command::FetchSchema {
                subject: "orders-value".into(),
                version: Some(1)
            })),
            "diff needs the previous version"
        );
        state.on_event(Event::SchemaVersion(subject_schema(1, ORDER_V1)));
        assert_eq!(state.update(Action::Up), None, "v1 is cached now");
        assert_eq!(state.subject.as_ref().unwrap().selected_version(), Some(1));
        assert_eq!(state.subject.as_ref().unwrap().previous_version(), None);
    }

    #[test]
    fn edit_check_and_register() {
        let mut state = writable(false);
        open_subject(&mut state);
        let Some(Effect::Edit { template }) = state.update(Action::EditSchema) else {
            panic!("e opens the latest schema");
        };
        assert!(
            template.contains("\"name\": \"n\""),
            "pretty-printed: {template}"
        );
        assert_eq!(
            state.update(Action::Edited(template.clone())),
            None,
            "unchanged: nothing to do"
        );

        state.update(Action::EditSchema);
        let edited = template.replace("\"int\"", "\"long\"");
        let Some(Effect::Kafka(Command::CheckSchema { schema, .. })) =
            state.update(Action::Edited(edited.clone()))
        else {
            panic!("an edit is checked first");
        };
        assert_eq!(schema, edited);
        state.on_event(Event::SchemaChecked {
            subject: "orders-value".into(),
            schema_type: kaffy_kafka::SchemaType::Avro,
            schema,
            compatibility: kaffy_kafka::Compatibility {
                compatible: true,
                messages: vec![],
            },
        });
        let Some(Dialog::RegisterSchema { diff, is_new, .. }) = &state.dialog else {
            panic!("review shown")
        };
        assert!(!is_new);
        assert!(
            diff.iter()
                .any(|l| l.sign == '+' && l.text.contains("long"))
        );
        let Some(Effect::Kafka(Command::RegisterSchema { subject, .. })) =
            state.update(Action::DialogKey('y'))
        else {
            panic!("y registers");
        };
        assert_eq!(
            state.on_event(Event::SchemaRegistered {
                subject,
                id: 13,
                version: 3
            }),
            Some(Effect::Kafka(Command::DescribeSubject(
                "orders-value".into()
            )))
        );
        assert!(state.flash.as_ref().unwrap().text.contains("version 3"));
    }

    #[test]
    fn incompatible_schemas_cannot_be_registered() {
        let mut state = writable(false);
        open_subject(&mut state);
        let Some(Effect::Edit { template }) = state.update(Action::EditSchema) else {
            panic!()
        };
        let Some(Effect::Kafka(Command::CheckSchema { schema, .. })) =
            state.update(Action::Edited(template.replace("\"id\"", "\"key\"")))
        else {
            panic!()
        };
        state.on_event(Event::SchemaChecked {
            subject: "orders-value".into(),
            schema_type: kaffy_kafka::SchemaType::Avro,
            schema,
            compatibility: kaffy_kafka::Compatibility {
                compatible: false,
                messages: vec!["READER_FIELD_MISSING_DEFAULT_VALUE: key".into()],
            },
        });
        let Some(Dialog::RegisterSchema { confirm, .. }) = &state.dialog else {
            panic!()
        };
        assert!(confirm.blocked.is_some());
        assert_eq!(state.update(Action::DialogKey('y')), None);
    }

    #[test]
    fn new_subject_wizard() {
        let mut state = writable(false);
        state.update(Action::ShowSchemas);
        state.on_event(Event::Subjects(vec![subject_schema(2, ORDER_V2)]));
        state.update(Action::NewSubject);
        for c in "orders-value".chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);
        assert!(
            state
                .flash
                .as_ref()
                .unwrap()
                .text
                .contains("already exists")
        );
        state.update(Action::NewSubject);
        for c in "payments-value".chars() {
            state.update(Action::InputChar(c));
        }
        state.update(Action::InputSubmit);
        let Some(Effect::Edit { template }) = state.update(Action::DialogKey('a')) else {
            panic!("a picks Avro and opens a skeleton");
        };
        assert!(template.contains("\"name\": \"Payments\""));
        let edited = template.replace("\"id\"", "\"payment_id\"");
        assert!(matches!(
            state.update(Action::Edited(edited)),
            Some(Effect::Kafka(Command::CheckSchema { .. }))
        ));
        state.on_event(Event::SchemaChecked {
            subject: "payments-value".into(),
            schema_type: kaffy_kafka::SchemaType::Avro,
            schema: "{}".into(),
            compatibility: kaffy_kafka::Compatibility {
                compatible: true,
                messages: vec![],
            },
        });
        let Some(Dialog::RegisterSchema { is_new, .. }) = &state.dialog else {
            panic!()
        };
        assert!(is_new);
    }

    #[test]
    fn read_only_profiles_cannot_register() {
        let mut state = with_topics();
        open_subject(&mut state);
        assert_eq!(state.update(Action::EditSchema), None);
        assert!(state.flash.as_ref().unwrap().text.contains("read-only"));
    }

    #[test]
    fn bad_seek_input_flashes_error() {
        let mut state = with_topics();
        open_orders(&mut state);
        state.update(Action::BeginInput(InputKind::SeekOffset));
        state.update(Action::InputChar('x'));
        assert_eq!(state.update(Action::InputSubmit), None);
        assert!(state.flash.as_ref().unwrap().error);
    }

    fn connector(
        name: &str,
        kind: kaffy_kafka::ConnectorKind,
        tasks: &[ConnectState],
    ) -> kaffy_kafka::Connector {
        kaffy_kafka::Connector {
            name: name.to_owned(),
            kind,
            state: ConnectState::Running,
            worker: "w1:8083".to_owned(),
            trace: None,
            tasks: tasks
                .iter()
                .enumerate()
                .map(|(i, s)| kaffy_kafka::ConnectTask {
                    id: i as i32,
                    state: s.clone(),
                    worker: "w1:8083".to_owned(),
                    trace: None,
                })
                .collect(),
            config: vec![],
            topics: None,
        }
    }

    /// Opens the connect tab with a sink (one failed task) and a source.
    fn connect_tab(state: &mut AppState) {
        assert_eq!(
            state.update(Action::ShowConnect),
            Some(Effect::Kafka(Command::ListConnectors))
        );
        state.on_event(Event::Connectors(kaffy_kafka::ConnectCluster {
            version: Some("3.9.0".to_owned()),
            kafka_cluster_id: None,
            connectors: vec![
                connector(
                    "pg-sink",
                    kaffy_kafka::ConnectorKind::Sink,
                    &[ConnectState::Running, ConnectState::Failed],
                ),
                connector(
                    "cdc",
                    kaffy_kafka::ConnectorKind::Source,
                    &[ConnectState::Running],
                ),
            ],
        }));
    }

    fn plan_command(effect: Option<Effect>) -> ConnectorAction {
        match effect {
            Some(Effect::Kafka(Command::PlanConnectorAction { action, .. })) => action,
            other => panic!("expected a plan, got {other:?}"),
        }
    }

    #[test]
    fn connect_tab_lists_and_refreshes() {
        let mut state = with_topics();
        connect_tab(&mut state);
        assert_eq!(state.screen, Screen::Connectors);
        assert_eq!(state.connect.visible().len(), 2);
        assert_eq!(state.update(Action::Tick), None, "just answered");
        state.connect.refresh.answered_long_ago();
        assert_eq!(
            state.update(Action::Tick),
            Some(Effect::Kafka(Command::ListConnectors))
        );

        // A failed listing is shown in place, not flashed on every refresh.
        state.on_event(Event::Failed {
            operation: Operation::ListConnectors,
            message: "kafka connect: connection refused".to_owned(),
        });
        assert!(state.flash.is_none());
        assert!(state.connect.error.as_deref().unwrap().contains("refused"));

        state.update(Action::BeginInput(InputKind::Filter));
        state.update(Action::InputChar('c'));
        state.update(Action::InputChar('d'));
        assert_eq!(state.connect.visible().len(), 1);
    }

    #[test]
    fn connector_changes_are_planned_previewed_then_applied() {
        let mut state = writable(false);
        connect_tab(&mut state);
        assert_eq!(
            state.update(Action::Open),
            Some(Effect::Kafka(Command::DescribeConnector(
                "pg-sink".to_owned()
            )))
        );
        let sink = state.connect.cluster.as_ref().unwrap().connectors[0].clone();
        state.on_event(Event::ConnectorDetail(sink.clone()));
        assert_eq!(state.screen, Screen::ConnectorDetail);

        assert_eq!(
            plan_command(state.update(Action::PauseConnector)),
            ConnectorAction::Pause
        );
        assert!(matches!(state.dialog, Some(Dialog::Pending { .. })));
        let plan = kaffy_kafka::ConnectorPlan::new(sink.clone(), ConnectorAction::Pause);
        state.on_event(Event::ConnectorPlan(plan));
        assert!(matches!(state.dialog, Some(Dialog::ConnectorPlan { .. })));
        assert_eq!(
            state.update(Action::DialogKey('y')),
            Some(Effect::Kafka(Command::ApplyConnectorPlan {
                connector: "pg-sink".to_owned(),
                action: ConnectorAction::Pause,
                steps: vec![kaffy_kafka::ConnectStep::Pause],
            }))
        );
        state.on_event(Event::ConnectorChanged {
            connector: "pg-sink".to_owned(),
            action: ConnectorAction::Pause,
            steps: 1,
        });
        assert!(state.dialog.is_none());
        assert_eq!(state.flash.as_ref().unwrap().text, "paused pg-sink");

        // Restart asks what to restart first.
        assert_eq!(state.update(Action::RestartConnector), None);
        assert!(matches!(state.dialog, Some(Dialog::Choice { .. })));
        assert_eq!(
            plan_command(state.update(Action::DialogKey('f'))),
            ConnectorAction::Restart { only_failed: true }
        );

        // The selected task, on its own.
        state.dialog = None;
        state.update(Action::Down);
        assert_eq!(
            plan_command(state.update(Action::RestartTask)),
            ConnectorAction::RestartTask(1)
        );
    }

    #[test]
    fn connector_plans_with_nothing_to_do_cannot_be_confirmed() {
        let mut state = writable(false);
        connect_tab(&mut state);
        let cdc = state.connect.cluster.as_ref().unwrap().connectors[1].clone();
        state.update(Action::Down);
        plan_command(state.update(Action::ResumeConnector));
        state.on_event(Event::ConnectorPlan(kaffy_kafka::ConnectorPlan::new(
            cdc,
            ConnectorAction::Resume,
        )));
        assert_eq!(state.update(Action::DialogKey('y')), None);
        assert!(matches!(state.dialog, Some(Dialog::ConnectorPlan { .. })));
    }

    #[test]
    fn connector_changes_on_production_need_the_name_typed() {
        let mut state = writable(true);
        connect_tab(&mut state);
        let sink = state.connect.cluster.as_ref().unwrap().connectors[0].clone();
        plan_command(state.update(Action::PauseConnector));
        state.on_event(Event::ConnectorPlan(kaffy_kafka::ConnectorPlan::new(
            sink,
            ConnectorAction::Pause,
        )));
        assert_eq!(state.update(Action::DialogKey('y')), None);
        state.update(Action::DialogBackspace);
        assert_eq!(type_and_enter(&mut state, "pg-sin"), None);
        assert!(matches!(
            type_and_enter(&mut state, "k"),
            Some(Effect::Kafka(Command::ApplyConnectorPlan { .. }))
        ));
    }

    #[test]
    fn read_only_profiles_cannot_change_connectors() {
        let mut state = with_topics();
        connect_tab(&mut state);
        for action in [
            Action::PauseConnector,
            Action::ResumeConnector,
            Action::RestartConnector,
        ] {
            assert_eq!(state.update(action), None);
            assert!(state.dialog.is_none());
            assert!(state.flash.as_ref().unwrap().text.contains("read-only"));
        }
    }

    #[test]
    fn sink_connectors_open_their_consumer_group() {
        let mut state = with_topics();
        connect_tab(&mut state);
        state.update(Action::Open);
        let sink = state.connect.cluster.as_ref().unwrap().connectors[0].clone();
        state.on_event(Event::ConnectorDetail(sink));
        assert_eq!(
            state.update(Action::ConnectorGroup),
            Some(Effect::Kafka(Command::DescribeGroup(
                "connect-pg-sink".to_owned()
            )))
        );
        assert_eq!(state.screen, Screen::GroupDetail);
        assert!(state.connector.is_none());

        state.update(Action::ShowConnect);
        state.update(Action::Down);
        state.update(Action::Open);
        let cdc = state.connect.cluster.as_ref().unwrap().connectors[1].clone();
        state.on_event(Event::ConnectorDetail(cdc));
        assert_eq!(state.update(Action::ConnectorGroup), None);
        assert!(state.flash.as_ref().unwrap().text.contains("only sinks"));
    }

    #[test]
    fn governance_opens_for_the_selected_topic_and_ignores_other_answers() {
        let answer = |topic: &str| {
            Event::Governance(Box::new(Governance {
                topic: topic.to_owned(),
                access: None,
                atlas: None,
                audit: None,
            }))
        };
        // Reading is fine on a read-only profile.
        let mut state = AppState::new("p", true, false);
        state.on_event(Event::Metadata {
            brokers: 1,
            topics: vec![TopicInfo {
                name: "orders".into(),
                partitions: vec![],
            }],
        });
        assert_eq!(
            state.update(Action::ShowGovernance),
            Some(Effect::Kafka(Command::DescribeGovernance("orders".into())))
        );
        assert_eq!(state.screen, Screen::Governance);
        state.on_event(answer("payments"));
        assert!(
            state.governance.as_ref().unwrap().answer.is_none(),
            "late answer"
        );
        state.on_event(answer("orders"));
        assert!(state.governance.as_ref().unwrap().answer.is_some());
        // Nothing to move through; must not panic.
        for action in [
            Action::Down,
            Action::Bottom,
            Action::PageDown,
            Action::PageUp,
        ] {
            state.update(action);
        }
        state.update(Action::ShowGroups);
        assert!(state.governance.is_none());
    }
}
