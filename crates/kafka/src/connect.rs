//! Kafka Connect REST API client: connectors, their tasks and config, and the
//! pause / resume / restart operations.
//!
//! Config values that look like secrets are masked here, before they reach the
//! UI, so they never end up on screen or in the clipboard.

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The connectors of a Connect cluster, from [`crate::Command::ListConnectors`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectCluster {
    /// The Connect worker's Kafka version.
    pub version: Option<String>,
    pub kafka_cluster_id: Option<String>,
    /// Sorted by name.
    pub connectors: Vec<Connector>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connector {
    pub name: String,
    pub kind: ConnectorKind,
    pub state: ConnectState,
    /// The worker running the connector instance.
    pub worker: String,
    /// The error that failed the connector instance.
    pub trace: Option<String>,
    pub tasks: Vec<ConnectTask>,
    /// Sorted by name, with secrets masked.
    pub config: Vec<ConnectConfig>,
    /// Topics the connector has used, when the workers track them. Only
    /// [`crate::Command::DescribeConnector`] fetches them.
    pub topics: Option<Vec<String>>,
}

impl Connector {
    /// `connector.class`, as configured.
    pub fn class(&self) -> Option<&str> {
        self.config_value("connector.class")
    }

    /// The class without its package, for tables.
    pub fn short_class(&self) -> Option<&str> {
        self.class().map(|c| c.rsplit('.').next().unwrap_or(c))
    }

    pub fn config_value(&self, name: &str) -> Option<&str> {
        self.config
            .iter()
            .find(|c| c.name == name)
            .and_then(|c| c.value.as_deref())
    }

    /// The consumer group a sink connector reads with: `connect-<name>`,
    /// unless the connector overrides it.
    pub fn group(&self) -> Option<String> {
        (self.kind == ConnectorKind::Sink).then(|| {
            self.config_value("consumer.override.group.id")
                .map_or_else(|| format!("connect-{}", self.name), str::to_owned)
        })
    }

    pub fn tasks_in(&self, state: &ConnectState) -> usize {
        self.tasks.iter().filter(|t| t.state == *state).count()
    }

    /// Whether the connector or any of its tasks has failed.
    pub fn has_failures(&self) -> bool {
        self.state == ConnectState::Failed || self.tasks_in(&ConnectState::Failed) > 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectTask {
    pub id: i32,
    pub state: ConnectState,
    pub worker: String,
    pub trace: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectConfig {
    pub name: String,
    /// `None` for secrets, which kaffy does not show.
    pub value: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectorKind {
    Source,
    Sink,
    Other(String),
}

impl ConnectorKind {
    fn parse(kind: &str) -> Self {
        match kind {
            "source" => Self::Source,
            "sink" => Self::Sink,
            other => Self::Other(other.to_owned()),
        }
    }

    pub fn label(&self) -> &str {
        match self {
            Self::Source => "source",
            Self::Sink => "sink",
            Self::Other(s) if s.is_empty() => "?",
            Self::Other(s) => s,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectState {
    Running,
    Paused,
    /// Stopped with its tasks shut down (Kafka 3.5+).
    Stopped,
    Failed,
    /// Not yet given to a worker, e.g. during a rebalance.
    Unassigned,
    Restarting,
    Other(String),
}

impl ConnectState {
    pub fn parse(state: &str) -> Self {
        match state {
            "RUNNING" => Self::Running,
            "PAUSED" => Self::Paused,
            "STOPPED" => Self::Stopped,
            "FAILED" => Self::Failed,
            "UNASSIGNED" => Self::Unassigned,
            "RESTARTING" => Self::Restarting,
            other => Self::Other(other.to_owned()),
        }
    }

    pub fn label(&self) -> &str {
        match self {
            Self::Running => "RUNNING",
            Self::Paused => "PAUSED",
            Self::Stopped => "STOPPED",
            Self::Failed => "FAILED",
            Self::Unassigned => "UNASSIGNED",
            Self::Restarting => "RESTARTING",
            Self::Other(s) => s,
        }
    }
}

/// A change to a connector, as asked for in the UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectorAction {
    /// Pause the connector and its tasks.
    Pause,
    Resume,
    /// Restart the connector and its tasks, or only the ones that failed.
    Restart {
        only_failed: bool,
    },
    RestartTask(i32),
}

/// One REST call of a plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectStep {
    Pause,
    Resume,
    RestartConnector,
    RestartTask(i32),
}

/// What an action will do to a connector, worked out from its current status;
/// from [`crate::Command::PlanConnectorAction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorPlan {
    /// The connector as it is now.
    pub connector: Connector,
    pub action: ConnectorAction,
    /// The calls to make, in order. Empty when there is nothing to do.
    pub steps: Vec<ConnectStep>,
    /// Why there is nothing to do.
    pub nothing_to_do: Option<String>,
}

impl ConnectorPlan {
    pub fn new(connector: Connector, action: ConnectorAction) -> Self {
        let name = &connector.name;
        let paused_tasks = connector.tasks_in(&ConnectState::Paused);
        let (steps, nothing_to_do) = match action {
            ConnectorAction::Pause => {
                if connector.state == ConnectState::Paused && paused_tasks == connector.tasks.len()
                {
                    (vec![], Some(format!("{name} is already paused")))
                } else {
                    (vec![ConnectStep::Pause], None)
                }
            }
            ConnectorAction::Resume => {
                if matches!(
                    connector.state,
                    ConnectState::Paused | ConnectState::Stopped
                ) || paused_tasks > 0
                {
                    (vec![ConnectStep::Resume], None)
                } else if connector.has_failures() {
                    (
                        vec![],
                        Some(format!(
                            "{name} is not paused; resuming does not fix failed tasks, restarting does"
                        )),
                    )
                } else {
                    (vec![], Some(format!("{name} is not paused")))
                }
            }
            ConnectorAction::Restart { only_failed } => {
                let mut steps = Vec::new();
                if !only_failed || connector.state == ConnectState::Failed {
                    steps.push(ConnectStep::RestartConnector);
                }
                steps.extend(
                    connector
                        .tasks
                        .iter()
                        .filter(|t| !only_failed || t.state == ConnectState::Failed)
                        .map(|t| ConnectStep::RestartTask(t.id)),
                );
                let why = steps
                    .is_empty()
                    .then(|| format!("nothing of {name} has failed"));
                (steps, why)
            }
            ConnectorAction::RestartTask(id) => {
                if connector.tasks.iter().any(|t| t.id == id) {
                    (vec![ConnectStep::RestartTask(id)], None)
                } else {
                    (vec![], Some(format!("{name} has no task {id}")))
                }
            }
        };
        Self {
            connector,
            action,
            steps,
            nothing_to_do,
        }
    }
}

/// Whether a config value is a secret, judging by its name. Connect's REST
/// API returns them in plain text unless a config provider is used.
pub fn is_sensitive(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    const WORDS: [&str; 10] = [
        "password",
        "passwd",
        "secret",
        "token",
        "credential",
        "jaas",
        "passphrase",
        "private",
        "apikey",
        "api.key",
    ];
    WORDS.iter().any(|w| name.contains(w)) || name.ends_with(".key") || name.ends_with("_key")
}

/// Masks secrets: values of sensitive settings, and passwords in URLs
/// (`jdbc:postgresql://user:pw@db/x`). References to config providers
/// (`${file:/secrets.properties:password}`) are not secrets and are kept.
pub fn mask_config(config: BTreeMap<String, String>) -> Vec<ConnectConfig> {
    config
        .into_iter()
        .map(|(name, value)| {
            let reference = value.starts_with("${") && value.ends_with('}');
            let value = if reference {
                Some(value)
            } else if is_sensitive(&name) {
                None
            } else {
                Some(mask_url_password(&value))
            };
            ConnectConfig { name, value }
        })
        .collect()
}

fn mask_url_password(value: &str) -> String {
    let Some(scheme_end) = value.find("://") else {
        return value.to_owned();
    };
    let rest = &value[scheme_end + 3..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let Some(at) = authority.rfind('@') else {
        return value.to_owned();
    };
    let Some(colon) = authority[..at].find(':') else {
        return value.to_owned();
    };
    let start = scheme_end + 3 + colon + 1;
    let end = scheme_end + 3 + at;
    format!("{}****{}", &value[..start], &value[end..])
}

pub struct ConnectClient {
    base: Url,
    basic_auth: Option<(String, String)>,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct RootResponse {
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    kafka_cluster_id: Option<String>,
}

#[derive(Deserialize)]
struct StatusResponse {
    connector: InstanceStatus,
    #[serde(default)]
    tasks: Vec<TaskStatus>,
    #[serde(default, rename = "type")]
    kind: Option<String>,
}

#[derive(Deserialize)]
struct InstanceStatus {
    state: String,
    #[serde(default)]
    worker_id: String,
    #[serde(default)]
    trace: Option<String>,
}

#[derive(Deserialize)]
struct TaskStatus {
    id: i32,
    state: String,
    #[serde(default)]
    worker_id: String,
    #[serde(default)]
    trace: Option<String>,
}

#[derive(Deserialize)]
struct InfoResponse {
    #[serde(default)]
    config: BTreeMap<String, String>,
    #[serde(default, rename = "type")]
    kind: Option<String>,
}

#[derive(Deserialize)]
struct Expanded {
    /// Missing for a moment after a connector is created.
    #[serde(default)]
    status: Option<StatusResponse>,
    #[serde(default)]
    info: Option<InfoResponse>,
}

impl StatusResponse {
    /// A connector the workers have not reported on yet.
    fn unassigned() -> Self {
        Self {
            connector: InstanceStatus {
                state: "UNASSIGNED".to_owned(),
                worker_id: String::new(),
                trace: None,
            },
            tasks: Vec::new(),
            kind: None,
        }
    }
}

#[derive(Deserialize)]
struct TopicsResponse {
    #[serde(default)]
    topics: Vec<String>,
}

#[derive(Deserialize)]
struct ErrorResponse {
    message: String,
}

impl ConnectClient {
    pub fn new(url: &str, basic_auth: Option<(String, String)>) -> Result<Self, String> {
        let base = Url::parse(url).map_err(|e| format!("kafka connect url {url:?}: {e}"))?;
        if base.cannot_be_a_base() {
            return Err(format!("kafka connect url {url:?} is not an http(s) url"));
        }
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("kaffy/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| format!("kafka connect client: {e}"))?;
        Ok(Self {
            base,
            basic_auth,
            http,
        })
    }

    /// Calls the API; `None` for answers without a body (202, 204).
    async fn call(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, &str)],
    ) -> Result<Option<serde_json::Value>, String> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("checked in ConnectClient::new")
            .pop_if_empty()
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut request = self
            .http
            .request(method.clone(), url.clone())
            .header(ACCEPT, "application/json");
        if method != Method::GET {
            request = request.header(CONTENT_TYPE, "application/json");
        }
        if let Some((user, password)) = &self.basic_auth {
            request = request.basic_auth(user, Some(password));
        }
        let response = request
            .send()
            .await
            .map_err(|e| format!("kafka connect: {}", error_chain(&e)))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| format!("kafka connect: {}", error_chain(&e)))?;
        if !status.is_success() {
            let message = serde_json::from_str::<ErrorResponse>(&body)
                .map(|e| e.message)
                .unwrap_or_else(|_| body.trim().to_owned());
            return Err(match status {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => format!(
                    "kafka connect refused the request ({status}); check connect.username and password_env"
                ),
                _ if message.is_empty() => format!("kafka connect: {status}"),
                _ => format!("kafka connect: {message}"),
            });
        }
        if body.trim().is_empty() {
            return Ok(None);
        }
        serde_json::from_str(&body)
            .map(Some)
            .map_err(|e| format!("unexpected response from {url}: {e}"))
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, segments: &[&str]) -> Result<T, String> {
        let value = self.call(Method::GET, segments, &[]).await?;
        serde_json::from_value(value.unwrap_or_default())
            .map_err(|e| format!("unexpected response from kafka connect: {e}"))
    }

    /// Every connector with its status and config: two requests on Kafka 2.3+,
    /// one per connector on older workers.
    pub async fn list(&self) -> Result<ConnectCluster, String> {
        let root: RootResponse = self.get(&[]).await?;
        let listing = self
            .call(
                Method::GET,
                &["connectors"],
                &[("expand", "status"), ("expand", "info")],
            )
            .await?
            .unwrap_or_default();
        let mut connectors = Vec::new();
        match listing {
            serde_json::Value::Object(map) => {
                for (name, value) in map {
                    let expanded: Expanded = serde_json::from_value(value)
                        .map_err(|e| format!("unexpected status of connector {name}: {e}"))?;
                    connectors.push(connector(
                        name,
                        expanded.status.unwrap_or_else(StatusResponse::unassigned),
                        expanded.info.unwrap_or(InfoResponse {
                            config: BTreeMap::new(),
                            kind: None,
                        }),
                    ));
                }
            }
            // Older workers ignore `expand` and list the names only.
            serde_json::Value::Array(names) => {
                for name in names.iter().filter_map(|n| n.as_str()) {
                    connectors.push(self.describe_without_topics(name).await?);
                }
            }
            other => return Err(format!("unexpected connector listing: {other}")),
        }
        connectors.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(ConnectCluster {
            version: root.version,
            kafka_cluster_id: root.kafka_cluster_id,
            connectors,
        })
    }

    async fn describe_without_topics(&self, name: &str) -> Result<Connector, String> {
        let status = match self.get(&["connectors", name, "status"]).await {
            Err(e) if e.contains("No status found") => StatusResponse::unassigned(),
            other => other?,
        };
        let config: BTreeMap<String, String> = self.get(&["connectors", name, "config"]).await?;
        Ok(connector(
            name.to_owned(),
            status,
            InfoResponse { config, kind: None },
        ))
    }

    /// One connector, with the topics it has used when the workers track them.
    pub async fn describe(&self, name: &str) -> Result<Connector, String> {
        let mut connector = self.describe_without_topics(name).await?;
        // Off with topic.tracking.enable = false, and missing before Kafka 2.5.
        let topics: Result<BTreeMap<String, TopicsResponse>, String> =
            self.get(&["connectors", name, "topics"]).await;
        connector.topics = topics
            .ok()
            .and_then(|mut t| t.remove(name))
            .map(|t| t.topics);
        Ok(connector)
    }

    /// Re-reads the connector and works out what `action` would do.
    pub async fn plan(&self, name: &str, action: ConnectorAction) -> Result<ConnectorPlan, String> {
        Ok(ConnectorPlan::new(self.describe(name).await?, action))
    }

    /// Makes the plan's calls in order, stopping at the first failure.
    pub async fn apply(&self, name: &str, steps: &[ConnectStep]) -> Result<usize, String> {
        for (done, step) in steps.iter().enumerate() {
            let id;
            let (method, segments): (Method, Vec<&str>) = match step {
                ConnectStep::Pause => (Method::PUT, vec!["connectors", name, "pause"]),
                ConnectStep::Resume => (Method::PUT, vec!["connectors", name, "resume"]),
                ConnectStep::RestartConnector => {
                    (Method::POST, vec!["connectors", name, "restart"])
                }
                ConnectStep::RestartTask(task) => {
                    id = task.to_string();
                    (
                        Method::POST,
                        vec!["connectors", name, "tasks", &id, "restart"],
                    )
                }
            };
            if let Err(e) = self.call(method, &segments, &[]).await {
                return Err(if done == 0 {
                    e
                } else {
                    format!("{e} (after {done} of {} steps)", steps.len())
                });
            }
        }
        Ok(steps.len())
    }
}

fn connector(name: String, status: StatusResponse, info: InfoResponse) -> Connector {
    let kind = status.kind.or(info.kind).unwrap_or_default();
    let mut tasks: Vec<ConnectTask> = status
        .tasks
        .into_iter()
        .map(|t| ConnectTask {
            id: t.id,
            state: ConnectState::parse(&t.state),
            worker: t.worker_id,
            trace: t.trace,
        })
        .collect();
    tasks.sort_by_key(|t| t.id);
    Connector {
        name,
        kind: ConnectorKind::parse(&kind),
        state: ConnectState::parse(&status.connector.state),
        worker: status.connector.worker_id,
        trace: status.connector.trace,
        tasks,
        config: mask_config(info.config),
        topics: None,
    }
}

/// reqwest's top-level message ("error sending request") hides the cause.
pub(crate) fn error_chain(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// A tiny HTTP server answering from a fixed `METHOD /path` route table and
    /// recording the request lines.
    struct MockConnect {
        url: String,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl MockConnect {
        async fn start(routes: Vec<(&'static str, u16, String)>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let log = requests.clone();
            tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut buf = vec![0; 8192];
                    let n = socket.read(&mut buf).await.unwrap();
                    let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let mut words = request.split_whitespace();
                    let line = format!(
                        "{} {}",
                        words.next().unwrap_or(""),
                        words.next().unwrap_or("")
                    );
                    log.lock().unwrap().push(request.clone());
                    let (status, body) = routes
                        .iter()
                        .find(|(r, _, _)| *r == line)
                        .map(|(_, s, b)| (*s, b.clone()))
                        .unwrap_or((404, r#"{"error_code":404,"message":"no route"}"#.into()));
                    let response = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            Self { url, requests }
        }

        fn lines(&self) -> Vec<String> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| r.lines().next().unwrap_or("").to_owned())
                .collect()
        }
    }

    fn status(state: &str, tasks: &[(i32, &str)]) -> serde_json::Value {
        json!({
            "name": "x",
            "connector": {"state": state, "worker_id": "w1:8083"},
            "tasks": tasks.iter().map(|(id, s)| {
                let mut task = json!({"id": id, "state": s, "worker_id": "w2:8083"});
                if *s == "FAILED" {
                    task["trace"] = json!("org.apache.kafka.connect.errors.ConnectException: boom");
                }
                task
            }).collect::<Vec<_>>(),
            "type": "sink",
        })
    }

    const ROOT: &str = r#"{"version":"3.9.0","commit":"abc","kafka_cluster_id":"k1"}"#;

    #[tokio::test]
    async fn lists_connectors_with_status_and_masked_config() {
        let listing = json!({
            "pg-sink": {
                "status": status("RUNNING", &[(1, "FAILED"), (0, "RUNNING")]),
                "info": {
                    "name": "pg-sink",
                    "type": "sink",
                    "config": {
                        "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
                        "connection.url": "jdbc:postgresql://app:hunter2@db:5432/orders",
                        "connection.password": "hunter2",
                        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
                        "aws.secret.access.key": "${file:/opt/secrets.properties:aws}",
                        "topics": "orders",
                    },
                    "tasks": [],
                },
            },
        });
        let mock = MockConnect::start(vec![
            ("GET /", 200, ROOT.into()),
            (
                "GET /connectors?expand=status&expand=info",
                200,
                listing.to_string(),
            ),
        ])
        .await;
        let client = ConnectClient::new(&mock.url, None).unwrap();
        let cluster = client.list().await.unwrap();
        assert_eq!(cluster.version.as_deref(), Some("3.9.0"));
        let c = &cluster.connectors[0];
        assert_eq!(c.name, "pg-sink");
        assert_eq!(c.kind, ConnectorKind::Sink);
        assert_eq!(c.short_class(), Some("JdbcSinkConnector"));
        assert_eq!(c.group().as_deref(), Some("connect-pg-sink"));
        assert_eq!(c.tasks.iter().map(|t| t.id).collect::<Vec<_>>(), [0, 1]);
        assert!(c.tasks[1].trace.as_deref().unwrap().contains("boom"));
        assert_eq!(c.config_value("connection.password"), None);
        assert_eq!(
            c.config_value("connection.url"),
            Some("jdbc:postgresql://app:****@db:5432/orders")
        );
        assert_eq!(
            c.config_value("key.converter"),
            Some("org.apache.kafka.connect.storage.StringConverter")
        );
        assert_eq!(
            c.config_value("aws.secret.access.key"),
            Some("${file:/opt/secrets.properties:aws}"),
            "provider references are kept"
        );
    }

    #[tokio::test]
    async fn new_connectors_without_a_status_are_unassigned() {
        let listing = json!({"fresh": {"info": {"type": "source", "config": {}}}});
        let mock = MockConnect::start(vec![
            ("GET /", 200, ROOT.into()),
            (
                "GET /connectors?expand=status&expand=info",
                200,
                listing.to_string(),
            ),
            (
                "GET /connectors/fresh/status",
                404,
                r#"{"error_code":404,"message":"No status found for connector fresh"}"#.into(),
            ),
            ("GET /connectors/fresh/config", 200, "{}".into()),
        ])
        .await;
        let client = ConnectClient::new(&mock.url, None).unwrap();
        let listed = client.list().await.unwrap();
        assert_eq!(listed.connectors[0].state, ConnectState::Unassigned);
        assert_eq!(listed.connectors[0].kind, ConnectorKind::Source);
        let described = client.describe("fresh").await.unwrap();
        assert_eq!(described.state, ConnectState::Unassigned);
    }

    #[tokio::test]
    async fn older_workers_are_asked_connector_by_connector() {
        let mock = MockConnect::start(vec![
            ("GET /", 200, ROOT.into()),
            (
                "GET /connectors?expand=status&expand=info",
                200,
                r#"["a"]"#.into(),
            ),
            (
                "GET /connectors/a/status",
                200,
                status("PAUSED", &[(0, "PAUSED")]).to_string(),
            ),
            (
                "GET /connectors/a/config",
                200,
                r#"{"connector.class":"x.Y"}"#.into(),
            ),
        ])
        .await;
        let client = ConnectClient::new(&mock.url, Some(("u".into(), "p".into()))).unwrap();
        let cluster = client.list().await.unwrap();
        assert_eq!(cluster.connectors[0].state, ConnectState::Paused);
        assert_eq!(cluster.connectors[0].short_class(), Some("Y"));
        let first = mock.requests.lock().unwrap()[0].to_lowercase();
        assert!(first.contains("authorization: basic dtpw"), "{first}");
    }

    #[tokio::test]
    async fn describe_adds_topics_when_tracked() {
        let mock = MockConnect::start(vec![
            (
                "GET /connectors/a/status",
                200,
                status("RUNNING", &[(0, "RUNNING")]).to_string(),
            ),
            ("GET /connectors/a/config", 200, "{}".into()),
            (
                "GET /connectors/a/topics",
                200,
                r#"{"a":{"topics":["orders"]}}"#.into(),
            ),
            (
                "GET /connectors/b/status",
                200,
                status("RUNNING", &[]).to_string(),
            ),
            ("GET /connectors/b/config", 200, "{}".into()),
        ])
        .await;
        let client = ConnectClient::new(&mock.url, None).unwrap();
        assert_eq!(
            client.describe("a").await.unwrap().topics,
            Some(vec!["orders".to_owned()])
        );
        assert_eq!(client.describe("b").await.unwrap().topics, None);
    }

    #[tokio::test]
    async fn applies_steps_in_order_and_reports_errors() {
        let mock = MockConnect::start(vec![
            ("PUT /connectors/a/pause", 202, String::new()),
            ("POST /connectors/a/restart", 204, String::new()),
            ("POST /connectors/a/tasks/0/restart", 204, String::new()),
            (
                "POST /connectors/a/tasks/1/restart",
                409,
                r#"{"error_code":409,"message":"Cannot complete request because of a conflicting operation (e.g. worker rebalance)"}"#.into(),
            ),
        ])
        .await;
        let client = ConnectClient::new(&mock.url, None).unwrap();
        assert_eq!(client.apply("a", &[ConnectStep::Pause]).await, Ok(1));
        let error = client
            .apply(
                "a",
                &[
                    ConnectStep::RestartConnector,
                    ConnectStep::RestartTask(0),
                    ConnectStep::RestartTask(1),
                ],
            )
            .await
            .unwrap_err();
        assert!(error.contains("conflicting operation"), "{error}");
        assert!(error.contains("after 2 of 3 steps"), "{error}");
        assert_eq!(
            mock.lines(),
            [
                "PUT /connectors/a/pause HTTP/1.1",
                "POST /connectors/a/restart HTTP/1.1",
                "POST /connectors/a/tasks/0/restart HTTP/1.1",
                "POST /connectors/a/tasks/1/restart HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn unreachable_connect_is_an_error_not_a_hang() {
        let client = ConnectClient::new("http://127.0.0.1:1/", None).unwrap();
        let error = client.list().await.unwrap_err();
        assert!(error.starts_with("kafka connect: "), "{error}");
    }

    fn sample(state: ConnectState, tasks: &[ConnectState]) -> Connector {
        Connector {
            name: "c".into(),
            kind: ConnectorKind::Source,
            state,
            worker: "w".into(),
            trace: None,
            tasks: tasks
                .iter()
                .enumerate()
                .map(|(i, s)| ConnectTask {
                    id: i as i32,
                    state: s.clone(),
                    worker: "w".into(),
                    trace: None,
                })
                .collect(),
            config: vec![],
            topics: None,
        }
    }

    #[test]
    fn plans_follow_the_current_state() {
        use ConnectState::*;
        let steps = |c: Connector, a| ConnectorPlan::new(c, a).steps;

        assert_eq!(
            steps(sample(Running, &[Running]), ConnectorAction::Pause),
            [ConnectStep::Pause]
        );
        let paused = ConnectorPlan::new(sample(Paused, &[Paused]), ConnectorAction::Pause);
        assert!(paused.steps.is_empty() && paused.nothing_to_do.is_some());

        assert_eq!(
            steps(sample(Paused, &[Paused]), ConnectorAction::Resume),
            [ConnectStep::Resume]
        );
        let failed = ConnectorPlan::new(sample(Running, &[Failed]), ConnectorAction::Resume);
        assert!(failed.nothing_to_do.unwrap().contains("restarting does"));

        assert_eq!(
            steps(
                sample(Running, &[Running, Failed, Failed]),
                ConnectorAction::Restart { only_failed: true }
            ),
            [ConnectStep::RestartTask(1), ConnectStep::RestartTask(2)]
        );
        assert_eq!(
            steps(
                sample(Failed, &[Running]),
                ConnectorAction::Restart { only_failed: false }
            ),
            [ConnectStep::RestartConnector, ConnectStep::RestartTask(0)]
        );
        let healthy = ConnectorPlan::new(
            sample(Running, &[Running]),
            ConnectorAction::Restart { only_failed: true },
        );
        assert!(healthy.steps.is_empty());

        assert_eq!(
            steps(sample(Running, &[Running]), ConnectorAction::RestartTask(0)),
            [ConnectStep::RestartTask(0)]
        );
        assert!(steps(sample(Running, &[Running]), ConnectorAction::RestartTask(5)).is_empty());
    }

    #[test]
    fn masks_secrets_by_name_and_in_urls() {
        for name in [
            "connection.password",
            "sasl.jaas.config",
            "aws.secret.access.key",
            "azure.blob.account.key",
            "api_key",
            "oauth.token",
        ] {
            assert!(is_sensitive(name), "{name}");
        }
        for name in [
            "key.converter",
            "topics",
            "connection.url",
            "transforms.route.regex",
        ] {
            assert!(!is_sensitive(name), "{name}");
        }
        assert_eq!(
            mask_url_password("mongodb://u:p@h:27017/db?x=a@b"),
            "mongodb://u:****@h:27017/db?x=a@b"
        );
        assert_eq!(mask_url_password("http://h:80/x"), "http://h:80/x");
        assert_eq!(mask_url_password("http://user@h/x"), "http://user@h/x");
    }
}
