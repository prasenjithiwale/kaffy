//! End-to-end tests against a real Kafka Connect worker. Ignored by default:
//!
//! ```sh
//! cargo test -p kaffy-kafka --test kafka_connect -- --ignored
//! ```
//!
//! They need a broker (`KAFFY_TEST_BOOTSTRAP`, default `localhost:9092`) and a
//! Connect worker with the FileStream connectors on its plugin path
//! (`KAFFY_TEST_CONNECT`, default `http://localhost:8083`). Kafka's own
//! distribution ships both: `connect-distributed` with
//! `plugin.path=<kafka>/libs/connect-file-<version>.jar`.
//! Each test creates a `kaffy-test-*` connector and deletes it afterwards, with
//! its input topic and consumer group. The worker's own storage topics are its
//! business and stay.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kaffy_config::{KafkaConnect, Profile};
use kaffy_kafka::{
    Command, ConnectState, ConnectStep, Connector, ConnectorAction, Event, Operation, Worker,
};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::types::RDKafkaErrorCode;
use serde_json::json;

const TIMEOUT: Duration = Duration::from_secs(30);

fn bootstrap() -> String {
    std::env::var("KAFFY_TEST_BOOTSTRAP").unwrap_or_else(|_| "localhost:9092".to_owned())
}

fn connect_url() -> String {
    std::env::var("KAFFY_TEST_CONNECT").unwrap_or_else(|_| "http://localhost:8083".to_owned())
}

fn worker(read_only: bool) -> Worker {
    let mut profile = Profile::adhoc(bootstrap());
    profile.read_only = read_only;
    profile.connect = Some(KafkaConnect {
        url: connect_url(),
        username: None,
        password_env: None,
    });
    kaffy_kafka::spawn(&profile).unwrap()
}

/// A FileStreamSink connector, deleted when dropped. The REST calls run on
/// their own thread: reqwest's blocking client can't be used inside the runtime.
struct TestConnector {
    name: String,
}

impl TestConnector {
    fn create() -> Self {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros();
        let name = format!("kaffy-test-{micros}");
        let file = std::env::temp_dir().join(format!("{name}.txt"));
        let config = json!({
            "connector.class": "org.apache.kafka.connect.file.FileStreamSinkConnector",
            "tasks.max": "1",
            "topics": format!("{name}-in"),
            "file": file.to_string_lossy(),
            "kaffy.test.password": "do-not-show",
        });
        let url = format!("{}/connectors/{name}/config", connect_url());
        std::thread::spawn(move || {
            let response = reqwest::blocking::Client::new()
                .put(url)
                .json(&config)
                .send()
                .unwrap();
            assert!(
                response.status().is_success(),
                "creating the connector: {}",
                response.text().unwrap_or_default()
            );
        })
        .join()
        .unwrap();
        Self { name }
    }
}

impl Drop for TestConnector {
    /// Deletes the connector, its `connect-<name>` group (retried until the
    /// sink's consumer has left), then the input topic the sink created.
    fn drop(&mut self) {
        let name = self.name.clone();
        let _ = std::thread::spawn(move || {
            let url = format!("{}/connectors/{name}", connect_url());
            let _ = reqwest::blocking::Client::new().delete(url).send();
            let _ = std::fs::remove_file(std::env::temp_dir().join(format!("{name}.txt")));
            let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
                .set("bootstrap.servers", bootstrap())
                .create()
                .unwrap();
            let options = AdminOptions::new();
            let group = format!("connect-{name}");
            for _ in 0..20 {
                let deleted = futures::executor::block_on(admin.delete_groups(&[&group], &options));
                match deleted.as_deref() {
                    Ok([Ok(_)]) => break,
                    // Already gone, or never created.
                    Ok([Err((_, RDKafkaErrorCode::GroupIdNotFound))]) => break,
                    _ => std::thread::sleep(Duration::from_millis(500)),
                }
            }
            // Last: while the sink's consumer was still leaving, it could re-create the topic.
            let topic = format!("{name}-in");
            let _ = futures::executor::block_on(admin.delete_topics(&[&topic], &options));
        })
        .join();
    }
}

/// The next event `pick` accepts; fails on a `Failed` event or a timeout.
async fn next<T>(worker: &mut Worker, mut pick: impl FnMut(Event) -> Option<T>) -> T {
    let until = tokio::time::Instant::now() + TIMEOUT;
    loop {
        match tokio::time::timeout_at(until, worker.events.recv()).await {
            Ok(Some(Event::Failed { operation, message })) => {
                panic!("{operation:?} failed: {message}")
            }
            Ok(Some(event)) => {
                if let Some(value) = pick(event) {
                    return value;
                }
            }
            Ok(None) => panic!("worker stopped"),
            Err(_) => panic!("timed out"),
        }
    }
}

/// The connector; a new one is "not found" until its config reaches every worker.
async fn describe(worker: &mut Worker, name: &str) -> Connector {
    let start = Instant::now();
    loop {
        worker
            .commands
            .send(Command::DescribeConnector(name.to_owned()))
            .unwrap();
        let until = tokio::time::Instant::now() + TIMEOUT;
        match tokio::time::timeout_at(until, worker.events.recv()).await {
            Ok(Some(Event::ConnectorDetail(c))) => return c,
            Ok(Some(Event::Failed { message, .. }))
                if message.contains("not found") && start.elapsed() < TIMEOUT =>
            {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            other => panic!("expected the connector, got {other:?}"),
        }
    }
}

/// Describes the connector until `done` holds; workers apply changes asynchronously.
async fn wait_until(
    worker: &mut Worker,
    name: &str,
    done: impl Fn(&Connector) -> bool,
) -> Connector {
    let start = Instant::now();
    loop {
        let connector = describe(worker, name).await;
        if done(&connector) {
            return connector;
        }
        assert!(start.elapsed() < TIMEOUT, "still {connector:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn plan_and_apply(worker: &mut Worker, name: &str, action: ConnectorAction) -> usize {
    worker
        .commands
        .send(Command::PlanConnectorAction {
            connector: name.to_owned(),
            action,
        })
        .unwrap();
    let plan = next(worker, |e| match e {
        Event::ConnectorPlan(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(plan.nothing_to_do, None, "{plan:?}");
    worker
        .commands
        .send(Command::ApplyConnectorPlan {
            connector: name.to_owned(),
            action,
            steps: plan.steps,
        })
        .unwrap();
    next(worker, |e| match e {
        Event::ConnectorChanged { steps, .. } => Some(steps),
        _ => None,
    })
    .await
}

fn all_tasks(c: &Connector, state: ConnectState) -> bool {
    c.state == state && !c.tasks.is_empty() && c.tasks.iter().all(|t| t.state == state)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka Connect worker"]
async fn lists_pauses_resumes_and_restarts_a_connector() {
    let test = TestConnector::create();
    let name = test.name.clone();
    let mut worker = worker(false);

    let running = wait_until(&mut worker, &name, |c| all_tasks(c, ConnectState::Running)).await;
    assert_eq!(running.short_class(), Some("FileStreamSinkConnector"));
    assert_eq!(running.group(), Some(format!("connect-{name}")));
    assert_eq!(running.config_value("kaffy.test.password"), None, "masked");
    assert!(
        running
            .config
            .iter()
            .any(|c| c.name == "kaffy.test.password")
    );

    worker.commands.send(Command::ListConnectors).unwrap();
    let cluster = next(&mut worker, |e| match e {
        Event::Connectors(c) => Some(c),
        _ => None,
    })
    .await;
    assert!(cluster.version.is_some());
    let listed = cluster.connectors.iter().find(|c| c.name == name).unwrap();
    assert_eq!(listed.tasks.len(), 1);
    assert_eq!(listed.config_value("kaffy.test.password"), None);

    assert_eq!(
        plan_and_apply(&mut worker, &name, ConnectorAction::Pause).await,
        1
    );
    wait_until(&mut worker, &name, |c| all_tasks(c, ConnectState::Paused)).await;

    assert_eq!(
        plan_and_apply(&mut worker, &name, ConnectorAction::Resume).await,
        1
    );
    wait_until(&mut worker, &name, |c| all_tasks(c, ConnectState::Running)).await;

    // The connector instance, then its one task.
    assert_eq!(
        plan_and_apply(
            &mut worker,
            &name,
            ConnectorAction::Restart { only_failed: false }
        )
        .await,
        2
    );
    assert_eq!(
        plan_and_apply(&mut worker, &name, ConnectorAction::RestartTask(0)).await,
        1
    );
    wait_until(&mut worker, &name, |c| all_tasks(c, ConnectState::Running)).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka Connect worker"]
async fn read_only_profiles_cannot_change_connectors() {
    let test = TestConnector::create();
    let mut worker = worker(true);
    // Exists first, so the refusal below is the read-only check and not "not found".
    describe(&mut worker, &test.name).await;
    worker
        .commands
        .send(Command::ApplyConnectorPlan {
            connector: test.name.clone(),
            action: ConnectorAction::Pause,
            steps: vec![ConnectStep::Pause],
        })
        .unwrap();
    let until = tokio::time::Instant::now() + TIMEOUT;
    match tokio::time::timeout_at(until, worker.events.recv()).await {
        Ok(Some(Event::Failed { operation, message })) => {
            assert_eq!(operation, Operation::ApplyConnectorPlan);
            assert!(message.contains("read-only"), "{message}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    let connector = describe(&mut worker, &test.name).await;
    assert_ne!(connector.state, ConnectState::Paused);
}
