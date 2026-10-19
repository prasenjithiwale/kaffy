//! The demo cluster's pretend Kafka Connect: a healthy sink, a sink with a
//! failed task, and a paused source, so every connector action has something
//! to do.

use std::collections::BTreeMap;

use crate::connect::mask_config;
use crate::{
    ConnectCluster, ConnectState, ConnectStep, ConnectTask, Connector, ConnectorAction,
    ConnectorKind, ConnectorPlan,
};

const S3_TRACE: &str = "org.apache.kafka.connect.errors.ConnectException: Exiting WorkerSinkTask due to unrecoverable exception.
\tat org.apache.kafka.connect.runtime.WorkerSinkTask.deliverMessages(WorkerSinkTask.java:624)
\tat org.apache.kafka.connect.runtime.WorkerSinkTask.poll(WorkerSinkTask.java:342)
\tat org.apache.kafka.connect.runtime.WorkerTask.doRun(WorkerTask.java:234)
Caused by: org.apache.kafka.connect.errors.DataException: Failed to write record to s3://demo-events/topics/user-events/partition=1: Access Denied (Service: S3, Status Code: 403)
\tat io.confluent.connect.s3.S3SinkTask.put(S3SinkTask.java:225)
\t... 11 more";

pub(super) struct Connect {
    connectors: Vec<Connector>,
}

impl Connect {
    pub(super) fn new() -> Self {
        let config = |pairs: &[(&str, &str)]| {
            mask_config(
                pairs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<BTreeMap<_, _>>(),
            )
        };
        let tasks = |states: &[ConnectState]| {
            states
                .iter()
                .enumerate()
                .map(|(i, state)| ConnectTask {
                    id: i as i32,
                    state: state.clone(),
                    worker: format!("connect-{}.demo:8083", i % 2 + 1),
                    trace: (*state == ConnectState::Failed).then(|| S3_TRACE.to_owned()),
                })
                .collect()
        };
        use ConnectState::{Failed, Paused, Running};
        let connectors = vec![
            Connector {
                name: "inventory-cdc".to_owned(),
                kind: ConnectorKind::Source,
                state: Paused,
                worker: "connect-2.demo:8083".to_owned(),
                trace: None,
                tasks: tasks(&[Paused]),
                config: config(&[
                    (
                        "connector.class",
                        "io.debezium.connector.postgresql.PostgresConnector",
                    ),
                    ("database.hostname", "inventory-db.demo"),
                    ("database.port", "5432"),
                    ("database.user", "debezium"),
                    ("database.password", "not-shown"),
                    ("database.dbname", "inventory"),
                    ("topic.prefix", "inventory"),
                    ("table.include.list", "public.items,public.stock"),
                    ("tasks.max", "1"),
                ]),
                topics: Some(vec![
                    "inventory.public.items".to_owned(),
                    "inventory.public.stock".to_owned(),
                ]),
            },
            Connector {
                name: "orders-to-postgres".to_owned(),
                kind: ConnectorKind::Sink,
                state: Running,
                worker: "connect-1.demo:8083".to_owned(),
                trace: None,
                tasks: tasks(&[Running, Running, Running]),
                config: config(&[
                    (
                        "connector.class",
                        "io.confluent.connect.jdbc.JdbcSinkConnector",
                    ),
                    (
                        "connection.url",
                        "jdbc:postgresql://kaffy:not-shown@orders-db.demo:5432/orders",
                    ),
                    ("connection.password", "not-shown"),
                    ("topics", "orders"),
                    ("insert.mode", "upsert"),
                    ("pk.mode", "record_key"),
                    ("auto.create", "true"),
                    ("tasks.max", "3"),
                    (
                        "key.converter",
                        "org.apache.kafka.connect.storage.StringConverter",
                    ),
                    (
                        "value.converter",
                        "org.apache.kafka.connect.json.JsonConverter",
                    ),
                ]),
                topics: Some(vec!["orders".to_owned()]),
            },
            Connector {
                name: "user-events-to-s3".to_owned(),
                kind: ConnectorKind::Sink,
                state: Running,
                worker: "connect-1.demo:8083".to_owned(),
                trace: None,
                tasks: tasks(&[Running, Failed]),
                config: config(&[
                    ("connector.class", "io.confluent.connect.s3.S3SinkConnector"),
                    ("topics", "user-events"),
                    ("s3.bucket.name", "demo-events"),
                    ("s3.region", "eu-west-1"),
                    ("aws.access.key.id", "AKIADEMO"),
                    ("aws.secret.access.key", "not-shown"),
                    ("flush.size", "1000"),
                    (
                        "format.class",
                        "io.confluent.connect.s3.format.json.JsonFormat",
                    ),
                    ("tasks.max", "2"),
                ]),
                topics: Some(vec!["user-events".to_owned()]),
            },
        ];
        Self { connectors }
    }

    /// Like [`crate::Command::ListConnectors`], which does not fetch topics.
    pub(super) fn list(&self) -> ConnectCluster {
        ConnectCluster {
            version: Some("3.9.0".to_owned()),
            kafka_cluster_id: Some("kaffy-demo-cluster".to_owned()),
            connectors: self
                .connectors
                .iter()
                .map(|c| Connector {
                    topics: None,
                    ..c.clone()
                })
                .collect(),
        }
    }

    pub(super) fn describe(&self, name: &str) -> Result<Connector, String> {
        self.connectors
            .iter()
            .find(|c| c.name == name)
            .cloned()
            .ok_or_else(|| format!("kafka connect: Connector {name} not found"))
    }

    pub(super) fn plan(
        &self,
        name: &str,
        action: ConnectorAction,
    ) -> Result<ConnectorPlan, String> {
        Ok(ConnectorPlan::new(self.describe(name)?, action))
    }

    pub(super) fn apply(&mut self, name: &str, steps: &[ConnectStep]) -> Result<usize, String> {
        let connector = self
            .connectors
            .iter_mut()
            .find(|c| c.name == name)
            .ok_or_else(|| format!("kafka connect: Connector {name} not found"))?;
        let running = |paused: bool| {
            if paused {
                ConnectState::Paused
            } else {
                ConnectState::Running
            }
        };
        for step in steps {
            match *step {
                ConnectStep::Pause | ConnectStep::Resume => {
                    let state = running(*step == ConnectStep::Pause);
                    connector.state = state.clone();
                    // Failed tasks stay failed until they are restarted.
                    for task in &mut connector.tasks {
                        if task.state != ConnectState::Failed {
                            task.state = state.clone();
                        }
                    }
                }
                ConnectStep::RestartConnector => {
                    connector.state = running(connector.state == ConnectState::Paused);
                    connector.trace = None;
                }
                ConnectStep::RestartTask(id) => {
                    let paused = connector.state == ConnectState::Paused;
                    let task = connector
                        .tasks
                        .iter_mut()
                        .find(|t| t.id == id)
                        .ok_or_else(|| format!("kafka connect: Task {name}-{id} not found"))?;
                    task.state = running(paused);
                    task.trace = None;
                }
            }
        }
        Ok(steps.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(connect: &mut Connect, name: &str, action: ConnectorAction) -> Connector {
        let plan = connect.plan(name, action).unwrap();
        connect.apply(name, &plan.steps).unwrap();
        connect.describe(name).unwrap()
    }

    #[test]
    fn actions_change_the_pretend_connectors() {
        let mut connect = Connect::new();
        let s3 = apply(
            &mut connect,
            "user-events-to-s3",
            ConnectorAction::Restart { only_failed: true },
        );
        assert!(!s3.has_failures());
        assert!(s3.tasks.iter().all(|t| t.trace.is_none()));

        let cdc = apply(&mut connect, "inventory-cdc", ConnectorAction::Resume);
        assert_eq!(cdc.state, ConnectState::Running);
        assert_eq!(cdc.tasks_in(&ConnectState::Running), 1);

        let pg = apply(&mut connect, "orders-to-postgres", ConnectorAction::Pause);
        assert_eq!(pg.tasks_in(&ConnectState::Paused), 3);
        assert!(connect.describe("nope").is_err());
        assert!(connect.list().connectors.iter().all(|c| c.topics.is_none()));
    }
}
