//! Renders each screen into an in-memory terminal and checks what is on it.
//! Run with `--nocapture` to see the screens.

use kaffy_kafka::{
    BrokerInfo, ClusterInfo, Command, Event, Header, PartitionInfo, Record, TopicInfo,
};
use kaffy_ui::{Action, AppState, Effect, InputKind, Screen};
use ratatui::Terminal;
use ratatui::backend::TestBackend;

fn topic(name: &str, isr: Vec<i32>) -> TopicInfo {
    TopicInfo {
        name: name.to_owned(),
        partitions: vec![PartitionInfo {
            id: 0,
            leader: 1,
            replicas: vec![1, 2, 3],
            isr,
        }],
    }
}

fn record(offset: i64, value: Option<&str>) -> Record {
    Record {
        topic: "orders".to_owned(),
        partition: 0,
        offset,
        timestamp_ms: Some(1_700_000_000_000 + offset * 1000),
        key: Some(format!("cust-{offset:03}").into_bytes()),
        value: value.map(|v| v.as_bytes().to_vec()),
        headers: vec![Header {
            key: "trace-id".to_owned(),
            value: Some(b"abc123".to_vec()),
        }],
        ..Default::default()
    }
}

fn draw(state: &mut AppState) -> String {
    draw_sized(state, 110, 20)
}

fn draw_sized(state: &mut AppState, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| kaffy_ui::render(frame, state))
        .unwrap();
    let buffer = terminal.backend().buffer();
    let mut out = String::new();
    for y in 0..buffer.area.height {
        for x in 0..buffer.area.width {
            out.push_str(buffer[(x, y)].symbol());
        }
        out.push('\n');
    }
    println!("{out}");
    out
}

fn state_with_messages() -> AppState {
    let mut state = AppState::new("local", true, false);
    state.on_event(Event::Metadata {
        brokers: 3,
        topics: vec![
            topic("__consumer_offsets", vec![1, 2, 3]),
            topic("orders", vec![1, 2, 3]),
            topic("payments", vec![1, 3]),
        ],
    });
    state.update(Action::Down);
    let Some(Effect::Kafka(Command::Tail { session, .. })) = state.update(Action::Open) else {
        panic!("open should start a tail");
    };
    state.on_event(Event::TailStarted {
        session,
        partitions: 1,
    });
    for i in 0..30 {
        let value =
            (i % 10 != 9).then(|| format!(r#"{{"order":{i},"status":"PAID","amount":12.5}}"#));
        state.on_event(Event::Record {
            session,
            record: Box::new(record(i, value.as_deref())),
        });
    }
    state
}

#[test]
fn topics_screen() {
    let mut state = AppState::new("local", true, false);
    assert!(draw(&mut state).contains("Loading topics…"));

    state.on_event(Event::Metadata {
        brokers: 3,
        topics: vec![
            topic("orders", vec![1, 2, 3]),
            topic("payments", vec![1, 3]),
        ],
    });
    let screen = draw(&mut state);
    assert!(screen.contains("connected · 3 brokers"));
    assert!(screen.contains("READ-ONLY"));
    assert!(screen.contains("Topics 2"));
    assert!(screen.contains("▌ orders"));
    assert!(
        screen.contains("▲ 1 under-replicated"),
        "payments lacks broker 2"
    );
    assert!(
        screen.contains("orders · partitions"),
        "the selected topic's partitions"
    );

    state.update(Action::BeginInput(InputKind::Filter));
    state.update(Action::InputChar('p'));
    let screen = draw(&mut state);
    assert!(screen.contains("filter p · 1 match"));
    assert!(!screen.contains("orders"));
}

#[test]
fn messages_screen_follows_newest() {
    let mut state = state_with_messages();
    assert_eq!(state.screen, Screen::Messages);
    let screen = draw(&mut state);
    assert!(screen.contains("● LIVE"));
    assert!(screen.contains("30 buffered"));
    // Newest record visible, oldest scrolled out of the 20-line terminal.
    assert!(screen.contains(r#"{"order":28,"status":"PAID","amount":12.5}"#));
    assert!(screen.contains("∅ tombstone"));
    assert!(!screen.contains(r#"{"order":0,"#));

    state.update(Action::Top);
    let screen = draw(&mut state);
    assert!(screen.contains("◼ SCROLLED"));
    assert!(screen.contains(r#"{"order":0,"#));
}

#[test]
fn detail_screen() {
    let mut state = state_with_messages();
    state.update(Action::Up);
    state.update(Action::Open);
    assert_eq!(state.screen, Screen::Detail);
    let screen = draw(&mut state);
    assert!(screen.contains("orders · p0 · offset 28"));
    assert!(screen.contains("cust-028  (text)"));
    assert!(screen.contains("trace-id = abc123"));
    assert!(screen.contains("(json, 42 bytes)"));
    assert!(screen.contains(r#""status": "PAID","#));
}

#[test]
fn long_filter_never_hides_the_topic_name() {
    let mut state = state_with_messages();
    state.update(Action::BeginInput(InputKind::Filter));
    for c in r#"~"status":"(PAID|SHIPPED|CANCELLED|CREATED)" p:0,1,2 after:-1d"#.chars() {
        state.update(Action::InputChar(c));
    }
    state.update(Action::InputSubmit);
    for width in [60, 80, 110, 160] {
        let screen = draw_sized(&mut state, width, 12);
        let title = screen.lines().nth(1).unwrap();
        assert!(title.starts_with("╭ orders "), "width {width}: {title}");
        assert!(
            title.contains("LIVE"),
            "width {width}: status is always shown: {title}"
        );
        assert!(title.contains("filter: "), "width {width}: {title}");
    }
    // Wide enough for everything.
    let wide = draw_sized(&mut state, 200, 12);
    assert!(wide.lines().nth(1).unwrap().contains("30 received"));
}

#[test]
fn brokers_screen_flags_missing_brokers_and_problem_partitions() {
    let mut state = AppState::new("local", true, false);
    assert_eq!(
        state.update(Action::ShowBrokers),
        Some(Effect::Kafka(Command::DescribeCluster))
    );
    let loading = draw(&mut state);
    assert!(loading.contains("Loading cluster"));

    let mut offline = topic("payments", vec![]);
    offline.partitions[0].leader = -1;
    offline.partitions[0].replicas = vec![3];
    state.on_event(Event::Cluster(ClusterInfo {
        cluster_id: Some("abc-123".to_owned()),
        controller: Some(2),
        brokers: [1, 2]
            .map(|id| BrokerInfo {
                id,
                host: format!("kafka-{id}"),
                port: 9092,
            })
            .to_vec(),
        topics: vec![topic("orders", vec![1, 2]), offline],
    }));
    assert_eq!(state.screen, Screen::Brokers);
    let screen = draw_sized(&mut state, 110, 24);
    assert!(screen.contains("abc-123"));
    assert!(screen.contains("broker 2"), "controller");
    assert!(screen.contains("2 of 2 partition(s) need attention"));
    assert!(screen.contains("kafka-1:9092"));
    assert!(
        screen.contains("not in metadata"),
        "broker 3 is only in replica lists"
    );
    assert!(screen.contains("offline"));
    assert!(screen.contains("under-replicated"));
    assert!(screen.contains("4 Brokers"));
}

#[test]
fn healthy_cluster_says_so() {
    let mut state = AppState::new("local", true, false);
    state.update(Action::ShowBrokers);
    state.on_event(Event::Cluster(ClusterInfo {
        cluster_id: None,
        controller: None,
        brokers: vec![BrokerInfo {
            id: 1,
            host: "localhost".to_owned(),
            port: 9092,
        }],
        topics: vec![TopicInfo {
            name: "orders".to_owned(),
            partitions: vec![PartitionInfo {
                id: 0,
                leader: 1,
                replicas: vec![1],
                isr: vec![1],
            }],
        }],
    }));
    let screen = draw_sized(&mut state, 110, 24);
    assert!(screen.contains("healthy"));
    assert!(screen.contains("Every partition has a leader"));
}

#[test]
fn palette_finds_and_opens_a_topic() {
    use kaffy_ui::palette::PaletteKey;
    let mut state = AppState::new("local", true, false);
    state.on_event(Event::Metadata {
        brokers: 1,
        topics: vec![
            topic("orders", vec![1, 2, 3]),
            topic("payments", vec![1, 2, 3]),
        ],
    });
    state.update(Action::ShowGroups);
    state.update(Action::OpenPalette);
    let screen = draw_sized(&mut state, 110, 24);
    assert!(screen.contains("Go to"));
    assert!(
        screen.contains("Reset the group's offsets"),
        "this screen's commands"
    );

    for c in "pay".chars() {
        state.update(Action::Palette(PaletteKey::Char(c)));
    }
    let screen = draw_sized(&mut state, 110, 24);
    assert!(screen.contains("payments"));
    assert!(screen.contains("topic"));

    let effect = state.update(Action::Palette(PaletteKey::Submit));
    assert!(state.palette.is_none());
    assert_eq!(state.screen, Screen::Messages);
    assert!(
        matches!(effect, Some(Effect::Kafka(Command::Tail { ref topic, .. })) if topic == "payments"),
        "{effect:?}"
    );
}

#[test]
fn rebound_keys_show_in_the_footer_and_help() {
    let overrides = std::collections::BTreeMap::from([
        ("new-topic".to_owned(), vec!["N".to_owned()]),
        ("config".to_owned(), vec![]),
    ]);
    let mut state = AppState::new("local", false, false);
    state.keymap = kaffy_ui::keymap::Keymap::with_overrides(&overrides).unwrap();
    state.on_event(Event::Metadata {
        brokers: 1,
        topics: vec![topic("orders", vec![1, 2, 3])],
    });
    let footer = draw_sized(&mut state, 160, 20)
        .lines()
        .last()
        .unwrap()
        .to_owned();
    assert!(footer.contains(" N  new topic"), "{footer}");
    assert!(
        !footer.contains("config"),
        "unbound commands leave the footer: {footer}"
    );

    state.update(Action::ToggleHelp);
    let help = draw_sized(&mut state, 110, 30);
    assert!(help.contains("Create a topic"));
    assert!(!help.contains("Show the topic's config"));
}

#[test]
fn messages_footer_follows_rebound_pause() {
    let mut state = state_with_messages();
    let overrides = std::collections::BTreeMap::from([("pause".to_owned(), vec!["p".to_owned()])]);
    state.keymap = kaffy_ui::keymap::Keymap::with_overrides(&overrides).unwrap();
    let footer = draw_sized(&mut state, 160, 20)
        .lines()
        .last()
        .unwrap()
        .to_owned();
    assert!(footer.contains(" p  pause"), "{footer}");
    assert!(
        !footer.contains("p  produce"),
        "produce lost p and has no other key: {footer}"
    );
}

fn connectors() -> Vec<kaffy_kafka::Connector> {
    use kaffy_kafka::{ConnectConfig, ConnectState, ConnectTask, Connector, ConnectorKind};
    let task = |id, state: ConnectState, trace: Option<&str>| ConnectTask {
        id,
        state,
        worker: "connect-1:8083".to_owned(),
        trace: trace.map(str::to_owned),
    };
    let config = |pairs: &[(&str, Option<&str>)]| {
        pairs
            .iter()
            .map(|(name, value)| ConnectConfig {
                name: (*name).to_owned(),
                value: value.map(str::to_owned),
            })
            .collect()
    };
    vec![
        Connector {
            name: "inventory-cdc".to_owned(),
            kind: ConnectorKind::Source,
            state: ConnectState::Paused,
            worker: "connect-2:8083".to_owned(),
            trace: None,
            tasks: vec![task(0, ConnectState::Paused, None)],
            config: config(&[(
                "connector.class",
                Some("io.debezium.connector.postgresql.PostgresConnector"),
            )]),
            topics: None,
        },
        Connector {
            name: "user-events-to-s3".to_owned(),
            kind: ConnectorKind::Sink,
            state: ConnectState::Running,
            worker: "connect-1:8083".to_owned(),
            trace: None,
            tasks: vec![
                task(0, ConnectState::Running, None),
                task(
                    1,
                    ConnectState::Failed,
                    Some("org.apache.kafka.connect.errors.DataException: Access Denied"),
                ),
            ],
            config: config(&[
                ("aws.secret.access.key", None),
                (
                    "connector.class",
                    Some("io.confluent.connect.s3.S3SinkConnector"),
                ),
                ("topics", Some("user-events")),
            ]),
            topics: None,
        },
    ]
}

fn connect_state() -> AppState {
    let mut state = AppState::new("local", false, false);
    state.update(Action::ShowConnect);
    state.on_event(Event::Connectors(kaffy_kafka::ConnectCluster {
        version: Some("3.9.0".to_owned()),
        kafka_cluster_id: None,
        connectors: connectors(),
    }));
    state
}

#[test]
fn connectors_screen_shows_states_and_failures() {
    let mut state = connect_state();
    let screen = draw(&mut state);
    assert!(screen.contains("5 Connect"));
    assert!(screen.contains("Connect 3.9.0"));
    assert!(screen.contains("inventory-cdc"));
    assert!(screen.contains("‖ PAUSED"));
    assert!(screen.contains("1 failed · 1/2 running"));
    assert!(screen.contains("S3SinkConnector"));
    assert!(screen.contains("pause"), "footer offers the actions");
}

#[test]
fn connector_detail_shows_tasks_errors_and_hides_secrets() {
    let mut state = connect_state();
    state.update(Action::Down);
    state.update(Action::Open);
    state.on_event(Event::ConnectorDetail(connectors()[1].clone()));
    state.update(Action::Down);
    let screen = draw_sized(&mut state, 120, 24);
    assert_eq!(state.screen, Screen::ConnectorDetail);
    assert!(screen.contains("connect-user-events-to-s3"), "its group");
    assert!(screen.contains("Task 1 error"));
    assert!(screen.contains("Access Denied"));
    assert!(screen.contains("aws.secret.access.key"));
    assert!(screen.contains("(hidden)"));

    // The preview names every request it will make.
    state.update(Action::RestartTask);
    state.on_event(Event::ConnectorPlan(kaffy_kafka::ConnectorPlan::new(
        connectors()[1].clone(),
        kaffy_kafka::ConnectorAction::RestartTask(1),
    )));
    let screen = draw_sized(&mut state, 120, 24);
    assert!(screen.contains("Restart task 1 of user-events-to-s3"));
    assert!(screen.contains("POST /connectors/user-events-to-s3/tasks/1/restart"));
    assert!(screen.contains("✕ FAILED"));
}

fn governance_state(answer: kaffy_kafka::Governance) -> AppState {
    let mut state = AppState::new("prod", true, true);
    state.on_event(Event::Metadata {
        brokers: 1,
        topics: vec![TopicInfo {
            name: "orders".to_owned(),
            partitions: vec![],
        }],
    });
    state.update(Action::ShowGovernance);
    state.on_event(Event::Governance(Box::new(answer)));
    state
}

#[test]
fn governance_shows_rules_lineage_and_audit() {
    use kaffy_kafka::{
        AccessRule, AtlasTopic, AuditEntry, AuditLog, Classification, Governance, LineageNode,
        RuleEffect,
    };
    let mut state = governance_state(Governance {
        topic: "orders".to_owned(),
        access: Some(Ok(vec![AccessRule {
            effect: RuleEffect::Deny,
            users: vec![],
            groups: vec!["contractors".to_owned()],
            roles: vec!["guest".to_owned()],
            accesses: vec!["publish".to_owned()],
            policy_id: 12,
            policy: "orders owners".to_owned(),
            topics: "orders*".to_owned(),
            enabled: true,
            conditional: true,
            overrides: false,
        }])),
        atlas: Some(Ok(Some(AtlasTopic {
            qualified_name: "orders@cm".to_owned(),
            owner: Some("sales".to_owned()),
            description: None,
            classifications: vec![Classification {
                name: "PII".to_owned(),
                propagated: true,
            }],
            terms: vec![],
            upstream: vec![LineageNode {
                name: "ingest".to_owned(),
                kind: "spark_process".to_owned(),
                distance: 1,
            }],
            downstream: vec![],
            lineage_error: None,
        }))),
        audit: Some(Ok(AuditLog {
            entries: vec![AuditEntry {
                time_ms: 1_700_000_000_000,
                user: "temp-lee".to_owned(),
                access: "consume".to_owned(),
                allowed: false,
                client_ip: "10.0.0.9".to_owned(),
                policy_id: None,
            }],
            total: 31,
            denied: 3,
        })),
    });
    let screen = draw_sized(&mut state, 130, 30);
    for text in [
        "PII (inherited)",
        "← ingest (spark_process)",
        "nothing recorded",
        "✕ deny",
        "group contractors, role guest",
        "conditional",
        "tag-based policies may also apply",
        "✕ denied",
        "temp-lee",
        "3 denied",
        "no policy",
    ] {
        assert!(screen.contains(text), "{text:?} missing:\n{screen}");
    }
}

#[test]
fn governance_parts_fail_on_their_own() {
    let mut state = governance_state(kaffy_kafka::Governance {
        topic: "orders".to_owned(),
        access: Some(Ok(vec![])),
        atlas: Some(Err("atlas: connection refused".to_owned())),
        audit: None,
    });
    let screen = draw_sized(&mut state, 130, 30);
    for text in [
        "✗ atlas: connection refused",
        "No policy covers this topic",
        "Not configured · add ranger_audit",
    ] {
        assert!(screen.contains(text), "{text:?} missing:\n{screen}");
    }
    // Small terminals must not panic.
    draw_sized(&mut state, 30, 8);
}
