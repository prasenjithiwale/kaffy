//! End-to-end tests of the access screen's data against real servers. Ignored by default:
//!
//! ```sh
//! docker compose -f dev/docker-compose.ranger.yml up -d --wait
//! cargo test -p kaffy-kafka --test governance -- --ignored reads_policies_and_audit
//! ```
//!
//! The Atlas test needs an Atlas at `KAFFY_TEST_ATLAS` (default `http://127.0.0.1:21000`), such as
//! `docker run -d -p 127.0.0.1:21000:21000 sburn/apache-atlas:2.3.0` (community image, amd64 only,
//! minutes to start). It logs in as admin / admin.
//!
//! Overrides: `KAFFY_TEST_RANGER` (default `http://127.0.0.1:6080`) and `KAFFY_TEST_SOLR`
//! (default `http://127.0.0.1:8983/solr`). They create a Ranger service and audit entries
//! of their own, and delete them again. No Kafka broker is needed.

use std::time::Duration;

use kaffy_config::Config;
use kaffy_kafka::{Command, Event, Governance, RuleEffect};
use reqwest::blocking::Client;
use serde_json::{Value, json};

const PASSWORD: &str = "rangerR0cks!";

fn var(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// A Ranger service and its audit entries, removed when dropped.
struct Fixture {
    http: Client,
    ranger: String,
    solr: String,
    service: String,
}

impl Fixture {
    fn new() -> Self {
        let fixture = Self {
            http: Client::new(),
            ranger: var("KAFFY_TEST_RANGER", "http://127.0.0.1:6080"),
            solr: var("KAFFY_TEST_SOLR", "http://127.0.0.1:8983/solr"),
            service: format!("kaffy_test_{}", std::process::id()),
        };
        fixture.ranger_post(
            "service",
            json!({
                "name": fixture.service, "type": "kafka", "isEnabled": true,
                "configs": { "username": "kafka", "password": "kafka", "zookeeper.connect": "localhost:2181" }
            }),
        );
        fixture
    }

    fn ranger_post(&self, path: &str, body: Value) -> Value {
        let response = self
            .http
            .post(format!("{}/service/public/v2/api/{path}", self.ranger))
            .basic_auth("admin", Some(PASSWORD))
            .json(&body)
            .send()
            .expect("Ranger answers");
        let status = response.status();
        let text = response.text().unwrap();
        assert!(status.is_success(), "POST {path}: {status} {text}");
        serde_json::from_str(&text).unwrap()
    }

    fn solr_update(&self, body: Value) {
        let response = self
            .http
            .post(format!("{}/ranger_audits/update?commit=true", self.solr))
            .json(&body)
            .send()
            .expect("Solr answers");
        let status = response.status();
        assert!(status.is_success(), "{status} {}", response.text().unwrap());
    }

    fn describe(&self, password: &str, topic: &str) -> Governance {
        // SAFETY: only this test uses the variable.
        unsafe { std::env::set_var("KAFFY_TEST_RANGER_ADMIN", password) };
        describe(
            &format!(
                "ranger = {{ url = \"{}\", service = \"{}\", username = \"admin\", password_env = \"KAFFY_TEST_RANGER_ADMIN\" }}\n\
                 ranger_audit = {{ solr_url = \"{}\" }}\n",
                self.ranger, self.service, self.solr
            ),
            topic,
        )
    }
}

/// What a profile with these services answers about the topic.
fn describe(services: &str, topic: &str) -> Governance {
    let config = Config::from_toml_str(&format!(
        "[profiles.g]\nbootstrap_servers = \"127.0.0.1:1\"\n{services}"
    ))
    .unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut worker = kaffy_kafka::spawn(config.profile(None).unwrap()).unwrap();
        worker
            .commands
            .send(Command::DescribeGovernance(topic.to_owned()))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Event::Governance(answer) = worker.events.recv().await.unwrap() {
                    return *answer;
                }
            }
        })
        .await
        .expect("an answer within 30s")
    })
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Ranger makes a tag service (`kaffy_test_tag`) along with ours.
        for service in [self.service.as_str(), "kaffy_test_tag"] {
            let _ = self
                .http
                .delete(format!(
                    "{}/service/public/v2/api/service/name/{service}",
                    self.ranger
                ))
                .basic_auth("admin", Some(PASSWORD))
                .send();
        }
        let _ = self
            .http
            .post(format!("{}/ranger_audits/update?commit=true", self.solr))
            .json(&json!({ "delete": { "query": format!("repo:{}", self.service) } }))
            .send();
    }
}

#[test]
#[ignore = "needs Ranger and Solr"]
fn reads_policies_and_audit() {
    let fixture = Fixture::new();
    let policy = |name: &str, topic: &str| {
        json!({
            "service": fixture.service, "name": name, "policyType": 0, "isEnabled": true,
            "resources": { "topic": { "values": [topic], "isExcludes": false } },
            "policyItems": [{ "groups": ["public"], "accesses": [{ "type": "consume", "isAllowed": true }] }],
            "denyPolicyItems": [{ "users": ["admin"], "accesses": [{ "type": "publish", "isAllowed": true }] }]
        })
    };
    let id = fixture.ranger_post("policy", policy("kaffy orders", "Orders-*"))["id"]
        .as_i64()
        .unwrap();
    // More than a page, to check Ranger's paging for real.
    for i in 0..205 {
        fixture.ranger_post(
            "policy",
            policy(&format!("filler {i}"), &format!("filler-{i}")),
        );
    }
    let entry = |n: i32, user: &str, resource: &str, result: i32, policy: i64| {
        json!({
            "id": format!("{}-{n}", fixture.service), "repo": fixture.service, "repoType": 9,
            "reqUser": user, "resource": resource, "resType": "topic", "access": "consume",
            "action": "consume", "result": result, "policy": policy, "cliIP": "10.0.0.7",
            "evtTime": format!("2026-12-01T10:00:0{n}Z"), "event_count": 1
        })
    };
    fixture.solr_update(json!([
        entry(1, "app", "orders-eu", 1, id),
        entry(2, "intern", "orders-eu", 0, -1),
        entry(3, "app", "orders-eu-2", 1, id),
    ]));

    let answer = fixture.describe(PASSWORD, "orders-eu");
    assert_eq!(answer.atlas, None, "not configured");
    let rules = answer.access.unwrap().unwrap();
    let ours: Vec<_> = rules.iter().filter(|r| r.policy_id == id).collect();
    assert_eq!(ours.len(), 2, "{rules:?}");
    assert_eq!(ours[0].effect, RuleEffect::Deny);
    assert_eq!(ours[0].users, ["admin"]);
    assert_eq!(ours[1].groups, ["public"]);
    assert_eq!(ours[1].topics, "Orders-*", "matched ignoring case");
    assert!(
        rules.iter().any(|r| r.topics == "*"),
        "Ranger's default all-topics policy: {rules:?}"
    );
    assert!(rules.iter().all(|r| !r.policy.starts_with("filler")));

    let audit = answer.audit.unwrap().unwrap();
    assert_eq!((audit.total, audit.denied), (2, 1), "{audit:?}");
    assert_eq!(audit.entries[0].user, "intern", "newest first");
    assert!(!audit.entries[0].allowed);
    assert_eq!(audit.entries[1].policy_id, Some(id));

    // The last page counts too.
    let last = fixture.describe(PASSWORD, "filler-204");
    let rules = last.access.unwrap().unwrap();
    assert!(rules.iter().any(|r| r.policy == "filler 204"), "{rules:?}");

    // A wrong password only affects Ranger.
    let refused = fixture.describe("wrong", "orders-eu");
    let error = refused.access.unwrap().unwrap_err();
    assert!(error.contains("ranger refused the request"), "{error}");
    assert!(refused.audit.unwrap().is_ok());
}

/// Deletes the entities and the classification it made.
struct AtlasFixture {
    http: Client,
    url: String,
    tag: String,
    guids: Vec<String>,
}

impl AtlasFixture {
    fn post(&self, path: &str, body: Value) -> Value {
        let response = self
            .http
            .post(format!("{}/api/atlas/v2/{path}", self.url))
            .basic_auth("admin", Some("admin"))
            .json(&body)
            .send()
            .expect("Atlas answers");
        let status = response.status();
        let text = response.text().unwrap();
        assert!(status.is_success(), "POST {path}: {status} {text}");
        serde_json::from_str(&text).unwrap_or_default()
    }

    fn delete(&self, path: &str) {
        let _ = self
            .http
            .delete(format!("{}/api/atlas/v2/{path}", self.url))
            .basic_auth("admin", Some("admin"))
            .send();
    }
}

impl Drop for AtlasFixture {
    fn drop(&mut self) {
        for guid in &self.guids {
            self.delete(&format!("entity/guid/{guid}/classification/{}", self.tag));
            self.delete(&format!("entity/guid/{guid}"));
        }
        self.delete(&format!("types/typedef/name/{}", self.tag));
    }
}

#[test]
#[ignore = "needs Atlas"]
fn reads_metadata_and_lineage_from_atlas() {
    let run = std::process::id();
    let mut atlas = AtlasFixture {
        http: Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap(),
        url: var("KAFFY_TEST_ATLAS", "http://127.0.0.1:21000"),
        tag: format!("kaffy_test_tag_{run}"),
        guids: vec![],
    };
    atlas.post(
        "types/typedefs",
        json!({ "classificationDefs": [{ "name": atlas.tag, "superTypes": [], "attributeDefs": [] }] }),
    );
    // raw -> clean -> orders -> report -> summary, all with this run's names. Atlas' Kafka
    // bridge puts topics in lower case in qualified names, so `orders` does here too.
    let topic = |guid: &str, name: &str| {
        json!({ "typeName": "kafka_topic", "guid": guid, "attributes": {
            "name": name, "topic": name, "uri": name, "owner": "sales", "description": name,
            "qualifiedName": format!("{}@kaffytest", name.to_lowercase()) } })
    };
    let process = |guid: &str, name: &str, from: &str, to: &str| {
        json!({ "typeName": "Process", "guid": guid, "attributes": {
            "name": name, "qualifiedName": format!("{name}-{run}@kaffytest"),
            "inputs": [{ "typeName": "kafka_topic", "guid": from }],
            "outputs": [{ "typeName": "kafka_topic", "guid": to }] } })
    };
    let orders = format!("Kaffy-Orders-{run}");
    let created = atlas.post(
        "entity/bulk",
        json!({ "entities": [
            topic("-1", &format!("kaffy-raw-{run}")),
            topic("-2", &orders),
            topic("-3", &format!("kaffy-summary-{run}")),
            process("-4", "clean", "-1", "-2"),
            process("-5", "report", "-2", "-3"),
        ] }),
    );
    let guid = |temporary: &str| {
        created["guidAssignments"][temporary]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // Processes first, so nothing refers to the topics when they go.
    atlas.guids = ["-4", "-5", "-2", "-1", "-3"].map(guid).to_vec();
    atlas.post(
        &format!("entity/guid/{}/classifications", guid("-2")),
        json!([{ "typeName": atlas.tag }]),
    );

    // SAFETY: only this test uses the variable.
    unsafe { std::env::set_var("KAFFY_TEST_ATLAS_ADMIN", "admin") };
    let services = format!(
        "atlas = {{ url = \"{}\", cluster = \"kaffytest\", username = \"admin\", password_env = \"KAFFY_TEST_ATLAS_ADMIN\" }}\n",
        atlas.url
    );
    let answer = describe(&services, &orders)
        .atlas
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        answer.qualified_name,
        format!("{}@kaffytest", orders.to_lowercase())
    );
    assert_eq!(answer.owner.as_deref(), Some("sales"));
    assert_eq!(answer.description, None, "it only repeats the name");
    assert_eq!(answer.classifications.len(), 1);
    assert_eq!(answer.classifications[0].name, atlas.tag);
    assert!(!answer.classifications[0].propagated);
    assert_eq!(answer.lineage_error, None);
    let nodes = |nodes: &[kaffy_kafka::LineageNode]| -> Vec<(String, String, usize)> {
        nodes
            .iter()
            .map(|n| (n.name.clone(), n.kind.clone(), n.distance))
            .collect()
    };
    assert_eq!(
        nodes(&answer.upstream),
        [
            ("clean".to_owned(), "Process".to_owned(), 1),
            (format!("kaffy-raw-{run}"), "kafka_topic".to_owned(), 2)
        ]
    );
    assert_eq!(
        nodes(&answer.downstream),
        [
            ("report".to_owned(), "Process".to_owned(), 1),
            (format!("kaffy-summary-{run}"), "kafka_topic".to_owned(), 2)
        ]
    );
    // Real Atlas' answer for an unknown topic is "not there", not an error.
    assert_eq!(
        describe(&services, "kaffy-no-such-topic").atlas,
        Some(Ok(None))
    );
}
