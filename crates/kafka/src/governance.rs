//! Who may use a topic, what is known about it, and who used it: Apache Ranger's
//! policies, Apache Atlas' metadata and the access audit Ranger keeps in Solr.
//!
//! Everything here only reads. The three services are optional and independent:
//! one that is missing or down doesn't hide what the others know.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Duration;

use kaffy_config::{Profile, RestEndpoint, glob};
use reqwest::header::ACCEPT;
use reqwest::{StatusCode, Url};
use serde::Deserialize;
use serde_json::Value;

use crate::Error;
use crate::connect::error_chain;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Ranger's own default page size is 200 too.
const POLICY_PAGE: usize = 200;
/// Stops a server that ignores paging from being asked forever.
const MAX_POLICY_PAGES: usize = 100;
/// Hops up and down the lineage. Datasets and the processes between them both count.
const LINEAGE_DEPTH: usize = 3;
const AUDIT_ROWS: usize = 100;

/// What the governance services say about a topic. Each part is `None` when the
/// profile doesn't have that service, or the error it answered with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Governance {
    pub topic: String,
    /// Deny rules first, as Ranger evaluates them.
    pub access: Option<Result<Vec<AccessRule>, String>>,
    /// `Ok(None)`: Atlas doesn't know the topic.
    pub atlas: Option<Result<Option<AtlasTopic>, String>>,
    pub audit: Option<Result<AuditLog, String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RuleEffect {
    Deny,
    /// Exempt from the policy's deny rules.
    DenyExcept,
    Allow,
    /// Left out of the policy's allow rules.
    AllowExcept,
}

/// One line of a Ranger policy that covers the topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRule {
    pub effect: RuleEffect,
    pub users: Vec<String>,
    pub groups: Vec<String>,
    pub roles: Vec<String>,
    /// `publish`, `consume`, `describe`, …
    pub accesses: Vec<String>,
    pub policy_id: i64,
    pub policy: String,
    /// The policy's topic patterns, as written in Ranger.
    pub topics: String,
    /// Policies can be switched off without deleting them.
    pub enabled: bool,
    /// Has conditions or a validity period, which kaffy doesn't evaluate.
    pub conditional: bool,
    /// Overrides normal policies.
    pub overrides: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AtlasTopic {
    pub qualified_name: String,
    pub owner: Option<String>,
    pub description: Option<String>,
    pub classifications: Vec<Classification>,
    /// Glossary terms.
    pub terms: Vec<String>,
    /// Where the topic's data comes from, nearest first.
    pub upstream: Vec<LineageNode>,
    /// Where it goes.
    pub downstream: Vec<LineageNode>,
    /// The entity was found but its lineage couldn't be read.
    pub lineage_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classification {
    pub name: String,
    /// Came from another entity through lineage.
    pub propagated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageNode {
    pub name: String,
    /// The Atlas type, such as `hive_table` or `spark_process`.
    pub kind: String,
    /// Hops from the topic.
    pub distance: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditLog {
    /// Newest first; only the latest ones.
    pub entries: Vec<AuditEntry>,
    /// Every entry Solr still has for the topic.
    pub total: u64,
    pub denied: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEntry {
    /// Epoch milliseconds.
    pub time_ms: i64,
    pub user: String,
    pub access: String,
    pub allowed: bool,
    pub client_ip: String,
    /// The policy that decided, when one did.
    pub policy_id: Option<i64>,
}

pub struct GovernanceClient {
    ranger: Option<(Rest, String)>,
    atlas: Option<(Rest, String)>,
    audit: Option<Audit>,
}

struct Audit {
    rest: Rest,
    collection: String,
    service: String,
}

impl GovernanceClient {
    pub fn for_profile(profile: &Profile) -> Result<Self, Error> {
        let rest = |name, section, endpoint: Option<RestEndpoint>| {
            endpoint
                .map(|e| Rest::new(name, section, e))
                .transpose()
                .map_err(Error::Governance)
        };
        let ranger = rest("ranger", "ranger", profile.resolved_ranger()?)?;
        let atlas = rest("atlas", "atlas", profile.resolved_atlas()?)?;
        let audit = rest("solr", "ranger_audit", profile.resolved_ranger_audit()?)?;
        Ok(Self {
            ranger: ranger.zip(profile.ranger.as_ref().map(|r| r.service.clone())),
            atlas: atlas.zip(profile.atlas.as_ref().map(|a| a.cluster.clone())),
            audit: audit.map(|rest| Audit {
                rest,
                collection: profile
                    .ranger_audit
                    .as_ref()
                    .and_then(|a| a.collection.clone())
                    .unwrap_or_else(|| "ranger_audits".to_owned()),
                service: profile.audit_service().unwrap_or_default().to_owned(),
            }),
        })
    }

    pub async fn describe(&self, topic: String) -> Governance {
        let (access, atlas, audit) = tokio::join!(
            async {
                match &self.ranger {
                    Some((rest, service)) => Some(access_rules(rest, service, &topic).await),
                    None => None,
                }
            },
            async {
                match &self.atlas {
                    Some((rest, cluster)) => Some(atlas_topic(rest, cluster, &topic).await),
                    None => None,
                }
            },
            async {
                match &self.audit {
                    Some(audit) => Some(audit.log(&topic).await),
                    None => None,
                }
            },
        );
        Governance {
            topic,
            access,
            atlas,
            audit,
        }
    }
}

/// A JSON API behind basic auth.
struct Rest {
    /// For error messages.
    name: &'static str,
    /// Its section in the profile.
    section: &'static str,
    base: Url,
    basic_auth: Option<(String, String)>,
    http: reqwest::Client,
}

struct Failure {
    /// The status and body, when there was an answer.
    answer: Option<(StatusCode, String)>,
    message: String,
}

impl Rest {
    fn new(
        name: &'static str,
        section: &'static str,
        endpoint: RestEndpoint,
    ) -> Result<Self, String> {
        let url = &endpoint.url;
        let base = Url::parse(url).map_err(|e| format!("{section} url {url:?}: {e}"))?;
        if !matches!(base.scheme(), "http" | "https") {
            return Err(format!("{section} url {url:?} is not an http(s) url"));
        }
        let mut http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("kaffy/", env!("CARGO_PKG_VERSION")));
        if let Some(path) = &endpoint.ca_location {
            let ca = |e: &dyn std::fmt::Display| {
                format!("{section} ca_location {}: {e}", path.display())
            };
            let pem = std::fs::read(path).map_err(|e| ca(&e))?;
            let certificates =
                reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| ca(&error_chain(&e)))?;
            if certificates.is_empty() {
                return Err(ca(&"no PEM certificate in it"));
            }
            for certificate in certificates {
                http = http.add_root_certificate(certificate);
            }
        }
        Ok(Self {
            name,
            section,
            base,
            basic_auth: endpoint.basic_auth,
            http: http
                .build()
                .map_err(|e| format!("{section} client: {}", error_chain(&e)))?,
        })
    }

    async fn get(&self, segments: &[&str], query: &[(&str, &str)]) -> Result<Value, Failure> {
        let name = self.name;
        let failure = |message: String| Failure {
            answer: None,
            message,
        };
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("http urls have a path")
            .pop_if_empty()
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut request = self.http.get(url).header(ACCEPT, "application/json");
        if let Some((user, password)) = &self.basic_auth {
            request = request.basic_auth(user, Some(password));
        }
        let response = request
            .send()
            .await
            .map_err(|e| failure(format!("{name}: {}", error_chain(&e.without_url()))))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| failure(format!("{name}: {}", error_chain(&e.without_url()))))?;
        if status.is_success() {
            // A login page answers 200 with HTML when the user isn't signed in.
            return serde_json::from_str(&body).map_err(|_| {
                failure(format!(
                    "{name}: the answer is not JSON; check {}'s url and login",
                    self.section
                ))
            });
        }
        let message = match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => format!(
                "{name} refused the request ({status}); check {}'s username, password_env and permissions",
                self.section
            ),
            _ => match error_message(&body) {
                Some(message) => format!("{name}: {message}"),
                None => format!("{name}: {status}"),
            },
        };
        Err(Failure {
            answer: Some((status, body)),
            message,
        })
    }
}

/// The message in Ranger's, Atlas' and Solr's error bodies.
fn error_message(body: &str) -> Option<String> {
    let json: Value = serde_json::from_str(body).ok()?;
    [
        &json["msgDesc"],
        &json["errorMessage"],
        &json["error"]["msg"],
    ]
    .into_iter()
    .find_map(Value::as_str)
    .map(str::to_owned)
}

// --- Ranger ---------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Policy {
    #[serde(default)]
    id: i64,
    #[serde(default)]
    name: String,
    #[serde(default = "enabled")]
    is_enabled: bool,
    /// 0 is access; masking and row filters don't apply to Kafka.
    #[serde(default)]
    policy_type: Option<i32>,
    /// 1 overrides normal policies.
    #[serde(default)]
    policy_priority: Option<i32>,
    #[serde(default)]
    resources: Option<BTreeMap<String, Resource>>,
    #[serde(default)]
    additional_resources: Option<Vec<BTreeMap<String, Resource>>>,
    #[serde(default)]
    policy_items: Option<Vec<PolicyItem>>,
    #[serde(default)]
    deny_policy_items: Option<Vec<PolicyItem>>,
    #[serde(default)]
    allow_exceptions: Option<Vec<PolicyItem>>,
    #[serde(default)]
    deny_exceptions: Option<Vec<PolicyItem>>,
    #[serde(default)]
    is_deny_all_else: Option<bool>,
    #[serde(default)]
    conditions: Option<Vec<Value>>,
    #[serde(default)]
    validity_schedules: Option<Vec<Value>>,
}

fn enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resource {
    #[serde(default)]
    values: Vec<String>,
    #[serde(default)]
    is_excludes: Option<bool>,
}

#[derive(Deserialize)]
struct PolicyItem {
    #[serde(default)]
    accesses: Option<Vec<Access>>,
    #[serde(default)]
    users: Option<Vec<String>>,
    #[serde(default)]
    groups: Option<Vec<String>>,
    #[serde(default)]
    roles: Option<Vec<String>>,
    #[serde(default)]
    conditions: Option<Vec<Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Access {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    is_allowed: Option<bool>,
}

impl Resource {
    /// As Ranger's Kafka service matches topics: wildcards, ignoring case.
    fn covers(&self, topic: &str) -> bool {
        let topic = topic.to_lowercase();
        self.values.iter().any(|v| glob(&v.to_lowercase(), &topic))
            != self.is_excludes.unwrap_or(false)
    }

    fn describe(&self) -> String {
        let values = self.values.join(", ");
        if self.is_excludes.unwrap_or(false) {
            format!("all but {values}")
        } else {
            values
        }
    }
}

async fn access_rules(rest: &Rest, service: &str, topic: &str) -> Result<Vec<AccessRule>, String> {
    let mut policies: Vec<Policy> = Vec::new();
    let mut seen = HashSet::new();
    for page in 0..MAX_POLICY_PAGES {
        let start = (page * POLICY_PAGE).to_string();
        let answer = rest
            .get(
                &[
                    "service", "public", "v2", "api", "service", service, "policy",
                ],
                &[
                    ("startIndex", start.as_str()),
                    ("pageSize", &POLICY_PAGE.to_string()),
                ],
            )
            .await
            .map_err(|f| f.message)?;
        let batch: Vec<Policy> = serde_json::from_value(answer)
            .map_err(|e| format!("unexpected answer from ranger: {e}"))?;
        let full = batch.len() >= POLICY_PAGE;
        let before = policies.len();
        policies.extend(batch.into_iter().filter(|p| seen.insert(p.id)));
        if !full || policies.len() == before {
            return Ok(rules_for(topic, policies));
        }
    }
    // Leaving rules out silently would be misleading here.
    Err(format!(
        "ranger: more than {} policies in {service}; giving up",
        POLICY_PAGE * MAX_POLICY_PAGES
    ))
}

/// The policies' rules that cover `topic`.
fn rules_for(topic: &str, policies: Vec<Policy>) -> Vec<AccessRule> {
    let mut rules = Vec::new();
    for policy in policies {
        if policy.policy_type.unwrap_or(0) != 0 {
            continue;
        }
        let Some(resource) = policy
            .resources
            .iter()
            .chain(policy.additional_resources.iter().flatten())
            .filter_map(|r| r.get("topic"))
            .find(|r| r.covers(topic))
        else {
            continue;
        };
        let topics = resource.describe();
        let is_set = |v: &Option<Vec<Value>>| v.as_ref().is_some_and(|v| !v.is_empty());
        let conditional = is_set(&policy.conditions) || is_set(&policy.validity_schedules);
        let rule = |effect, item: PolicyItem| AccessRule {
            effect,
            users: item.users.unwrap_or_default(),
            groups: item.groups.unwrap_or_default(),
            roles: item.roles.unwrap_or_default(),
            accesses: item
                .accesses
                .unwrap_or_default()
                .into_iter()
                .filter(|a| a.is_allowed.unwrap_or(true))
                .map(|a| a.kind)
                .collect(),
            policy_id: policy.id,
            policy: policy.name.clone(),
            topics: topics.clone(),
            enabled: policy.is_enabled,
            conditional: conditional || is_set(&item.conditions),
            overrides: policy.policy_priority == Some(1),
        };
        for (effect, items) in [
            (RuleEffect::Deny, policy.deny_policy_items),
            (RuleEffect::DenyExcept, policy.deny_exceptions),
            (RuleEffect::Allow, policy.policy_items),
            (RuleEffect::AllowExcept, policy.allow_exceptions),
        ] {
            rules.extend(items.into_iter().flatten().map(|item| rule(effect, item)));
        }
        if policy.is_deny_all_else.unwrap_or(false) {
            rules.push(rule(
                RuleEffect::Deny,
                PolicyItem {
                    accesses: Some(vec![Access {
                        kind: "everything not allowed here".to_owned(),
                        is_allowed: None,
                    }]),
                    users: Some(vec!["everyone else".to_owned()]),
                    groups: None,
                    roles: None,
                    conditions: None,
                },
            ));
        }
    }
    // Override policies win over normal ones; disabled ones don't count at all.
    rules.sort_by_key(|r| (!r.enabled, !r.overrides, r.effect, r.policy_id));
    rules
}

// --- Atlas ----------------------------------------------------------------

#[derive(Deserialize)]
struct EntityAnswer {
    entity: Entity,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entity {
    guid: String,
    #[serde(default)]
    attributes: BTreeMap<String, Value>,
    #[serde(default)]
    classifications: Option<Vec<EntityClassification>>,
    #[serde(default)]
    relationship_attributes: Option<BTreeMap<String, Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntityClassification {
    type_name: String,
    /// The entity it was put on.
    #[serde(default)]
    entity_guid: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lineage {
    #[serde(default)]
    guid_entity_map: Option<HashMap<String, LineageEntity>>,
    #[serde(default)]
    relations: Option<Vec<Relation>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LineageEntity {
    #[serde(default)]
    type_name: String,
    #[serde(default)]
    display_text: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Relation {
    from_entity_id: String,
    to_entity_id: String,
}

async fn atlas_topic(
    rest: &Rest,
    cluster: &str,
    topic: &str,
) -> Result<Option<AtlasTopic>, String> {
    // Atlas' Kafka bridge and hooks put the topic in lower case; other tools may not.
    let mut names = vec![format!("{topic}@{cluster}")];
    let lower = format!("{}@{cluster}", topic.to_lowercase());
    if lower != names[0] {
        names.push(lower);
    }
    for name in names {
        let answer = rest
            .get(
                &[
                    "api",
                    "atlas",
                    "v2",
                    "entity",
                    "uniqueAttribute",
                    "type",
                    "kafka_topic",
                ],
                &[("attr:qualifiedName", &name)],
            )
            .await;
        let answer = match answer {
            Ok(answer) => answer,
            Err(f) if is_unknown_entity(&f) => continue,
            Err(f) => return Err(f.message),
        };
        let EntityAnswer { entity } = serde_json::from_value(answer)
            .map_err(|e| format!("unexpected answer from atlas: {e}"))?;
        let depth = LINEAGE_DEPTH.to_string();
        let lineage = rest
            .get(
                &["api", "atlas", "v2", "lineage", &entity.guid],
                &[("direction", "BOTH"), ("depth", &depth)],
            )
            .await
            .map_err(|f| f.message)
            .and_then(|v| {
                serde_json::from_value::<Lineage>(v)
                    .map_err(|e| format!("unexpected lineage from atlas: {e}"))
            });
        return Ok(Some(describe_entity(name, entity, lineage)));
    }
    Ok(None)
}

/// Atlas' own "no such entity", as opposed to a 404 from a wrong URL.
fn is_unknown_entity(failure: &Failure) -> bool {
    failure.answer.as_ref().is_some_and(|(status, body)| {
        *status == StatusCode::NOT_FOUND && body.contains("ATLAS-404-00-009")
    })
}

fn describe_entity(
    qualified_name: String,
    entity: Entity,
    lineage: Result<Lineage, String>,
) -> AtlasTopic {
    let text = |name: &str| {
        entity
            .attributes
            .get(name)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
    };
    let terms = entity
        .relationship_attributes
        .as_ref()
        .and_then(|r| r.get("meanings"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|m| m["displayText"].as_str().map(str::to_owned))
        .collect();
    let (upstream, downstream, lineage_error) = match lineage {
        Ok(lineage) => (
            walk(&lineage, &entity.guid, true),
            walk(&lineage, &entity.guid, false),
            None,
        ),
        Err(e) => (vec![], vec![], Some(e)),
    };
    AtlasTopic {
        qualified_name,
        owner: text("owner"),
        // The Kafka bridge sets the description to the topic's name, which says nothing.
        description: text("description").filter(|d| Some(d) != text("name").as_ref()),
        classifications: entity
            .classifications
            .unwrap_or_default()
            .into_iter()
            .map(|c| Classification {
                propagated: c.entity_guid.is_some_and(|g| g != entity.guid),
                name: c.type_name,
            })
            .collect(),
        terms,
        upstream,
        downstream,
        lineage_error,
    }
}

/// Everything reachable from `start` against (`up`) or along the data flow,
/// nearest first.
fn walk(lineage: &Lineage, start: &str, up: bool) -> Vec<LineageNode> {
    let mut next: HashMap<&str, Vec<&str>> = HashMap::new();
    for relation in lineage.relations.iter().flatten() {
        let (from, to) = (
            relation.from_entity_id.as_str(),
            relation.to_entity_id.as_str(),
        );
        let (key, value) = if up { (to, from) } else { (from, to) };
        next.entry(key).or_default().push(value);
    }
    let mut nodes = Vec::new();
    let mut seen = HashSet::from([start]);
    let mut queue = VecDeque::from([(start, 0)]);
    while let Some((guid, distance)) = queue.pop_front() {
        for neighbour in next.get(guid).into_iter().flatten() {
            if !seen.insert(neighbour) {
                continue;
            }
            let distance = distance + 1;
            queue.push_back((neighbour, distance));
            let entity = lineage
                .guid_entity_map
                .as_ref()
                .and_then(|m| m.get(*neighbour));
            nodes.push(LineageNode {
                name: entity
                    .and_then(|e| e.display_text.clone())
                    .unwrap_or_else(|| (*neighbour).to_owned()),
                kind: entity.map(|e| e.type_name.clone()).unwrap_or_default(),
                distance,
            });
        }
    }
    nodes.sort_by(|a, b| (a.distance, &a.name).cmp(&(b.distance, &b.name)));
    nodes
}

// --- Solr -----------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuditDocument {
    evt_time: String,
    #[serde(default)]
    req_user: String,
    #[serde(default)]
    access: String,
    #[serde(default)]
    action: String,
    #[serde(default)]
    result: i32,
    #[serde(default, rename = "cliIP")]
    client_ip: String,
    #[serde(default)]
    policy: Option<i64>,
}

impl Audit {
    async fn log(&self, topic: &str) -> Result<AuditLog, String> {
        let repo = format!("repo:{}", solr_phrase(&self.service));
        let resource = format!("resource:{}", solr_phrase(topic));
        let answer = self
            .rest
            .get(
                &[&self.collection, "select"],
                &[
                    ("q", "*:*"),
                    ("fq", &repo),
                    ("fq", &resource),
                    ("fq", "resType:topic"),
                    ("sort", "evtTime desc"),
                    ("rows", &AUDIT_ROWS.to_string()),
                    ("facet", "true"),
                    ("facet.query", "result:0"),
                    ("wt", "json"),
                ],
            )
            .await
            .map_err(|f| f.message)?;
        parse_audit(answer)
    }
}

fn parse_audit(answer: Value) -> Result<AuditLog, String> {
    let documents: Vec<AuditDocument> = serde_json::from_value(answer["response"]["docs"].clone())
        .map_err(|e| format!("unexpected answer from solr: {e}"))?;
    let entries = documents
        .into_iter()
        .map(|d| {
            let time = chrono::DateTime::parse_from_rfc3339(&d.evt_time)
                .map_err(|e| format!("unexpected time {:?} from solr: {e}", d.evt_time))?;
            Ok(AuditEntry {
                time_ms: time.timestamp_millis(),
                user: d.req_user,
                access: if d.access.is_empty() {
                    d.action
                } else {
                    d.access
                },
                allowed: d.result == 1,
                client_ip: d.client_ip,
                // -1 when no policy matched.
                policy_id: d.policy.filter(|id| *id > 0),
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(AuditLog {
        entries,
        total: answer["response"]["numFound"].as_u64().unwrap_or(0),
        denied: answer["facet_counts"]["facet_queries"]["result:0"]
            .as_u64()
            .unwrap_or(0),
    })
}

/// A quoted Solr phrase, so nothing in the value is read as query syntax.
fn solr_phrase(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// Answers every request with what `route` makes of its request line.
    async fn serve(
        route: impl Fn(&str) -> (u16, String) + Send + 'static,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0; 8192];
                let mut read = 0;
                while !buffer[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buffer[read..]).await.unwrap() {
                        0 => break,
                        n => read += n,
                    }
                }
                let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                let (status, body) = route(request.lines().next().unwrap_or(""));
                let answer = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (url, task)
    }

    fn rest(url: &str) -> Rest {
        Rest::new(
            "ranger",
            "ranger",
            RestEndpoint {
                url: url.to_owned(),
                basic_auth: Some(("u".to_owned(), "p".to_owned())),
                ca_location: None,
            },
        )
        .unwrap()
    }

    fn policies(value: Value) -> Vec<Policy> {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn rules_cover_the_topic_and_put_denials_first() {
        let item = |user: &str, access: &str| json!({ "users": [user], "accesses": [{ "type": access, "isAllowed": true }] });
        let rules = rules_for(
            "Orders-eu",
            policies(json!([
                { "id": 1, "name": "orders", "resources": { "topic": { "values": ["orders*"] } },
                  "policyItems": [item("app", "consume")],
                  "denyPolicyItems": [item("intern", "publish")] },
                { "id": 2, "name": "other", "resources": { "topic": { "values": ["payments"] } },
                  "policyItems": [item("x", "consume")] },
                { "id": 3, "name": "not hr", "resources": { "topic": { "values": ["hr-?"], "isExcludes": true } },
                  "policyItems": [item("etl", "consume")], "validitySchedules": [{ "endTime": "2027" }] },
                { "id": 4, "name": "groups", "resources": { "consumergroup": { "values": ["*"] } },
                  "policyItems": [item("y", "consume")] },
                { "id": 5, "name": "off", "isEnabled": false, "resources": { "topic": { "values": ["*"] } },
                  "denyPolicyItems": [item("z", "consume")] },
                { "id": 6, "name": "extra", "resources": { "topic": { "values": ["a"] } },
                  "additionalResources": [{ "topic": { "values": ["ORDERS-EU"] } }],
                  "policyPriority": 1, "isDenyAllElse": true, "policyItems": null }
            ])),
        );
        let got: Vec<_> = rules
            .iter()
            .map(|r| (r.policy_id, r.effect, r.users[0].as_str()))
            .collect();
        assert_eq!(
            got,
            [
                (6, RuleEffect::Deny, "everyone else"),
                (1, RuleEffect::Deny, "intern"),
                (1, RuleEffect::Allow, "app"),
                (3, RuleEffect::Allow, "etl"),
                (5, RuleEffect::Deny, "z"),
            ],
            "override first, disabled last"
        );
        assert_eq!(rules[3].topics, "all but hr-?");
        assert!(rules[3].conditional && !rules[2].conditional);
        assert!(!rules[4].enabled);
    }

    #[tokio::test]
    async fn reads_every_page_of_policies() {
        let (url, _task) = serve(|line| {
            assert!(
                line.starts_with("GET /service/public/v2/api/service/my%20kafka/policy?"),
                "{line}"
            );
            let page = |ids: std::ops::Range<usize>| {
                let list: Vec<_> = ids
                    .map(|id| {
                        json!({ "id": id, "name": "p", "resources": { "topic": { "values": ["*"] } },
                        "policyItems": [{ "groups": ["public"] }] })
                    })
                    .collect();
                (200, json!(list).to_string())
            };
            if line.contains("startIndex=0&") {
                page(0..POLICY_PAGE)
            } else {
                page(POLICY_PAGE..POLICY_PAGE + 5)
            }
        })
        .await;
        let rules = access_rules(&rest(&url), "my kafka", "t").await.unwrap();
        assert_eq!(rules.len(), POLICY_PAGE + 5);
    }

    #[tokio::test]
    async fn errors_say_what_to_check() {
        let (url, _task) = serve(|line| {
            if line.contains("denied") {
                (401, String::new())
            } else if line.contains("login") {
                (200, "<html>sign in</html>".to_owned())
            } else {
                (400, json!({ "msgDesc": "service not found" }).to_string())
            }
        })
        .await;
        let rest = rest(&url);
        for (service, expected) in [
            ("denied", "check ranger's username"),
            ("login", "not JSON"),
            ("nope", "ranger: service not found"),
        ] {
            let error = access_rules(&rest, service, "t").await.unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn atlas_falls_back_to_lower_case_and_walks_the_lineage() {
        let (url, _task) = serve(|line| {
            if line.contains("/lineage/g1") {
                let node = |kind: &str, name: &str| json!({ "typeName": kind, "displayText": name });
                let edge = |a: &str, b: &str| json!({ "fromEntityId": a, "toEntityId": b });
                (200, json!({
                    "guidEntityMap": { "g1": node("kafka_topic", "Orders"), "p1": node("spark_process", "ingest"),
                        "db": node("rdbms_table", "shop.orders"), "p2": node("hive_process", "load"), "h": node("hive_table", "dw.orders") },
                    "relations": [edge("db", "p1"), edge("p1", "g1"), edge("g1", "p2"), edge("p2", "h"), edge("h", "p2")]
                }).to_string())
            } else if line.contains("orders%40cm") {
                (200, json!({ "entity": { "guid": "g1",
                    "attributes": { "name": "Orders", "description": "Orders", "owner": "sales", "partitionCount": 3 },
                    "classifications": [{ "typeName": "PII", "entityGuid": "g1" }, { "typeName": "GDPR", "entityGuid": "db" }],
                    "relationshipAttributes": { "meanings": [{ "displayText": "Customer order" }] } } }).to_string())
            } else {
                (404, json!({ "errorCode": "ATLAS-404-00-009", "errorMessage": "Instance kafka_topic does not exist" }).to_string())
            }
        })
        .await;
        let atlas = rest(&url);
        let topic = atlas_topic(&atlas, "cm", "Orders").await.unwrap().unwrap();
        assert_eq!(topic.qualified_name, "orders@cm");
        assert_eq!(topic.owner.as_deref(), Some("sales"));
        assert_eq!(topic.description, None, "just the topic's name");
        assert_eq!(topic.terms, ["Customer order"]);
        assert!(!topic.classifications[0].propagated && topic.classifications[1].propagated);
        let names = |nodes: &[LineageNode]| -> Vec<(String, usize)> {
            nodes.iter().map(|n| (n.name.clone(), n.distance)).collect()
        };
        assert_eq!(
            names(&topic.upstream),
            [("ingest".to_owned(), 1), ("shop.orders".to_owned(), 2)]
        );
        assert_eq!(
            names(&topic.downstream),
            [("load".to_owned(), 1), ("dw.orders".to_owned(), 2)]
        );
        assert_eq!(atlas_topic(&atlas, "cm", "gone").await, Ok(None));
    }

    #[tokio::test]
    async fn a_404_that_is_not_from_atlas_is_an_error() {
        let (url, _task) = serve(|_| (404, "nothing here".to_owned())).await;
        let error = atlas_topic(&rest(&url), "cm", "t").await.unwrap_err();
        assert!(error.contains("404"), "{error}");
    }

    #[test]
    fn reads_the_audit() {
        let log = parse_audit(json!({
            "response": { "numFound": 7, "docs": [
                { "evtTime": "2026-12-21T10:00:00.123Z", "reqUser": "intern", "access": "publish", "result": 0, "cliIP": "10.0.0.9", "policy": 4 },
                { "evtTime": "2026-12-21T09:00:00Z", "reqUser": "app", "action": "consume", "result": 1, "policy": -1 }
            ] },
            "facet_counts": { "facet_queries": { "result:0": 2 } }
        }))
        .unwrap();
        assert_eq!((log.total, log.denied), (7, 2));
        assert!(!log.entries[0].allowed);
        assert_eq!(log.entries[0].policy_id, Some(4));
        assert_eq!(log.entries[1].access, "consume");
        assert_eq!(log.entries[1].policy_id, None);
    }

    #[test]
    fn solr_values_are_quoted() {
        assert_eq!(solr_phrase(r#"a" OR *:* \"#), r#""a\" OR *:* \\""#);
    }

    #[test]
    fn a_missing_ca_file_names_the_section() {
        let result = Rest::new(
            "atlas",
            "atlas",
            RestEndpoint {
                url: "https://a".to_owned(),
                basic_auth: None,
                ca_location: Some("/nonexistent/ca.pem".into()),
            },
        );
        let error = result.err().unwrap();
        assert!(error.contains("atlas ca_location"), "{error}");
    }
}
