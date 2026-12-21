use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::StreamExt;
use kaffy_config::Profile;
use kaffy_schema::Registry;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{BorrowedMessage, Headers, Message, OwnedHeaders};
use rdkafka::metadata::Metadata;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::admin::{self, Admin};
use crate::connect::ConnectClient;
use crate::decoders::Decoders;
use crate::governance::GovernanceClient;
use crate::groups::Groups;
use crate::kerberos;
use crate::msk_iam::Auth;
use crate::replay;
use crate::{
    BrokerInfo, ClusterInfo, Command, EVENT_BUFFER, Error, Event, Header, Operation, PartitionInfo,
    Payload, ProduceRequest, Record, StartAt, TopicInfo, Worker,
};

const METADATA_TIMEOUT: Duration = Duration::from_secs(10);

/// Starts a worker connected to the cluster described by `profile`.
///
/// Fails fast on configuration problems (missing secrets, unknown librdkafka
/// properties). Connection errors arrive later as [`Event::Error`].
pub fn spawn(profile: &Profile) -> Result<Worker, Error> {
    kerberos::check_supported(profile)?;
    let kerberos_login = profile.kerberos_login();
    if let Some(login) = &kerberos_login {
        // Before any client exists, so the first connection already has a ticket.
        kerberos::login(login).map_err(Error::Auth)?;
    } else {
        kerberos::require_ticket(profile)?;
    }
    let mut base = ClientConfig::new();
    base.set("client.id", "kaffy");
    for (key, value) in profile.librdkafka_properties()? {
        base.set(key, value);
    }
    let auth = Auth::for_profile(profile);
    let metadata: Arc<BaseConsumer> = Arc::new(viewer_config(&base).create()?);
    auth.attach(&metadata).map_err(Error::Auth)?;
    let registry = match profile.resolved_schema_registry()? {
        Some(sr) => Some(Arc::new(
            Registry::new(&sr.url, sr.basic_auth).map_err(Error::SchemaRegistry)?,
        )),
        None => None,
    };
    let decoders = Decoders::new(registry.clone(), &profile.protobuf).map_err(Error::Protobuf)?;
    let connect = match profile.resolved_connect()? {
        Some(c) => Some(Arc::new(
            ConnectClient::new(&c.url, c.basic_auth).map_err(Error::Connect)?,
        )),
        None => None,
    };

    let governance = Arc::new(GovernanceClient::for_profile(profile)?);

    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let (event_tx, event_rx) = mpsc::channel(EVENT_BUFFER);
    let ctx = Context {
        groups: Arc::new(Groups::new(
            base.clone(),
            metadata.clone(),
            auth.clone(),
            profile.groups.clone(),
        )),
        auth,
        base,
        metadata,
        registry,
        connect,
        governance,
        decoders,
        producer: Arc::new(OnceLock::new()),
        admin: Arc::new(OnceLock::new()),
        read_only: profile.read_only,
        events: event_tx,
    };
    match kerberos_login {
        Some(login) => {
            tokio::spawn(kerberos::keep_logged_in(login, ctx.events.clone()));
        }
        None if kerberos::uses_ticket_cache(profile) => {
            tokio::spawn(kerberos::watch_ticket(ctx.events.clone()));
        }
        None => {}
    }
    tokio::spawn(run(ctx, command_rx));
    Ok(Worker {
        commands: command_tx,
        events: event_rx,
    })
}

/// Consumer settings that never touch real consumer groups: partitions are
/// assigned manually, so the group id is never joined and nothing is committed.
fn viewer_config(base: &ClientConfig) -> ClientConfig {
    let mut config = base.clone();
    config
        .set("group.id", format!("kaffy-viewer-{}", std::process::id()))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest");
    config
}

/// Producer settings shared by produce and replay.
fn producer_config(base: &ClientConfig) -> ClientConfig {
    let mut config = base.clone();
    config
        // Same key-to-partition mapping as the Java client, so keyed records land
        // where Java producers would put them.
        .set("partitioner", "murmur2_random")
        // Keeps per-partition order on retries without needing idempotence ACLs.
        .set("max.in.flight.requests.per.connection", "1")
        .set("linger.ms", "5");
    config
}

struct Tail {
    control: mpsc::UnboundedSender<Command>,
    task: JoinHandle<()>,
}

#[derive(Clone)]
struct Context {
    base: ClientConfig,
    metadata: Arc<BaseConsumer>,
    groups: Arc<Groups>,
    registry: Option<Arc<Registry>>,
    connect: Option<Arc<ConnectClient>>,
    governance: Arc<GovernanceClient>,
    decoders: Decoders,
    auth: Auth,
    /// Created on the first write, so read-only sessions never open one.
    producer: Arc<OnceLock<Arc<FutureProducer>>>,
    /// Created on first use, like the producer.
    admin: Arc<OnceLock<Arc<Admin>>>,
    read_only: bool,
    events: mpsc::Sender<Event>,
}

impl Context {
    fn producer(&self) -> Result<FutureProducer, String> {
        if let Some(producer) = self.producer.get() {
            return Ok(FutureProducer::clone(producer));
        }
        let producer: Arc<FutureProducer> = Arc::new(
            producer_config(&self.base)
                .create()
                .map_err(|e| format!("creating producer: {e}"))?,
        );
        self.auth.attach(&producer)?;
        Ok(FutureProducer::clone(
            self.producer.get_or_init(|| producer),
        ))
    }

    fn admin(&self) -> Result<&Admin, String> {
        if let Some(admin) = self.admin.get() {
            return Ok(admin);
        }
        let admin: Arc<Admin> = Arc::new(
            self.base
                .create()
                .map_err(|e| format!("creating admin client: {e}"))?,
        );
        self.auth.attach(&admin)?;
        Ok(self.admin.get_or_init(|| admin))
    }

    /// Runs async `work` that needs the admin client and reports its result.
    fn with_admin<T, F>(
        &self,
        operation: Operation,
        work: impl FnOnce(Context) -> F + Send + 'static,
        to_event: impl FnOnce(T) -> Event + Send + 'static,
    ) where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    {
        let ctx = self.clone();
        tokio::spawn(async move {
            let events = ctx.events.clone();
            let event = match work(ctx).await {
                Ok(value) => to_event(value),
                Err(message) => Event::Failed { operation, message },
            };
            let _ = events.send(event).await;
        });
    }

    /// The profile's Schema Registry, or why there is none.
    fn registry(&self) -> Result<Arc<Registry>, String> {
        self.registry.clone().ok_or_else(|| {
            "this profile has no Schema Registry: set schema_registry in its config, or pass --schema-registry"
                .to_owned()
        })
    }

    /// The profile's Kafka Connect cluster, or why there is none.
    fn connect(&self) -> Result<Arc<ConnectClient>, String> {
        self.connect.clone().ok_or_else(|| NO_CONNECT.to_owned())
    }

    /// Runs blocking `work` off the async threads and reports its result.
    fn blocking<T: Send + 'static>(
        &self,
        operation: Operation,
        work: impl FnOnce() -> Result<T, String> + Send + 'static,
        to_event: impl FnOnce(T) -> Event + Send + 'static,
    ) {
        let events = self.events.clone();
        tokio::spawn(async move {
            let event = match tokio::task::spawn_blocking(work).await {
                Ok(Ok(value)) => to_event(value),
                Ok(Err(message)) => Event::Failed { operation, message },
                Err(e) => Event::Failed {
                    operation,
                    message: format!("internal error: {e}"),
                },
            };
            let _ = events.send(event).await;
        });
    }

    /// Writes are refused here as well as in the UI.
    fn refuse_if_read_only(&self, operation: Operation) -> bool {
        if self.read_only {
            let events = self.events.clone();
            tokio::spawn(async move {
                let _ = events
                    .send(Event::Failed {
                        operation,
                        message: READ_ONLY.to_owned(),
                    })
                    .await;
            });
        }
        self.read_only
    }
}

const NO_CONNECT: &str = "this profile has no Kafka Connect: set connect = { url = \"...\" } in its config, or pass --connect";

const READ_ONLY: &str =
    "this profile is read-only; set read_only = false in its config to allow changes";

async fn run(ctx: Context, mut commands: mpsc::UnboundedReceiver<Command>) {
    let mut tail: Option<Tail> = None;
    let mut replay: Option<(oneshot::Sender<()>, JoinHandle<()>)> = None;
    while let Some(command) = commands.recv().await {
        match command {
            Command::ListTopics => {
                let metadata = ctx.metadata.clone();
                let events = ctx.events.clone();
                tokio::spawn(async move {
                    let event = match tokio::task::spawn_blocking(move || fetch_topics(&metadata))
                        .await
                        .expect("metadata task panicked")
                    {
                        Ok((brokers, topics)) => Event::Metadata { brokers, topics },
                        Err(e) => Event::Error(format!("metadata: {e}")),
                    };
                    let _ = events.send(event).await;
                });
            }
            Command::DescribeCluster => {
                let metadata = ctx.metadata.clone();
                let events = ctx.events.clone();
                tokio::spawn(async move {
                    let event = match tokio::task::spawn_blocking(move || fetch_cluster(&metadata))
                        .await
                        .expect("metadata task panicked")
                    {
                        Ok(cluster) => Event::Cluster(cluster),
                        Err(e) => Event::Failed {
                            operation: Operation::DescribeCluster,
                            message: format!("cluster: {e}"),
                        },
                    };
                    let _ = events.send(event).await;
                });
            }
            Command::Tail {
                session,
                topic,
                start,
                page,
            } => {
                if let Some(old) = tail.take() {
                    old.task.abort();
                }
                let (control, control_rx) = mpsc::unbounded_channel();
                let task = tokio::spawn(run_tail(
                    viewer_config(&ctx.base),
                    ctx.auth.clone(),
                    ctx.decoders.clone(),
                    session,
                    topic,
                    TailStart { at: start, page },
                    control_rx,
                    ctx.events.clone(),
                ));
                tail = Some(Tail { control, task });
            }
            Command::StopTail => {
                if let Some(old) = tail.take() {
                    old.task.abort();
                }
            }
            Command::Pause | Command::Resume | Command::NextPage => {
                if let Some(tail) = &tail {
                    let _ = tail.control.send(command);
                }
            }
            Command::ListGroups => {
                let groups = ctx.groups.clone();
                ctx.blocking(
                    Operation::ListGroups,
                    move || groups.list().map_err(|e| e.to_string()),
                    Event::Groups,
                );
            }
            Command::DescribeGroup(name) => {
                let groups = ctx.groups.clone();
                ctx.blocking(
                    Operation::DescribeGroup,
                    move || groups.describe(&name).map_err(|e| e.to_string()),
                    Event::GroupDetail,
                );
            }
            Command::PlanReset {
                group,
                topic,
                target,
            } => {
                let groups = ctx.groups.clone();
                ctx.blocking(
                    Operation::PlanReset,
                    move || groups.plan_reset(&group, topic.as_deref(), target),
                    Event::ResetPlan,
                );
            }
            Command::ApplyReset { group, offsets } => {
                if ctx.refuse_if_read_only(Operation::ApplyReset) {
                    continue;
                }
                let groups = ctx.groups.clone();
                ctx.blocking(
                    Operation::ApplyReset,
                    move || {
                        let partitions = groups.apply_reset(&group, &offsets)?;
                        Ok((group, partitions))
                    },
                    |(group, partitions)| Event::ResetApplied { group, partitions },
                );
            }
            Command::Produce(request) => {
                if ctx.refuse_if_read_only(Operation::Produce) {
                    continue;
                }
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    let id = request.id;
                    let topic = request.topic.clone();
                    let event = match produce(&ctx, request).await {
                        Ok((partition, offset)) => Event::Produced {
                            id,
                            topic,
                            partition,
                            offset,
                        },
                        Err(message) => Event::Failed {
                            operation: Operation::Produce,
                            message,
                        },
                    };
                    let _ = ctx.events.send(event).await;
                });
            }
            Command::PlanReplay {
                source,
                target,
                start,
                end,
            } => {
                let metadata = ctx.metadata.clone();
                ctx.blocking(
                    Operation::PlanReplay,
                    move || replay::plan(&metadata, &source, &target, start, end),
                    Event::ReplayPlan,
                );
            }
            Command::Replay { id, plan, filter } => {
                if ctx.refuse_if_read_only(Operation::Replay) {
                    continue;
                }
                if replay.as_ref().is_some_and(|(_, task)| !task.is_finished()) {
                    let _ = ctx
                        .events
                        .send(Event::Failed {
                            operation: Operation::Replay,
                            message: "a replay is already running".to_owned(),
                        })
                        .await;
                    continue;
                }
                let producer = match ctx.producer() {
                    Ok(producer) => producer,
                    Err(message) => {
                        let _ = ctx
                            .events
                            .send(Event::Failed {
                                operation: Operation::Replay,
                                message,
                            })
                            .await;
                        continue;
                    }
                };
                let (cancel_tx, cancel_rx) = oneshot::channel();
                let job = replay::Job {
                    config: viewer_config(&ctx.base),
                    producer,
                    auth: ctx.auth.clone(),
                    decoders: ctx.decoders.clone(),
                    id,
                    plan,
                    filter,
                };
                let task = tokio::spawn(replay::run(job, cancel_rx, ctx.events.clone()));
                replay = Some((cancel_tx, task));
            }
            Command::CancelReplay => {
                if let Some((cancel, _)) = replay.take() {
                    let _ = cancel.send(());
                }
            }
            Command::CreateTopic(spec) => {
                if ctx.refuse_if_read_only(Operation::CreateTopic) {
                    continue;
                }
                ctx.with_admin(
                    Operation::CreateTopic,
                    move |ctx| async move {
                        admin::create_topic(ctx.admin()?, &spec).await?;
                        Ok(spec.name)
                    },
                    |name| Event::TopicCreated { name },
                );
            }
            Command::DeleteTopic(name) => {
                if ctx.refuse_if_read_only(Operation::DeleteTopic) {
                    continue;
                }
                ctx.with_admin(
                    Operation::DeleteTopic,
                    move |ctx| async move {
                        admin::delete_topic(ctx.admin()?, &name).await?;
                        Ok(name)
                    },
                    |name| Event::TopicDeleted { name },
                );
            }
            Command::DescribeTopicConfig(topic) => {
                ctx.with_admin(
                    Operation::TopicConfig,
                    move |ctx| async move {
                        let entries = admin::describe_config(ctx.admin()?, &topic).await?;
                        Ok((topic, entries))
                    },
                    |(topic, entries)| Event::TopicConfig { topic, entries },
                );
            }
            Command::AlterTopicConfig { topic, changes } => {
                if ctx.refuse_if_read_only(Operation::AlterTopicConfig) {
                    continue;
                }
                ctx.with_admin(
                    Operation::AlterTopicConfig,
                    move |ctx| async move {
                        let changed = admin::alter_config(ctx.admin()?, &topic, &changes).await?;
                        Ok((topic, changed))
                    },
                    |(topic, changed)| Event::TopicConfigAltered { topic, changed },
                );
            }
            Command::PlanDeleteRecords { topic, before } => {
                let metadata = ctx.metadata.clone();
                ctx.blocking(
                    Operation::PlanDeleteRecords,
                    move || admin::plan_delete_records(&metadata, &topic, before),
                    Event::DeleteRecordsPlan,
                );
            }
            Command::DeleteRecords { topic, offsets } => {
                if ctx.refuse_if_read_only(Operation::DeleteRecords) {
                    continue;
                }
                ctx.with_admin(
                    Operation::DeleteRecords,
                    move |ctx| async move {
                        let records =
                            admin::delete_records(ctx.admin()?, &ctx.metadata, &topic, &offsets)
                                .await?;
                        Ok((topic, records))
                    },
                    |(topic, records)| Event::RecordsDeleted { topic, records },
                );
            }
            Command::ListSubjects => ctx.with_admin(
                Operation::ListSubjects,
                move |ctx| async move { ctx.registry()?.latest_schemas().await },
                Event::Subjects,
            ),
            Command::DescribeSubject(subject) => ctx.with_admin(
                Operation::DescribeSubject,
                move |ctx| async move {
                    let registry = ctx.registry()?;
                    let versions = registry.subject_versions(&subject).await?;
                    let compatibility = registry.compatibility_level(&subject).await?;
                    Ok((subject, versions, compatibility))
                },
                |(subject, versions, compatibility)| Event::SubjectDetail {
                    subject,
                    versions,
                    compatibility,
                },
            ),
            Command::FetchSchema { subject, version } => ctx.with_admin(
                Operation::FetchSchema,
                move |ctx| async move { ctx.registry()?.schema_version(&subject, version).await },
                Event::SchemaVersion,
            ),
            Command::CheckSchema {
                subject,
                schema_type,
                schema,
            } => ctx.with_admin(
                Operation::CheckSchema,
                move |ctx| async move {
                    let compatibility = ctx
                        .registry()?
                        .check_compatibility(&subject, schema_type, &schema)
                        .await?;
                    Ok((subject, schema_type, schema, compatibility))
                },
                |(subject, schema_type, schema, compatibility)| Event::SchemaChecked {
                    subject,
                    schema_type,
                    schema,
                    compatibility,
                },
            ),
            Command::RegisterSchema {
                subject,
                schema_type,
                schema,
            } => {
                if ctx.refuse_if_read_only(Operation::RegisterSchema) {
                    continue;
                }
                ctx.with_admin(
                    Operation::RegisterSchema,
                    move |ctx| async move {
                        let (id, version) = ctx
                            .registry()?
                            .register(&subject, schema_type, &schema)
                            .await?;
                        Ok((subject, id, version))
                    },
                    |(subject, id, version)| Event::SchemaRegistered {
                        subject,
                        id,
                        version,
                    },
                );
            }
            Command::DescribeGovernance(topic) => {
                let governance = ctx.governance.clone();
                let events = ctx.events.clone();
                tokio::spawn(async move {
                    let answer = governance.describe(topic).await;
                    let _ = events.send(Event::Governance(Box::new(answer))).await;
                });
            }
            Command::ListConnectors => ctx.with_admin(
                Operation::ListConnectors,
                move |ctx| async move { ctx.connect()?.list().await },
                Event::Connectors,
            ),
            Command::DescribeConnector(name) => ctx.with_admin(
                Operation::DescribeConnector,
                move |ctx| async move { ctx.connect()?.describe(&name).await },
                Event::ConnectorDetail,
            ),
            Command::PlanConnectorAction { connector, action } => ctx.with_admin(
                Operation::PlanConnectorAction,
                move |ctx| async move { ctx.connect()?.plan(&connector, action).await },
                Event::ConnectorPlan,
            ),
            Command::ApplyConnectorPlan {
                connector,
                action,
                steps,
            } => {
                if ctx.refuse_if_read_only(Operation::ApplyConnectorPlan) {
                    continue;
                }
                ctx.with_admin(
                    Operation::ApplyConnectorPlan,
                    move |ctx| async move {
                        let steps = ctx.connect()?.apply(&connector, &steps).await?;
                        Ok((connector, steps))
                    },
                    move |(connector, steps)| Event::ConnectorChanged {
                        connector,
                        action,
                        steps,
                    },
                );
            }
        }
    }
}

async fn produce(ctx: &Context, request: ProduceRequest) -> Result<(i32, i64), String> {
    // Check the topic first: the broker may otherwise auto-create a mistyped one.
    let partitions = {
        let metadata = ctx.metadata.clone();
        let topic = request.topic.clone();
        tokio::task::spawn_blocking(move || topic_partition_count(&metadata, &topic))
            .await
            .map_err(|e| e.to_string())??
    };
    if let Some(p) = request.partition {
        if p < 0 || p as usize >= partitions {
            return Err(format!(
                "topic {} has partitions 0 to {}; there is no partition {p}",
                request.topic,
                partitions - 1
            ));
        }
    }
    let value = match request.value {
        None => None,
        Some(Payload::Bytes(bytes)) => Some(bytes),
        Some(Payload::Avro { schema_id, json }) => {
            let registry = ctx
                .registry
                .as_ref()
                .ok_or("this profile has no Schema Registry to encode Avro with")?;
            Some(registry.encode_avro(schema_id, &json).await?)
        }
        Some(Payload::Protobuf {
            schema_id: Some(schema_id),
            message,
            json,
        }) => {
            let registry = ctx
                .registry
                .as_ref()
                .ok_or("this profile has no Schema Registry to encode Protobuf with")?;
            Some(registry.encode_protobuf(schema_id, &message, &json).await?)
        }
        Some(Payload::Protobuf {
            schema_id: None,
            message,
            json,
        }) => Some(ctx.decoders.encode_local(&request.topic, &message, &json)?),
    };
    let mut headers = OwnedHeaders::new_with_capacity(request.headers.len());
    for h in &request.headers {
        headers = headers.insert(rdkafka::message::Header {
            key: &h.key,
            value: h.value.as_deref(),
        });
    }
    let mut record = FutureRecord::<[u8], [u8]>::to(&request.topic).headers(headers);
    if let Some(key) = request.key.as_deref() {
        record = record.key(key);
    }
    if let Some(value) = value.as_deref() {
        record = record.payload(value);
    }
    if let Some(partition) = request.partition {
        record = record.partition(partition);
    }
    let delivery = ctx
        .producer()?
        .send(record, Duration::from_secs(30))
        .await
        .map_err(|(e, _)| format!("producing to {}: {e}", request.topic))?;
    Ok((delivery.partition, delivery.offset))
}

fn topic_partition_count(admin: &BaseConsumer, topic: &str) -> Result<usize, String> {
    let metadata = admin
        .fetch_metadata(Some(topic), METADATA_TIMEOUT)
        .map_err(|e| format!("{topic}: {e}"))?;
    match metadata.topics().first() {
        Some(t) if t.error().is_none() && !t.partitions().is_empty() => Ok(t.partitions().len()),
        _ => Err(format!("topic {topic} does not exist")),
    }
}

fn fetch_topics(consumer: &BaseConsumer) -> KafkaResult<(usize, Vec<TopicInfo>)> {
    let metadata = consumer.fetch_metadata(None, METADATA_TIMEOUT)?;
    Ok((metadata.brokers().len(), topic_infos(&metadata)))
}

fn fetch_cluster(consumer: &BaseConsumer) -> KafkaResult<ClusterInfo> {
    let metadata = consumer.fetch_metadata(None, METADATA_TIMEOUT)?;
    let client = consumer.client();
    // SAFETY: the pointer is valid while `consumer` is borrowed, and
    // rd_kafka_controllerid only reads cached metadata, waiting up to the timeout.
    let controller = unsafe {
        rdkafka::bindings::rd_kafka_controllerid(
            client.native_ptr(),
            METADATA_TIMEOUT.as_millis() as i32,
        )
    };
    let mut brokers: Vec<BrokerInfo> = metadata
        .brokers()
        .iter()
        .map(|b| BrokerInfo {
            id: b.id(),
            host: b.host().to_owned(),
            port: b.port(),
        })
        .collect();
    brokers.sort_by_key(|b| b.id);
    Ok(ClusterInfo {
        cluster_id: client.fetch_cluster_id(METADATA_TIMEOUT),
        controller: (controller >= 0).then_some(controller),
        brokers,
        topics: topic_infos(&metadata),
    })
}

fn topic_infos(metadata: &Metadata) -> Vec<TopicInfo> {
    let mut topics: Vec<TopicInfo> = metadata
        .topics()
        .iter()
        .map(|topic| TopicInfo {
            name: topic.name().to_owned(),
            partitions: topic
                .partitions()
                .iter()
                .map(|p| PartitionInfo {
                    id: p.id(),
                    leader: p.leader(),
                    replicas: p.replicas().to_vec(),
                    isr: p.isr().to_vec(),
                })
                .collect(),
        })
        .collect();
    topics.sort_by(|a, b| a.name.cmp(&b.name));
    topics
}

/// Where a tail starts, and how much it reads before pausing.
struct TailStart {
    at: StartAt,
    page: Option<usize>,
}

#[allow(clippy::too_many_arguments)]
async fn run_tail(
    config: ClientConfig,
    auth: Auth,
    decoders: Decoders,
    session: u64,
    topic: String,
    start: TailStart,
    control: mpsc::UnboundedReceiver<Command>,
    events: mpsc::Sender<Event>,
) {
    if let Err(e) = tail(
        config, auth, decoders, session, &topic, start, control, &events,
    )
    .await
    {
        let _ = events
            .send(Event::Error(format!("tail {topic}: {e}")))
            .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn tail(
    config: ClientConfig,
    auth: Auth,
    decoders: Decoders,
    session: u64,
    topic: &str,
    start: TailStart,
    mut control: mpsc::UnboundedReceiver<Command>,
    events: &mpsc::Sender<Event>,
) -> KafkaResult<()> {
    let consumer: Arc<StreamConsumer> = Arc::new(config.create()?);
    auth.attach(&consumer).map_err(KafkaError::ClientCreation)?;
    let partitions = {
        let consumer = consumer.clone();
        let topic = topic.to_owned();
        tokio::task::spawn_blocking(move || assign(&consumer, &topic, start.at))
            .await
            .expect("assign task panicked")?
    };
    if events
        .send(Event::TailStarted {
            session,
            partitions,
        })
        .await
        .is_err()
    {
        return Ok(());
    }

    // A paged tail gives each partition an equal share of the page, so one
    // busy partition can't fill it, and pauses a partition once it has read
    // its share. Records already on their way still arrive, which the page's
    // headroom absorbs.
    let share = start.page.map(|page| (page / partitions.max(1)).max(1));
    let mut read: HashMap<i32, usize> = HashMap::new();
    let mut waiting: BTreeSet<i32> = BTreeSet::new();
    let mut paused = false;
    let only = |partitions: &BTreeSet<i32>| -> KafkaResult<TopicPartitionList> {
        let mut tpl = TopicPartitionList::new();
        for &p in partitions {
            tpl.add_partition(topic, p);
        }
        Ok(tpl)
    };

    let mut stream = consumer.stream();
    loop {
        tokio::select! {
            message = stream.next() => match message {
                Some(Ok(message)) => {
                    let mut record = to_record(&message);
                    drop(message);
                    let partition = record.partition;
                    if decoders.is_active() {
                        decoders.decode(&mut record).await;
                    }
                    let event = Event::Record {
                        session,
                        record: Box::new(record),
                    };
                    if events.send(event).await.is_err() {
                        return Ok(());
                    }
                    if let Some(share) = share {
                        let count = read.entry(partition).or_default();
                        *count += 1;
                        if *count >= share && waiting.insert(partition) {
                            consumer.pause(&only(&BTreeSet::from([partition]))?)?;
                            let event = Event::TailPage { session, waiting: waiting.len() };
                            if events.send(event).await.is_err() {
                                return Ok(());
                            }
                        }
                    }
                }
                Some(Err(e)) => {
                    tracing::warn!(%topic, error = %e, "consume error");
                    let _ = events.send(Event::Error(format!("consume {topic}: {e}"))).await;
                }
                None => return Ok(()),
            },
            command = control.recv() => match command {
                Some(Command::Pause) => {
                    paused = true;
                    consumer.pause(&consumer.assignment()?)?;
                }
                // Partitions waiting for the next page stay paused.
                Some(Command::Resume) => {
                    paused = false;
                    let all: BTreeSet<i32> = consumer
                        .assignment()?
                        .elements()
                        .iter()
                        .map(|e| e.partition())
                        .collect();
                    consumer.resume(&only(&all.difference(&waiting).copied().collect())?)?;
                }
                Some(Command::NextPage) => {
                    read.clear();
                    let next = std::mem::take(&mut waiting);
                    if !paused {
                        consumer.resume(&only(&next)?)?;
                    }
                }
                Some(_) => {}
                None => return Ok(()),
            },
        }
    }
}

/// Assigns every partition of `topic` at the requested start position and
/// returns the partition count. Blocking: call from `spawn_blocking`.
fn assign(consumer: &StreamConsumer, topic: &str, start: StartAt) -> KafkaResult<usize> {
    let metadata = consumer.fetch_metadata(Some(topic), METADATA_TIMEOUT)?;
    let topic_md = metadata
        .topics()
        .first()
        .ok_or(KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownTopic))?;
    if let Some(err) = topic_md.error() {
        return Err(KafkaError::MetadataFetch(err.into()));
    }

    let offset = match start {
        StartAt::Beginning => Offset::Beginning,
        StartAt::End => Offset::End,
        StartAt::LastN(n) => Offset::OffsetTail(n),
        StartAt::Offset(n) => Offset::Offset(n),
        // offsets_for_times() takes the timestamp in the offset field.
        StartAt::Timestamp(ms) => Offset::Offset(ms),
    };
    let mut tpl = TopicPartitionList::new();
    for partition in topic_md.partitions() {
        let offset = match start {
            // An out-of-range offset would trigger auto.offset.reset and replay the
            // whole partition, so clamp it to what the partition actually holds.
            StartAt::Offset(n) => {
                let (low, high) =
                    consumer.fetch_watermarks(topic, partition.id(), METADATA_TIMEOUT)?;
                Offset::Offset(n.clamp(low, high))
            }
            _ => offset,
        };
        tpl.add_partition_offset(topic, partition.id(), offset)?;
    }
    if let StartAt::Timestamp(_) = start {
        tpl = consumer.offsets_for_times(tpl, METADATA_TIMEOUT)?;
    }
    consumer.assign(&tpl)?;
    Ok(topic_md.partitions().len())
}

pub(crate) fn to_record(message: &BorrowedMessage<'_>) -> Record {
    Record {
        topic: message.topic().to_owned(),
        partition: message.partition(),
        offset: message.offset(),
        timestamp_ms: message.timestamp().to_millis(),
        key: message.key().map(<[u8]>::to_vec),
        value: message.payload().map(<[u8]>::to_vec),
        headers: message
            .headers()
            .map(|headers| {
                headers
                    .iter()
                    .map(|h| Header {
                        key: h.key.to_owned(),
                        value: h.value.map(<[u8]>::to_vec),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        key_decoded: None,
        value_decoded: None,
    }
}
