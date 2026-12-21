//! End-to-end Kerberos (SASL/GSSAPI) tests against the KDC and broker in
//! `dev/docker-compose.kerberos.yml`. They are ignored by default and need a build
//! with the `gssapi` feature:
//!
//! ```sh
//! docker compose -f dev/docker-compose.kerberos.yml up -d --build --wait
//! cargo test -p kaffy-kafka --features gssapi --test kerberos -- --ignored --test-threads=1
//! ```
//!
//! `KRB5_CONFIG` defaults to `dev/kerberos/krb5.conf`; /etc/krb5.conf is never read or
//! changed. Every test uses its own ticket cache, a file in the temp directory, so
//! your own tickets are left alone. Overrides: `KAFFY_TEST_KRB_PLAINTEXT` and
//! `KAFFY_TEST_KRB_SSL` (broker addresses, default `localhost:39192` / `localhost:39193`).
#![cfg(feature = "gssapi")]

use std::path::PathBuf;
use std::process::Command as Process;
use std::time::Duration;

use kaffy_config::{Config, Profile};
use kaffy_kafka::{Command, Event, NewTopic, Payload, ProduceRequest, StartAt, Worker};

const TIMEOUT: Duration = Duration::from_secs(30);

/// The tests share process-wide environment variables (the ticket cache), so run one at a time.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn dev_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../dev/kerberos")
}

fn broker(protocol: &str) -> String {
    let (var, default) = match protocol {
        "sasl_ssl" => ("KAFFY_TEST_KRB_SSL", "localhost:39193"),
        _ => ("KAFFY_TEST_KRB_PLAINTEXT", "localhost:39192"),
    };
    std::env::var(var).unwrap_or_else(|_| default.to_owned())
}

/// Points Kerberos at the dev KDC and at a fresh, empty ticket cache for this test.
/// Returns the cache file; keep `_guard` alive for the whole test.
fn setup(test: &str) -> (tokio::sync::MutexGuard<'static, ()>, PathBuf) {
    let guard = ONE_AT_A_TIME.blocking_lock();
    let cache = std::env::temp_dir().join(format!("kaffy-krb5cc-{test}-{}", std::process::id()));
    let _ = std::fs::remove_file(&cache);
    // SAFETY: the mutex above means no other test runs now; the Kerberos libraries read these
    // when they log in or connect, which happens inside the test.
    unsafe {
        if std::env::var_os("KRB5_CONFIG").is_none() {
            std::env::set_var("KRB5_CONFIG", dev_dir().join("krb5.conf"));
        }
        std::env::set_var("KRB5CCNAME", format!("FILE:{}", cache.display()));
    }
    (guard, cache)
}

fn profile(protocol: &str, sasl: &str) -> Profile {
    let tls = if protocol == "sasl_ssl" {
        format!(
            "tls = {{ ca_location = \"{}\" }}\n",
            dev_dir().join("state/broker.pem").display()
        )
    } else {
        String::new()
    };
    // The broker's Kerberos principal is kafka/localhost; Docker publishes IPv4 only.
    let toml = format!(
        "[profiles.k]\nbootstrap_servers = \"{}\"\nsecurity_protocol = \"{protocol}\"\n\
         read_only = false\nsasl = {sasl}\n{tls}\
         librdkafka = {{ \"broker.address.family\" = \"v4\" }}\n",
        broker(protocol)
    );
    let config = Config::from_toml_str(&toml).unwrap();
    let profile = config.profiles["k"].clone();
    profile.validate().unwrap();
    profile
}

fn keytab_profile(protocol: &str) -> Profile {
    let keytab = dev_dir().join("state/kaffy.keytab");
    profile(
        protocol,
        &format!(
            "{{ mechanism = \"GSSAPI\", principal = \"kaffy@KAFFY.TEST\", keytab = \"{}\" }}",
            keytab.display()
        ),
    )
}

/// What a user does before starting kaffy: `kinit` into the current cache.
fn kinit_with_keytab() {
    let status = Process::new("kinit")
        .arg("-k")
        .arg("-t")
        .arg(dev_dir().join("state/kaffy.keytab"))
        .arg("kaffy@KAFFY.TEST")
        .status()
        .expect("kinit is installed");
    assert!(status.success(), "kinit failed");
}

async fn next(worker: &mut Worker) -> Event {
    tokio::time::timeout(TIMEOUT, worker.events.recv())
        .await
        .expect("timed out waiting for the worker")
        .expect("worker stopped")
}

async fn expect<T>(worker: &mut Worker, mut pick: impl FnMut(Event) -> Option<T>) -> T {
    loop {
        let event = next(worker).await;
        if let Event::Failed { operation, message } = &event {
            panic!("{operation:?} failed: {message}");
        }
        if let Event::Error(message) = &event {
            panic!("worker error: {message}");
        }
        if let Some(value) = pick(event) {
            return value;
        }
    }
}

/// Lists topics, creates one, produces a message, reads it back and deletes the topic.
async fn round_trip(profile: &Profile) {
    let mut worker = kaffy_kafka::spawn(profile).expect("spawn with Kerberos");
    let name = format!(
        "kaffy-test-krb-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );

    worker.commands.send(Command::ListTopics).unwrap();
    expect(&mut worker, |e| {
        matches!(e, Event::Metadata { .. }).then_some(())
    })
    .await;

    worker
        .commands
        .send(Command::CreateTopic(NewTopic {
            name: name.clone(),
            partitions: 1,
            replication: 1,
            configs: vec![],
        }))
        .unwrap();
    expect(&mut worker, |e| {
        matches!(e, Event::TopicCreated { .. }).then_some(())
    })
    .await;

    // The topic can take a moment to reach the metadata the producer uses.
    let mut produced = false;
    for attempt in 0..20 {
        worker
            .commands
            .send(Command::Produce(ProduceRequest {
                id: attempt,
                topic: name.clone(),
                partition: Some(0),
                key: Some(b"key".to_vec()),
                value: Some(Payload::Bytes(b"over kerberos".to_vec())),
                headers: vec![],
            }))
            .unwrap();
        match next(&mut worker).await {
            Event::Produced { .. } => {
                produced = true;
                break;
            }
            Event::Failed { .. } => tokio::time::sleep(Duration::from_millis(500)).await,
            _ => {}
        }
    }
    assert!(produced, "the message was never produced");

    worker
        .commands
        .send(Command::Tail {
            session: 1,
            topic: name.clone(),
            start: StartAt::Beginning,
            page: None,
        })
        .unwrap();
    let record = expect(&mut worker, |e| match e {
        Event::Record { record, .. } => Some(record),
        _ => None,
    })
    .await;
    assert_eq!(record.value.as_deref(), Some(&b"over kerberos"[..]));
    worker.commands.send(Command::StopTail).unwrap();

    worker.commands.send(Command::DeleteTopic(name)).unwrap();
    expect(&mut worker, |e| {
        matches!(e, Event::TopicDeleted { .. }).then_some(())
    })
    .await;
}

#[test]
#[ignore = "needs the Kerberos dev stack"]
fn keytab_login_over_sasl_plaintext() {
    let (_guard, cache) = setup("keytab-plain");
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(round_trip(&keytab_profile("sasl_plaintext")));
    assert!(cache.exists(), "kaffy's kinit wrote the ticket cache");
}

#[test]
#[ignore = "needs the Kerberos dev stack"]
fn keytab_login_over_sasl_ssl() {
    let (_guard, _cache) = setup("keytab-ssl");
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(round_trip(&keytab_profile("sasl_ssl")));
}

#[test]
#[ignore = "needs the Kerberos dev stack"]
fn ticket_cache_over_sasl_plaintext_and_ssl() {
    for protocol in ["sasl_plaintext", "sasl_ssl"] {
        let (_guard, _cache) = setup("ticket");
        kinit_with_keytab();
        // No principal or keytab: kaffy must not run kinit, just use the ticket.
        let profile = profile(protocol, "{ mechanism = \"GSSAPI\" }");
        assert_eq!(profile.kerberos_login(), None);
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(round_trip(&profile));
    }
}

#[test]
#[ignore = "needs the Kerberos dev stack"]
fn a_wrong_principal_fails_with_kinits_message() {
    let (_guard, _cache) = setup("bad-principal");
    let keytab = dev_dir().join("state/kaffy.keytab");
    let profile = profile(
        "sasl_plaintext",
        &format!(
            "{{ mechanism = \"GSSAPI\", principal = \"nobody@KAFFY.TEST\", keytab = \"{}\" }}",
            keytab.display()
        ),
    );
    let started = std::time::Instant::now();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let Err(error) = kaffy_kafka::spawn(&profile) else {
        panic!("spawn should fail: nobody@KAFFY.TEST is not in the keytab");
    };
    let message = error.to_string();
    assert!(message.contains("nobody@KAFFY.TEST"), "{message}");
    assert!(message.contains("kinit"), "{message}");
    assert!(started.elapsed() < Duration::from_secs(20), "failed slowly");
    println!("error shown to the user: {message}");
}

#[test]
#[ignore = "needs the Kerberos dev stack"]
fn no_ticket_is_refused_up_front_in_plain_words() {
    let (_guard, _cache) = setup("no-ticket");
    let profile = profile("sasl_plaintext", "{ mechanism = \"GSSAPI\" }");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let started = std::time::Instant::now();
    let Err(error) = kaffy_kafka::spawn(&profile) else {
        panic!("spawn should refuse: the ticket cache is empty");
    };
    let message = error.to_string();
    assert!(message.contains("no valid Kerberos ticket"), "{message}");
    assert!(message.contains("kinit"), "{message}");
    assert!(started.elapsed() < Duration::from_secs(5));
    println!("error shown to the user: {message}");
}

/// A ticket the broker can't use must end in an error event, not a hang. The brokers'
/// principal is kafka/localhost, so asking for another service name finds no such
/// principal at the KDC. Named to run last with `--test-threads=1`, which runs tests in name
/// order: on macOS, a ticket test that ran after a failed exchange in the same process also
/// failed (seen once, when the no-ticket test still connected), so keep failures at the end.
#[test]
#[ignore = "needs the Kerberos dev stack"]
fn zz_a_ticket_the_broker_cannot_use_gives_an_error_not_a_hang() {
    for protocol in ["sasl_plaintext", "sasl_ssl"] {
        let (_guard, _cache) = setup("wrong-service");
        kinit_with_keytab();
        let profile = profile(
            protocol,
            "{ mechanism = \"GSSAPI\", service_name = \"nokafka\" }",
        );
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let mut worker = kaffy_kafka::spawn(&profile).expect("spawn succeeds");
            worker.commands.send(Command::ListTopics).unwrap();
            let message = loop {
                match tokio::time::timeout(Duration::from_secs(40), worker.events.recv())
                    .await
                    .expect("no answer within 40s: kaffy hangs")
                    .expect("worker stopped")
                {
                    Event::Error(message) | Event::Failed { message, .. } => break message,
                    Event::Metadata { .. } => panic!("listed topics with the wrong service name"),
                    _ => {}
                }
            };
            println!("[{protocol}] error shown to the user: {message}");
            assert!(!message.is_empty());
        });
    }
}
