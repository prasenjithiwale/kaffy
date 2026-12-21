//! The demo cluster's pretend Ranger, Atlas and access audit.

use crate::{
    AccessRule, AtlasTopic, AuditEntry, AuditLog, Classification, Governance, LineageNode,
    RuleEffect,
};

pub(super) fn describe(topic: &str, now_ms: i64) -> Governance {
    Governance {
        topic: topic.to_owned(),
        access: Some(Ok(access(topic))),
        atlas: Some(Ok(atlas(topic))),
        audit: Some(Ok(audit(topic, now_ms))),
    }
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(ToString::to_string).collect()
}

fn access(topic: &str) -> Vec<AccessRule> {
    let rule =
        |effect, users: &[&str], groups: &[&str], accesses: &[&str], id, policy: &str| AccessRule {
            effect,
            users: strings(users),
            groups: strings(groups),
            roles: vec![],
            accesses: strings(accesses),
            policy_id: id,
            policy: policy.to_owned(),
            topics: topic.to_owned(),
            enabled: true,
            conditional: false,
            overrides: false,
        };
    let service = format!("{topic}-service");
    let policy = format!("{topic} owners");
    vec![
        rule(
            RuleEffect::Deny,
            &[],
            &["contractors"],
            &["publish", "consume"],
            12,
            &policy,
        ),
        rule(
            RuleEffect::Allow,
            &[&service],
            &[],
            &["publish", "consume", "describe"],
            12,
            &policy,
        ),
        AccessRule {
            conditional: true,
            ..rule(
                RuleEffect::Allow,
                &["connect"],
                &["analytics"],
                &["consume", "describe"],
                12,
                &policy,
            )
        },
        AccessRule {
            topics: "*".to_owned(),
            ..rule(
                RuleEffect::Allow,
                &["kafka"],
                &["platform"],
                &["publish", "consume", "configure", "delete"],
                1,
                "all - topic",
            )
        },
    ]
}

fn atlas(topic: &str) -> Option<AtlasTopic> {
    let node = |name: &str, kind: &str, distance| LineageNode {
        name: name.to_owned(),
        kind: kind.to_owned(),
        distance,
    };
    let tag = |name: &str, propagated| Classification {
        name: name.to_owned(),
        propagated,
    };
    let (owner, description, classifications, upstream, downstream) = match topic {
        "orders" => (
            "sales-platform",
            "Every order placed in the shop, keyed by order id",
            vec![tag("PII", false), tag("FINANCE", true)],
            vec![
                node("checkout-service", "spark_process", 1),
                node("shop.checkout", "rdbms_table", 2),
            ],
            vec![
                node("orders-to-postgres", "kafka_connect_process", 1),
                node("dw.orders", "hive_table", 2),
            ],
        ),
        "user-events" => (
            "web-team",
            "Clicks and page views",
            vec![tag("PII", false)],
            vec![],
            vec![
                node("user-events-to-s3", "kafka_connect_process", 1),
                node("s3://demo-events/topics", "aws_s3_object", 2),
            ],
        ),
        // Most catalogs have gaps: Atlas doesn't know the other topics.
        _ => return None,
    };
    Some(AtlasTopic {
        qualified_name: format!("{topic}@demo"),
        owner: Some(owner.to_owned()),
        description: Some(description.to_owned()),
        classifications,
        terms: vec![],
        upstream,
        downstream,
        lineage_error: None,
    })
}

fn audit(topic: &str, now_ms: i64) -> AuditLog {
    let service = format!("{topic}-service");
    let entries: Vec<AuditEntry> = (0..40)
        .map(|i| {
            let (user, access, allowed, policy_id) = match i % 8 {
                2 => ("temp-lee", "consume", false, Some(12)),
                5 => ("connect", "consume", true, Some(12)),
                7 => ("kafka", "configure", true, Some(1)),
                i if i % 2 == 0 => (service.as_str(), "publish", true, Some(12)),
                _ => (service.as_str(), "consume", true, Some(12)),
            };
            AuditEntry {
                time_ms: now_ms - i * 47_000,
                user: user.to_owned(),
                access: access.to_owned(),
                allowed,
                client_ip: format!("10.0.3.{}", 10 + i % 8),
                policy_id,
            }
        })
        .collect();
    let denied = entries.iter().filter(|e| !e.allowed).count() as u64;
    AuditLog {
        total: entries.len() as u64,
        denied,
        entries,
    }
}
