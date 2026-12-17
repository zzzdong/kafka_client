//! Transaction (Kafka EOS) integration tests.
//!
//! Covers:
//! - idempotent producer enabled by default (lazy InitProducerId initialization)
//! - transaction commit (begin -> send -> commit -> consumable)
//! - the state machine recovers after a transaction abort (begin -> send -> abort -> begin/commit again)
//! - committing consumer offsets inside a transaction (TxnOffsetCommit using the real consumer's generation)
//!
//! Run standalone:
//!   cargo test --test transactions --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{build_test_client, compose, run_with_timeout};
use kafka_client::{ConsumerConfig, ProducerConfig, ProducerRecord};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

fn unique(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{name}-{nanos}")
}

#[tokio::test]
async fn test_transactional_produce_commit() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("txn-commit");
        common::create_topic(&client, &topic, 3).await;
        common::wait_for_topic_ready(&client, &topic, 3).await;

        let producer = client
            .producer(ProducerConfig::new().with_transactional_id(unique("txn-producer")))
            .await
            .expect("Failed to create producer");
        producer
            .init_transactions()
            .await
            .expect("init_transactions");

        producer
            .begin_transaction()
            .await
            .expect("begin_transaction");
        for i in 0..10 {
            producer
                .send(ProducerRecord::new(
                    topic.clone(),
                    format!("txn-msg-{i}").into(),
                ))
                .await
                .expect("send inside transaction");
        }
        producer
            .commit_transaction()
            .await
            .expect("commit_transaction");

        let records = common::consume_all_timeout(
            &client,
            &unique("cg-commit"),
            &topic,
            10,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            records.len(),
            10,
            "committed transactional messages should be consumable"
        );
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_transactional_abort_recovers() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("txn-abort");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;

        let producer = client
            .producer(ProducerConfig::new().with_transactional_id(unique("txn-abort-producer")))
            .await
            .expect("Failed to create producer");
        producer.init_transactions().await.unwrap();

        // First transaction is aborted.
        producer.begin_transaction().await.unwrap();
        producer
            .send(ProducerRecord::new(topic.clone(), "aborted-msg".into()))
            .await
            .unwrap();
        producer
            .abort_transaction()
            .await
            .expect("abort_transaction");

        // The state machine must recover: begin + commit a new transaction.
        producer
            .begin_transaction()
            .await
            .expect("re-begin after abort");
        producer
            .send(ProducerRecord::new(
                topic.clone(),
                "committed-after-abort".into(),
            ))
            .await
            .unwrap();
        producer
            .commit_transaction()
            .await
            .expect("commit after abort");

        // NOTE: this client consumes with read_uncommitted, so the aborted
        // message (offset 0) is visible as well and arrives first. Consume
        // both records and assert the committed one is delivered; the real
        // assertions are that the state machine recovered and the committed
        // message is present.
        let records = common::consume_all_timeout(
            &client,
            &unique("cg-abort"),
            &topic,
            2,
            Duration::from_secs(20),
        )
        .await;
        assert!(
            records
                .iter()
                .any(|r| r.value.as_deref() == Some(&b"committed-after-abort"[..])),
            "committed message must be delivered after abort + new transaction: {}",
            records
                .iter()
                .map(|r| r
                    .value
                    .as_deref()
                    .map(|v| String::from_utf8_lossy(v).into_owned())
                    .unwrap_or_else(|| "<tombstone>".to_string()))
                .collect::<Vec<_>>()
                .join(", ")
        );
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_transactional_offset_commit() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("txn-offset");
        let group = unique("txn-offset-group");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;
        common::produce_messages(&client, &topic, 3).await;

        let producer = client
            .producer(ProducerConfig::new().with_transactional_id(unique("txn-offset-producer")))
            .await
            .expect("Failed to create producer");
        producer.init_transactions().await.unwrap();

        // Join the group with a real consumer to obtain a valid generation
        // and member id (the consume-process-produce EOS pattern).
        let mut consumer = client
            .consumer(
                ConsumerConfig::new()
                    .with_group_id(group.clone())
                    .with_earliest(),
            )
            .expect("Failed to create consumer");
        consumer
            .subscribe(vec![topic.clone()])
            .await
            .expect("subscribe");
        consumer
            .poll_timeout(Duration::from_secs(10))
            .await
            .expect("poll");
        let generation = consumer
            .group()
            .generation()
            .await
            .expect("group generation");
        let member_id = consumer.group().member_id().await.expect("group member id");
        assert!(generation >= 0, "consumer should have a valid generation");
        assert!(!member_id.is_empty(), "consumer should have a member id");

        // Commit offset 3 for partition 0 inside a transaction.
        producer.begin_transaction().await.unwrap();
        let offsets = HashMap::from([(topic.clone(), HashMap::from([(0, 3i64)]))]);
        producer
            .send_offsets_to_transaction(&group, generation, &member_id, offsets)
            .await
            .expect("send_offsets_to_transaction");
        producer
            .commit_transaction()
            .await
            .expect("commit_transaction");

        // The group coordinator applies transactional offsets when it sees
        // the commit marker from the transaction coordinator; allow a short
        // window for that propagation.
        let mut fetched = Vec::new();
        for _ in 0..10 {
            let offsets = client
                .admin()
                .fetch_group_offsets(&group)
                .await
                .expect("fetch_group_offsets");
            assert!(
                offsets.errors.is_empty(),
                "fetch_group_offsets reported errors: {:?}",
                offsets.errors
            );
            fetched = offsets.to_vec();
            if fetched
                .iter()
                .any(|o| o.topic == topic && o.partition == 0 && o.committed_offset == 3)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(
            fetched
                .iter()
                .any(|o| { o.topic == topic && o.partition == 0 && o.committed_offset == 3 }),
            "transactionally committed offsets should be visible: {fetched:?}"
        );

        consumer.unsubscribe().await.ok();
        client.close().await.unwrap();
    })
    .await;
}
