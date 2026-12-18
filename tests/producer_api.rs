//! Producer API integration tests.
//!
//! Covers:
//! - per-record delivery handles returned by send_batch (the success path resolves the correct partition/offset in input order)
//! - send_batch failures are observable (no leader / buffer enqueue failure / dropped by transaction abort)
//! - mixing send and send_batch on the same partition keeps pending/records aligned (C-11 regression)
//! - send_direct / flush / close
//! - normal produce with the idempotent producer enabled by default (ack metadata valid)
//!
//! Run standalone:
//!   KAFKA_BOOTSTRAP=127.0.0.1:9092 KAFKA_CLUSTER_SIZE=1 \
//!     cargo test --test producer_api --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{TestContext, compose, run_with_timeout};
use kafka_client::{KafkaError, ProducerConfig, ProducerRecord};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

fn values_of(records: &[kafka_client::ConsumerRecord]) -> HashSet<String> {
    records
        .iter()
        .map(|r| {
            r.value
                .as_deref()
                .map(|v| String::from_utf8_lossy(v).into_owned())
                .unwrap_or_else(|| "<tombstone>".to_string())
        })
        .collect()
}

#[tokio::test]
async fn test_send_batch_delivery_handles() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.unique_topic("pa-batch");
        common::create_topic(client, &topic, 2).await;
        common::wait_for_topic_ready(client, &topic, 2).await;

        let producer = client
            .producer(ProducerConfig::new().with_linger(1))
            .await
            .expect("Failed to create producer");
        let records: Vec<ProducerRecord> = (0..10)
            .map(|i| ProducerRecord::new(topic.clone(), format!("batch-{i}").into()))
            .collect();
        let deliveries = producer.send_batch(records).await.expect("send_batch");
        assert_eq!(
            deliveries.len(),
            10,
            "send_batch must return one delivery handle per record"
        );

        producer.flush().await.expect("flush");

        // Handles resolve in input order. The default (idempotent) producer
        // keeps per-partition offsets strictly increasing, and per-record
        // offsets are derived from the batch base offset.
        let mut last_offset: HashMap<i32, i64> = HashMap::new();
        for (i, delivery) in deliveries.into_iter().enumerate() {
            let meta = delivery
                .await
                .unwrap_or_else(|e| panic!("record {i} should be delivered: {e}"));
            assert_eq!(meta.topic, topic, "record {i}: unexpected topic");
            assert!(
                (0..2).contains(&meta.partition),
                "record {i}: partition {} out of range",
                meta.partition
            );
            assert!(meta.offset >= 0, "record {i}: offset must be assigned");
            if let Some(previous) = last_offset.insert(meta.partition, meta.offset) {
                assert!(
                    meta.offset > previous,
                    "record {i}: offsets must increase per partition \
                     (previous {previous}, got {})",
                    meta.offset
                );
            }
        }

        let consumed = common::consume_all_timeout(
            client,
            &ctx.unique_group("cg-batch"),
            &topic,
            10,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 10, "all batched messages should arrive");
        let expected: HashSet<String> = (0..10).map(|i| format!("batch-{i}")).collect();
        assert_eq!(values_of(&consumed), expected);

        producer.close().await.expect("close");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_send_batch_failures_are_observable() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        // 1) Atomic buffering failure: a topic with no metadata and no explicit
        // partition cannot be routed, so send_batch fails before buffering
        // anything and issues no handles.
        let missing = ctx.unique_topic("pa-missing-topic");
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_linger(60_000)
                    .with_batch_size(64 * 1024 * 1024),
            )
            .await
            .expect("Failed to create producer");
        let err = producer
            .send_batch(vec![ProducerRecord::new(missing.clone(), "nowhere".into())])
            .await
            .expect_err("buffering a record for a missing topic must fail");
        assert!(
            matches!(err, KafkaError::TopicNotFound(ref t) if t == &missing),
            "expected TopicNotFound, got {err:?}"
        );

        // 2) Per-record failure: an explicit partition bypasses metadata
        // lookup, so the records are buffered and handles are issued; the
        // flush then finds no leader for the missing topic and must fail every
        // handle instead of only logging a warning.
        let records: Vec<ProducerRecord> = (0..3)
            .map(|i| {
                ProducerRecord::new(missing.clone(), format!("lost-{i}").into()).with_partition(0)
            })
            .collect();
        let deliveries = producer
            .send_batch(records)
            .await
            .expect("explicitly partitioned records should buffer");
        assert_eq!(deliveries.len(), 3);

        let flush_result = producer.flush().await;
        assert!(
            flush_result.is_err(),
            "flush to a missing topic must return an error"
        );

        for (i, delivery) in deliveries.into_iter().enumerate() {
            let error = match delivery.await {
                Err(error) => error,
                Ok(meta) => panic!("record {i}: expected an error, got Ok({meta:?})"),
            };
            match error {
                KafkaError::PartitionNotFound(ref t, partition) => {
                    assert_eq!(t, &missing, "record {i}: unexpected topic");
                    assert_eq!(partition, 0, "record {i}: unexpected partition");
                }
                other => panic!("record {i}: expected PartitionNotFound, got {other:?}"),
            }
        }

        producer.close().await.expect("close");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_send_and_send_batch_share_partition_without_misalignment() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.unique_topic("pa-mixed");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        let producer = client
            .producer(ProducerConfig::new().with_linger(1))
            .await
            .expect("Failed to create producer");

        // Regression for C-11: send() and send_batch() used to keep parallel
        // records/pending vectors aligned with `None` placeholders, so mixing
        // them on one partition could attach a send() result to a batch record.
        // Both are now buffered through the same PendingRecord, so the single
        // record and the batch occupy one ProduceRequest in buffering order.
        let single = ProducerRecord::new(topic.clone(), "single".into()).with_partition(0);
        let batch: Vec<ProducerRecord> = (0..5)
            .map(|i| {
                ProducerRecord::new(topic.clone(), format!("mixed-{i}").into()).with_partition(0)
            })
            .collect();

        let (single_result, batch_results) = tokio::join!(producer.send(single), async {
            let deliveries = producer.send_batch(batch).await.expect("send_batch");
            producer.flush().await.expect("flush");
            let mut results = Vec::new();
            for delivery in deliveries {
                results.push(delivery.await);
            }
            results
        });

        let single_meta = single_result.expect("single send");
        assert_eq!(single_meta.partition, 0);
        assert!(single_meta.offset >= 0, "single send must have an offset");

        assert_eq!(batch_results.len(), 5, "one handle per batch record");
        for (i, result) in batch_results.into_iter().enumerate() {
            let meta = result.unwrap_or_else(|e| panic!("batch record {i}: {e}"));
            assert_eq!(meta.partition, 0, "batch record {i}: wrong partition");
            assert_eq!(
                meta.offset,
                single_meta.offset + 1 + i as i64,
                "batch record {i}: offsets must follow the single record in order"
            );
        }

        let consumed = common::consume_all_timeout(
            client,
            &ctx.unique_group("cg-mixed"),
            &topic,
            6,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 6);
        let consumed_values = values_of(&consumed);
        assert!(consumed_values.contains("single"));
        for i in 0..5 {
            assert!(
                consumed_values.contains(&format!("mixed-{i}")),
                "mixed-{i} should be consumed"
            );
        }

        producer.close().await.expect("close");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_abort_transaction_fails_batch_deliveries() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.unique_topic("pa-txn-abort");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        // A large linger guarantees the records are still buffered when the
        // transaction is aborted, so the discard path is deterministic.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_transactional_id(common::unique("pa-txn"))
                    .with_linger(60_000),
            )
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

        let deliveries = producer
            .send_batch(vec![
                ProducerRecord::new(topic.clone(), "aborted".into()),
                ProducerRecord::new(topic.clone(), "aborted-too".into()),
            ])
            .await
            .expect("send_batch inside transaction");
        assert_eq!(deliveries.len(), 2);

        producer
            .abort_transaction()
            .await
            .expect("abort_transaction");

        // Buffered records are discarded, never sent; their handles must say so.
        for (i, delivery) in deliveries.into_iter().enumerate() {
            let error = match delivery.await {
                Err(error) => error,
                Ok(meta) => panic!("record {i}: expected an error, got Ok({meta:?})"),
            };
            assert!(
                matches!(error, KafkaError::InvalidTransactionState(_)),
                "record {i}: expected InvalidTransactionState, got {error:?}"
            );
        }

        // The state machine recovers and only the post-abort record is stored.
        producer
            .begin_transaction()
            .await
            .expect("re-begin after abort");
        let after_abort = producer
            .send_batch(vec![ProducerRecord::new(
                topic.clone(),
                "after-abort".into(),
            )])
            .await
            .expect("send_batch after abort");
        producer.flush().await.expect("flush after abort");
        for delivery in after_abort {
            delivery
                .await
                .expect("post-abort record should be delivered");
        }
        producer
            .commit_transaction()
            .await
            .expect("commit after abort");

        let records = common::consume_all_timeout(
            client,
            &ctx.unique_group("cg-txn-abort"),
            &topic,
            1,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            records.len(),
            1,
            "aborted records must never reach the broker"
        );
        assert_eq!(
            records[0].value.as_deref(),
            Some(&b"after-abort"[..]),
            "only the committed record may be consumed"
        );

        producer.close().await.expect("close");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_send_direct() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.unique_topic("pa-direct");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        // Idempotent producer falls back to the buffered path; use a
        // non-idempotent config so send_direct exercises the direct path.
        let producer = client
            .producer(ProducerConfig::new().with_idempotence(false))
            .await
            .expect("Failed to create producer");
        for i in 0..5 {
            let meta = producer
                .send_direct(ProducerRecord::new(
                    topic.clone(),
                    format!("direct-{i}").into(),
                ))
                .await
                .expect("send_direct");
            assert!(meta.offset >= 0, "direct send should return a valid offset");
        }

        let consumed = common::consume_all_timeout(
            client,
            &ctx.unique_group("cg-direct"),
            &topic,
            5,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 5, "all direct messages should arrive");

        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_flush_and_close() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.unique_topic("pa-flush");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_linger(100)
                    .with_batch_size(10 * 1024 * 1024), // don't auto-flush
            )
            .await
            .expect("Failed to create producer");
        for i in 0..3 {
            producer
                .send(ProducerRecord::new(
                    topic.clone(),
                    format!("flush-{i}").into(),
                ))
                .await
                .expect("send");
        }
        // Without flush the linger may not have fired yet; explicit flush must
        // deliver everything.
        producer.flush().await.expect("flush");
        producer.close().await.expect("close");

        let consumed = common::consume_all_timeout(
            client,
            &ctx.unique_group("cg-flush"),
            &topic,
            3,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 3, "flush/close should deliver all messages");

        ctx.close().await.unwrap();
    })
    .await;
}
