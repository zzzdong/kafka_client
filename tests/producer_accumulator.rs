//! Producer accumulator / dispatcher integration tests (D-01).
//!
//! Covers:
//! - Multi-topic, multi-partition batching: one flush aggregates requests for multiple topic-partitions per broker
//! - Compressed produce/consume roundtrip (depends on the protocol-core P-05 encoding fix)
//! - `acks=0` does not wait for a broker response
//! - Bounded buffering: oversized `send_batch` fails fast; concurrent sends trigger backpressure but all complete
//! - `send_batch` auto-flushes when it reaches `batch_size` (no longer only on linger/flush)
//! - Multi-partition delivery and ordering under `max_in_flight_requests`
//! - `send_direct`: single direct send, no retries, preserves commit order with buffered sends
//! - `delivery_timeout_ms` is measured from enqueue time
//!
//! Run standalone:
//!   KAFKA_BOOTSTRAP=127.0.0.1:9092 KAFKA_CLUSTER_SIZE=1 RUST_TEST_THREADS=1 \
//!     cargo test --test producer_accumulator --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{build_test_client, compose, run_with_timeout};
use kafka_client::protocol_core::CompressionType;
use kafka_client::{
    AutoOffsetReset, Client, ConsumerConfig, IsolationLevel, KafkaError, ProducerConfig,
    ProducerRecord,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

/// Best-effort cleanup so repeated runs do not accumulate topics.
async fn delete_topics(client: &Client, topics: &[&str]) {
    for topic in topics {
        let result = client.admin().delete_topic(topic).await;
        if let Ok(result) = result
            && !result.is_success()
        {
            println!(
                "  cleanup: delete_topic({topic}) -> error {}",
                result.error_code
            );
        }
    }
}

fn values_of(records: &[kafka_client::ConsumerRecord]) -> Vec<String> {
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

fn value_set(records: &[kafka_client::ConsumerRecord]) -> HashSet<String> {
    values_of(records).into_iter().collect()
}

#[tokio::test]
async fn test_per_broker_aggregates_multiple_topics_and_partitions() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic_a = unique("acc-multi-a");
        let topic_b = unique("acc-multi-b");
        common::create_topic(&client, &topic_a, 3).await;
        common::create_topic(&client, &topic_b, 2).await;

        // Large batch_size + long linger: all records accumulate and are sent
        // by the single explicit flush below. On a single-broker cluster the
        // dispatcher aggregates the 5 topic-partitions into one ProduceRequest
        // per broker (three partitions of A + two of B).
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_linger(60_000)
                    .with_batch_size(64 * 1024 * 1024)
                    .with_max_in_flight(2),
            )
            .await
            .expect("Failed to create producer");

        let mut records = Vec::new();
        let mut expected_a = HashSet::new();
        let mut expected_b = HashSet::new();
        for partition in 0..3 {
            for i in 0..3 {
                let value = format!("a-p{partition}-{i}");
                expected_a.insert(value.clone());
                records.push(
                    ProducerRecord::new(topic_a.clone(), value.into()).with_partition(partition),
                );
            }
        }
        for partition in 0..2 {
            for i in 0..2 {
                let value = format!("b-p{partition}-{i}");
                expected_b.insert(value.clone());
                records.push(
                    ProducerRecord::new(topic_b.clone(), value.into()).with_partition(partition),
                );
            }
        }

        let deliveries = producer.send_batch(records).await.expect("send_batch");
        assert_eq!(deliveries.len(), 9 + 4);
        producer.flush().await.expect("flush");

        // Per-partition offsets must be contiguous and increasing.
        let mut next_offset: HashMap<(String, i32), i64> = HashMap::new();
        for (i, delivery) in deliveries.into_iter().enumerate() {
            let meta = delivery
                .await
                .unwrap_or_else(|e| panic!("record {i} failed: {e}"));
            assert!(meta.offset >= 0, "record {i}: broker offset expected");
            let key = (meta.topic.clone(), meta.partition);
            match next_offset.get(&key) {
                Some(&previous) => assert_eq!(
                    meta.offset, previous,
                    "record {i}: offsets must be contiguous on {key:?}"
                ),
                None => {
                    assert_eq!(meta.offset, 0, "record {i}: first offset on {key:?}");
                }
            }
            next_offset.insert(key, meta.offset + 1);
        }

        let consumed_a = common::consume_all_timeout(
            &client,
            &unique("cg-acc-multi-a"),
            &topic_a,
            9,
            Duration::from_secs(20),
        )
        .await;
        let consumed_b = common::consume_all_timeout(
            &client,
            &unique("cg-acc-multi-b"),
            &topic_b,
            4,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(value_set(&consumed_a), expected_a);
        assert_eq!(value_set(&consumed_b), expected_b);

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic_a, &topic_b]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_compression_roundtrip() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-gzip");
        common::create_topic(&client, &topic, 1).await;

        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_compression(CompressionType::Gzip)
                    .with_linger(10),
            )
            .await
            .expect("Failed to create producer");

        let mut expected = HashSet::new();
        let mut deliveries = Vec::new();
        for i in 0..20 {
            let value = format!("gzip-payload-{i}-{}", "x".repeat(100));
            expected.insert(value.clone());
            deliveries.push(ProducerRecord::new(topic.clone(), value.into()).with_partition(0));
        }
        let handles = producer.send_batch(deliveries).await.expect("send_batch");
        producer.flush().await.expect("flush");
        for (i, handle) in handles.into_iter().enumerate() {
            let meta = handle.await.unwrap_or_else(|e| panic!("record {i}: {e}"));
            assert!(meta.offset >= 0);
        }

        let consumed = common::consume_all_timeout(
            &client,
            &unique("cg-acc-gzip"),
            &topic,
            20,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            value_set(&consumed),
            expected,
            "compressed produce/consume roundtrip must preserve every value"
        );

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_acks_zero_does_not_wait_for_response() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-acks0");
        common::create_topic(&client, &topic, 1).await;

        // acks=0 is only valid without idempotence.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_idempotence(false)
                    .with_acks(0)
                    .with_retries(5)
                    .with_linger(1),
            )
            .await
            .expect("Failed to create producer");

        let send = async {
            for i in 0..5 {
                let meta = producer
                    .send(ProducerRecord::new(
                        topic.clone(),
                        format!("acks0-{i}").into(),
                    ))
                    .await?;
                assert_eq!(meta.offset, -1, "acks=0 has no broker offset");
            }
            producer.flush().await
        };
        // No response is awaited from the broker; the whole sequence must
        // return well before any broker-response timeout.
        tokio::time::timeout(Duration::from_secs(10), send)
            .await
            .expect("acks=0 must not wait for a broker response")
            .expect("acks=0 produce failed");

        let consumed = common::consume_all_timeout(
            &client,
            &unique("cg-acc-acks0"),
            &topic,
            5,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 5);

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_send_batch_auto_flushes_at_batch_size() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-autoflush");
        common::create_topic(&client, &topic, 1).await;

        // Long linger and a small batch_size trigger: send_batch itself must
        // dispatch once the accumulated bytes reach batch_size, without an
        // explicit flush and long before the linger tick.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_linger(60_000)
                    .with_batch_size(1024),
            )
            .await
            .expect("Failed to create producer");

        let records: Vec<ProducerRecord> = (0..20)
            .map(|i| {
                ProducerRecord::new(
                    topic.clone(),
                    format!("auto-{i}-{}", "y".repeat(100)).into(),
                )
                .with_partition(0)
            })
            .collect();
        let handles = producer.send_batch(records).await.expect("send_batch");
        assert_eq!(handles.len(), 20);

        // No flush() call: the handles must resolve because send_batch
        // triggered dispatch at the batch_size threshold.
        let resolve = async {
            for (i, handle) in handles.into_iter().enumerate() {
                let meta = handle.await.unwrap_or_else(|e| panic!("record {i}: {e}"));
                assert!(meta.offset >= 0);
            }
        };
        tokio::time::timeout(Duration::from_secs(15), resolve)
            .await
            .expect("send_batch must auto-flush when buffer reaches batch_size");

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_buffer_limit_rejects_oversized_batch_and_backpressures() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-bounded");
        common::create_topic(&client, &topic, 2).await;

        // 1) A single send_batch that can never fit in the buffer fails fast
        //    with BufferLimitExceeded and buffers nothing.
        let bounded = client
            .producer(
                ProducerConfig::new()
                    .with_buffer_memory(4096)
                    .with_buffer_records(8)
                    .with_linger(60_000)
                    .with_batch_size(64 * 1024 * 1024),
            )
            .await
            .expect("Failed to create producer");
        let oversized: Vec<ProducerRecord> = (0..5)
            .map(|i| {
                ProducerRecord::new(
                    topic.clone(),
                    format!("big-{i}-{}", "z".repeat(1024)).into(),
                )
                .with_partition(0)
            })
            .collect();
        let error = bounded
            .send_batch(oversized)
            .await
            .expect_err("batch larger than buffer_memory must be rejected");
        assert!(
            matches!(error, KafkaError::BufferLimitExceeded { limit: 4096, .. }),
            "expected BufferLimitExceeded, got {error:?}"
        );

        // Record-count limit is enforced independently of bytes.
        let many: Vec<ProducerRecord> = (0..9)
            .map(|i| ProducerRecord::new(topic.clone(), format!("small-{i}").into()))
            .collect();
        let error = bounded
            .send_batch(many)
            .await
            .expect_err("batch larger than buffer_records must be rejected");
        assert!(
            matches!(error, KafkaError::BufferLimitExceeded { limit: 8, .. }),
            "expected BufferLimitExceeded, got {error:?}"
        );
        bounded.close().await.expect("close bounded producer");

        // 2) Real backpressure: records for a topic without a leader fill the
        //    4 KiB buffer and stay outstanding (metadata refresh keeps
        //    retrying), so the next send_batch must block as a pending
        //    admission. Handles are never awaited while filling the buffer;
        //    a third send_batch waits in the bounded command channel. When the
        //    first batch finally fails (delivery timeout), the budget is
        //    released, the pending batches are admitted/delivered and a flush
        //    drains the rest.
        let missing = unique("acc-bounded-missing");
        let producer = Arc::new(
            client
                .producer(
                    ProducerConfig::new()
                        .with_buffer_memory(4096)
                        .with_buffer_records(8)
                        .with_linger(60_000)
                        .with_batch_size(64 * 1024 * 1024)
                        .with_delivery_timeout(1500)
                        .with_retries(3),
                )
                .await
                .expect("Failed to create producer"),
        );
        let make_batch = |topic: &str, prefix: &str| -> Vec<ProducerRecord> {
            (0..2)
                .map(|i| {
                    ProducerRecord::new(
                        topic.to_string(),
                        format!("{prefix}-{i}-{}", "b".repeat(1000)).into(),
                    )
                    .with_partition(0)
                })
                .collect()
        };

        // Batch A (~2.1 KiB) fits the 4 KiB buffer and is admitted; its
        // handles are deliberately not awaited. It cannot be delivered
        // because its topic has no leader, so it keeps holding the budget.
        let handles_a = producer
            .send_batch(make_batch(&missing, "bp-a"))
            .await
            .expect("first batch fits in the buffer");
        // Give A a slightly earlier deadline than B/C so that when A expires
        // the pending batches still have time to be admitted and delivered.
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Batch B (~2.1 KiB) cannot fit while A holds the budget: send_batch
        // must wait (pending admission), it must not return early.
        let producer_b = Arc::clone(&producer);
        let batch_b = make_batch(&topic, "bp-b");
        let task_b = tokio::spawn(async move { producer_b.send_batch(batch_b).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !task_b.is_finished(),
            "send_batch must block while the buffer budget is exhausted (real backpressure)"
        );

        // Batch C waits in the bounded command channel behind the pending
        // admission.
        let producer_c = Arc::clone(&producer);
        let batch_c = make_batch(&topic, "bp-c");
        let task_c = tokio::spawn(async move { producer_c.send_batch(batch_c).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !task_c.is_finished(),
            "a third concurrent send_batch must wait behind the pending admission"
        );

        // A's records expire (delivery timeout from enqueue), releasing the
        // budget; B and C are then admitted and delivered (B is dispatched
        // when C hits the full buffer, C by the explicit flush below).
        let mut a_errors = 0;
        for handle in handles_a {
            match tokio::time::timeout(Duration::from_secs(10), handle)
                .await
                .expect("batch A should expire")
            {
                Err(error) => {
                    assert!(
                        matches!(
                            error,
                            KafkaError::RequestTimeout | KafkaError::PartitionNotFound(_, _)
                        ),
                        "unexpected batch A error: {error:?}"
                    );
                    a_errors += 1;
                }
                Ok(meta) => panic!("batch A must fail, got {meta:?}"),
            }
        }
        assert_eq!(a_errors, 2);

        let handles_b = tokio::time::timeout(Duration::from_secs(10), task_b)
            .await
            .expect("pending send_batch must unblock once budget is released")
            .expect("batch B task panicked")
            .expect("batch B send_batch");
        let handles_c = tokio::time::timeout(Duration::from_secs(10), task_c)
            .await
            .expect("queued send_batch must unblock once budget is released")
            .expect("batch C task panicked")
            .expect("batch C send_batch");
        assert_eq!(handles_b.len() + handles_c.len(), 4);

        // A's timeout failure was never reported to a barrier, so this flush
        // must both deliver the admitted batches and report that earlier
        // failure (M1 failure memory). A second flush must not re-report it.
        let flush_result = producer.flush().await;
        assert!(
            matches!(flush_result, Err(KafkaError::RequestTimeout)),
            "flush must report the earlier unreported batch-A failure, got {flush_result:?}"
        );
        producer
            .flush()
            .await
            .expect("second flush must not re-report the consumed failure");

        let mut offsets: Vec<i64> = Vec::new();
        for handle in handles_b.into_iter().chain(handles_c) {
            let meta = handle.await.expect("batched record should be delivered");
            assert_eq!(meta.partition, 0);
            assert!(meta.offset >= 0);
            offsets.push(meta.offset);
        }
        offsets.sort_unstable();
        assert_eq!(offsets, vec![0, 1, 2, 3]);

        let consumed = common::consume_all_timeout(
            &client,
            &unique("cg-acc-bounded"),
            &topic,
            4,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 4);

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_max_in_flight_preserves_partition_order() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-inflight");
        common::create_topic(&client, &topic, 6).await;

        // max_in_flight=3 allows up to three concurrent per-broker requests
        // while each partition's chunks are still serialized; with a small
        // max_batch_bytes every partition is split into several chunks, so
        // this exercises aggregated multi-partition requests under a
        // multi-request in-flight window and asserts per-partition ordering.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_max_in_flight(3)
                    .with_max_batch_bytes(512)
                    .with_linger(60_000)
                    .with_batch_size(64 * 1024 * 1024),
            )
            .await
            .expect("Failed to create producer");

        let mut records = Vec::new();
        for partition in 0..6 {
            for i in 0..8 {
                records.push(
                    ProducerRecord::new(
                        topic.clone(),
                        format!("inflight-p{partition}-{i}-{}", "q".repeat(128)).into(),
                    )
                    .with_partition(partition),
                );
            }
        }
        let handles = producer.send_batch(records).await.expect("send_batch");
        producer.flush().await.expect("flush");

        let mut next_offset: HashMap<i32, i64> = HashMap::new();
        for (i, handle) in handles.into_iter().enumerate() {
            let meta = handle.await.unwrap_or_else(|e| panic!("record {i}: {e}"));
            if let Some(&previous) = next_offset.get(&meta.partition) {
                assert_eq!(
                    meta.offset, previous,
                    "record {i}: partition {} offsets must stay ordered",
                    meta.partition
                );
            } else {
                assert_eq!(
                    meta.offset, 0,
                    "record {i}: first offset on partition {}",
                    meta.partition
                );
            }
            next_offset.insert(meta.partition, meta.offset + 1);
        }
        assert_eq!(next_offset.len(), 6, "all partitions must be used");
        for (partition, offset) in &next_offset {
            assert_eq!(*offset, 8, "partition {partition} should have 8 records");
        }

        let consumed = common::consume_all_timeout(
            &client,
            &unique("cg-acc-inflight"),
            &topic,
            48,
            Duration::from_secs(30),
        )
        .await;
        assert_eq!(consumed.len(), 48);

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_send_direct_is_single_request_and_keeps_order() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-direct");
        common::create_topic(&client, &topic, 1).await;

        // Non-idempotent direct sends: each call is one request/response.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_idempotence(false)
                    .with_linger(60_000)
                    .with_batch_size(64 * 1024 * 1024),
            )
            .await
            .expect("Failed to create producer");
        for i in 0..5 {
            let meta = producer
                .send_direct(
                    ProducerRecord::new(topic.clone(), format!("direct-{i}").into())
                        .with_partition(0),
                )
                .await
                .expect("send_direct");
            assert!(
                meta.offset >= 0,
                "direct send should return a broker offset"
            );
            assert_eq!(meta.partition, 0);
        }

        // Buffered record submitted first must be flushed before a direct
        // record submitted later, preserving per-partition call order.
        let buffered =
            ProducerRecord::new(topic.clone(), "buffered-before-direct".into()).with_partition(0);
        let deliveries = producer
            .send_batch(vec![buffered])
            .await
            .expect("send_batch");
        assert_eq!(deliveries.len(), 1);
        let direct_meta = producer
            .send_direct(
                ProducerRecord::new(topic.clone(), "direct-after-buffered".into())
                    .with_partition(0),
            )
            .await
            .expect("send_direct after buffered");
        assert!(direct_meta.offset >= 0);
        let buffered_meta = deliveries
            .into_iter()
            .next()
            .unwrap()
            .await
            .expect("buffered record");
        assert!(
            buffered_meta.offset < direct_meta.offset,
            "buffered record (offset {}) must precede direct record (offset {})",
            buffered_meta.offset,
            direct_meta.offset
        );
        producer.flush().await.expect("flush");

        // Idempotent direct sends attach the next per-partition sequence.
        let idempotent = client
            .producer(ProducerConfig::new().with_linger(60_000))
            .await
            .expect("Failed to create producer");
        let mut last_offset = -1;
        for i in 0..3 {
            let meta = idempotent
                .send_direct(
                    ProducerRecord::new(topic.clone(), format!("idem-direct-{i}").into())
                        .with_partition(0),
                )
                .await
                .expect("idempotent send_direct");
            assert!(
                meta.offset > last_offset,
                "idempotent direct offsets increase"
            );
            last_offset = meta.offset;
        }

        let consumed = common::consume_all_timeout(
            &client,
            &unique("cg-acc-direct"),
            &topic,
            10,
            Duration::from_secs(20),
        )
        .await;
        let values = values_of(&consumed);
        assert_eq!(values.len(), 10);
        // Single partition: broker order equals submission order.
        assert_eq!(
            values,
            vec![
                "direct-0".to_string(),
                "direct-1".to_string(),
                "direct-2".to_string(),
                "direct-3".to_string(),
                "direct-4".to_string(),
                "buffered-before-direct".to_string(),
                "direct-after-buffered".to_string(),
                "idem-direct-0".to_string(),
                "idem-direct-1".to_string(),
                "idem-direct-2".to_string(),
            ]
        );

        producer.close().await.expect("close");
        idempotent.close().await.expect("close idempotent");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_delivery_timeout_counts_from_enqueue() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let missing = unique("acc-missing-topic");

        // Records for a topic that does not exist are buffered with an explicit
        // partition. The 100ms delivery timeout starts at enqueue, so a flush
        // after sleeping past the timeout must fail them with RequestTimeout
        // instead of waiting for metadata retries.
        // Non-idempotent: no lazy InitProducerId step can race the expiry
        // path, so the only failure that can be reported is the timeout.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_idempotence(false)
                    .with_delivery_timeout(100)
                    .with_linger(60_000)
                    .with_batch_size(64 * 1024 * 1024)
                    .with_retries(3),
            )
            .await
            .expect("Failed to create producer");

        let handles = producer
            .send_batch(vec![
                ProducerRecord::new(missing.clone(), "expired-0".into()).with_partition(0),
                ProducerRecord::new(missing.clone(), "expired-1".into()).with_partition(0),
            ])
            .await
            .expect("records with an explicit partition should buffer");

        tokio::time::sleep(Duration::from_millis(150)).await;

        let flush_result = producer.flush().await;
        assert!(
            matches!(flush_result, Err(KafkaError::RequestTimeout)),
            "flush must report RequestTimeout, got {flush_result:?}"
        );
        for (i, handle) in handles.into_iter().enumerate() {
            let error = match handle.await {
                Err(error) => error,
                Ok(meta) => panic!("record {i}: expected timeout, got {meta:?}"),
            };
            assert!(
                matches!(error, KafkaError::RequestTimeout),
                "record {i}: expected RequestTimeout, got {error:?}"
            );
        }

        producer.close().await.expect("close");
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_buffered_record_expires_without_flush_even_with_long_linger() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-expire");
        common::create_topic(&client, &topic, 1).await;

        // Long linger and a huge batch_size mean nothing would flush this
        // record; only the deadline timer can resolve it. Delivery timeout
        // starts at enqueue, so it must fire at ~150ms, not at the linger tick.
        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_idempotence(false)
                    .with_delivery_timeout(150)
                    .with_linger(10_000)
                    .with_batch_size(64 * 1024 * 1024),
            )
            .await
            .expect("Failed to create producer");
        let started = Instant::now();
        let handles = producer
            .send_batch(vec![
                ProducerRecord::new(topic.clone(), "never-sent".into()).with_partition(0),
            ])
            .await
            .expect("record buffers");
        for handle in handles {
            let error = match handle.await {
                Err(error) => error,
                Ok(meta) => panic!("buffered record should expire, got {meta:?}"),
            };
            assert!(
                matches!(error, KafkaError::RequestTimeout),
                "expected RequestTimeout, got {error:?}"
            );
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "delivery timeout must fire promptly without flush/linger, took {:?}",
            started.elapsed()
        );

        // The expiry failure was never reported to a barrier, so the next
        // barrier covering it (close) must report it (M1 failure memory).
        let close_result = producer.close().await;
        assert!(
            matches!(close_result, Err(KafkaError::RequestTimeout)),
            "close must report the unreported expiry failure, got {close_result:?}"
        );

        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_commit_fails_after_record_failure_and_abort_recovers() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-txn-fail");
        let missing = unique("acc-txn-missing");
        common::create_topic(&client, &topic, 1).await;

        let producer = Arc::new(
            client
                .producer(
                    ProducerConfig::new()
                        .with_transactional_id(unique("acc-txn-fail-id"))
                        // Generous enough for the first transaction-coordinator
                        // lookup on a freshly started broker; the failing
                        // record still expires well within the test timeout.
                        .with_delivery_timeout(1500)
                        .with_linger(60_000)
                        .with_batch_size(64 * 1024 * 1024),
                )
                .await
                .expect("Failed to create producer"),
        );
        producer
            .init_transactions()
            .await
            .expect("init_transactions");
        producer
            .begin_transaction()
            .await
            .expect("begin_transaction");

        // A record for a topic without a leader fails inside the transaction.
        let bad = producer
            .send_batch(vec![
                ProducerRecord::new(missing.clone(), "lost".into()).with_partition(0),
            ])
            .await
            .expect("explicit-partition record buffers");

        // M6: while commit is in progress (waiting for the failing record's
        // metadata retries), a new send must be rejected with
        // InvalidTransactionState rather than joining the transaction.
        let producer_for_send = Arc::clone(&producer);
        let topic_for_send = topic.clone();
        let send_during_commit = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            producer_for_send
                .send(ProducerRecord::new(topic_for_send, "during-commit".into()).with_partition(0))
                .await
        });

        let commit_result = producer.commit_transaction().await;
        assert!(
            commit_result.is_err(),
            "commit must not commit a transaction with a failed record"
        );
        let late_send = tokio::time::timeout(Duration::from_secs(5), send_during_commit)
            .await
            .expect("send during commit should resolve")
            .expect("send task panicked");
        assert!(
            matches!(late_send, Err(KafkaError::InvalidTransactionState(_))),
            "a send issued while commit is in progress must be rejected, got {late_send:?}"
        );
        let bad_error = bad
            .into_iter()
            .next()
            .expect("one handle")
            .await
            .expect_err("the failed record must report an error");
        assert!(
            matches!(
                bad_error,
                KafkaError::RequestTimeout | KafkaError::PartitionNotFound(_, _)
            ),
            "unexpected record error: {bad_error:?}"
        );

        // Abort is allowed after the failed commit and leaves the producer
        // recoverable; the next transaction commits normally.
        producer
            .abort_transaction()
            .await
            .expect("abort after failed commit must succeed");
        producer
            .begin_transaction()
            .await
            .expect("begin after abort");
        let good = producer
            .send_batch(vec![
                ProducerRecord::new(topic.clone(), "after-abort".into()).with_partition(0),
            ])
            .await
            .expect("send_batch in next transaction");
        producer
            .commit_transaction()
            .await
            .expect("commit next transaction");
        for handle in good {
            handle.await.expect("committed record delivered");
        }

        let consumed = common::consume_all_timeout(
            &client,
            &unique("cg-acc-txn-fail"),
            &topic,
            1,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(consumed.len(), 1);
        assert_eq!(
            consumed[0].value.as_deref(),
            Some(&b"after-abort"[..]),
            "only the committed record may be consumed"
        );

        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_read_committed_sees_only_committed_transaction() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("acc-eos");
        let group = unique("cg-acc-eos");
        common::create_topic(&client, &topic, 1).await;

        let producer = client
            .producer(
                ProducerConfig::new()
                    .with_transactional_id(unique("acc-eos-id"))
                    .with_linger(50),
            )
            .await
            .expect("Failed to create producer");
        producer
            .init_transactions()
            .await
            .expect("init_transactions");

        // Transaction 1: produce and flush, then abort. The batch reaches the
        // broker and is marked aborted by EndTxn(abort).
        producer.begin_transaction().await.expect("begin txn 1");
        let aborted = producer
            .send_batch(vec![
                ProducerRecord::new(topic.clone(), "aborted-record".into()).with_partition(0),
            ])
            .await
            .expect("send_batch txn 1");
        producer.flush().await.expect("flush txn 1");
        for handle in aborted {
            // The data was appended before the abort marker; its delivery
            // outcome is success even though read_committed consumers hide it.
            let _ = handle.await;
        }
        producer.abort_transaction().await.expect("abort txn 1");

        // Transaction 2: produce and commit.
        producer.begin_transaction().await.expect("begin txn 2");
        let committed = producer
            .send_batch(vec![
                ProducerRecord::new(topic.clone(), "committed-record".into()).with_partition(0),
            ])
            .await
            .expect("send_batch txn 2");
        producer.commit_transaction().await.expect("commit txn 2");
        for handle in committed {
            handle.await.expect("committed record delivered");
        }

        // A read_committed consumer must see only the committed record, even
        // though the aborted one occupies an earlier offset.
        let mut consumer = client
            .consumer(
                ConsumerConfig::new()
                    .with_group_id(group)
                    .with_auto_offset_reset(AutoOffsetReset::Earliest)
                    .with_isolation_level(IsolationLevel::ReadCommitted)
                    .with_min_bytes(0)
                    .with_max_wait(Duration::from_secs(2)),
            )
            .expect("Failed to create consumer");
        consumer.subscribe(vec![topic.clone()]).await.unwrap();
        let mut values = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while values.is_empty() && Instant::now() < deadline {
            let records = consumer
                .poll_timeout(Duration::from_secs(2))
                .await
                .expect("poll");
            values.extend(records.into_iter().map(|r| {
                r.value
                    .as_deref()
                    .map(|v| String::from_utf8_lossy(v).into_owned())
                    .unwrap_or_else(|| "<tombstone>".to_string())
            }));
        }
        assert_eq!(
            values,
            vec!["committed-record".to_string()],
            "read_committed must hide the aborted record and show the committed one"
        );

        drop(consumer);
        producer.close().await.expect("close");
        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}
