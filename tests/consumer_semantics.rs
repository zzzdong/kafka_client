//! Consumer semantics integration tests (D-02).
//!
//! Covers:
//! - `READ_COMMITTED` filtering of aborted transactional records while
//!   committed and non-transactional records remain visible
//! - `poll()` never returning more than `max_poll_records` in one call
//! - `seek_and_wait` invalidating fetched/prefetched data and replaying from
//!   the requested offset without stale duplicates
//!
//! Run locally:
//!   KAFKA_BOOTSTRAP=127.0.0.1:9092 KAFKA_CLUSTER_SIZE=1 \
//!     cargo test --test consumer_semantics --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{build_test_client, compose, run_with_timeout};
use kafka_client::{ConsumerConfig, Header, ProducerConfig, ProducerRecord};
use std::collections::HashSet;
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

async fn delete_topics(client: &kafka_client::Client, topics: &[&str]) {
    for topic in topics {
        if let Err(e) = client.admin().delete_topic(topic).await {
            eprintln!("  cleanup: delete_topic({topic}) failed: {e}");
        }
    }
}

/// Drain a direct-assignment consumer until `expected` records have been seen
/// or the deadline expires. Returns all records in delivery order.
async fn collect_direct(
    client: &kafka_client::Client,
    topic: &str,
    config: ConsumerConfig,
    expected: usize,
    timeout: Duration,
) -> Vec<kafka_client::ConsumerRecord> {
    let mut consumer = client.consumer(config).expect("Failed to create consumer");
    consumer
        .assign(topic.to_string(), vec![0])
        .await
        .expect("assign");
    let mut all = Vec::new();
    let deadline = Instant::now() + timeout;
    while all.len() < expected && Instant::now() < deadline {
        all.extend(
            consumer
                .poll_timeout(Duration::from_millis(1500))
                .await
                .expect("poll"),
        );
    }
    // Give an extra poll window so a record that should have been filtered
    // (or a duplicate) has a chance to surface before assertions run.
    if all.len() >= expected
        && let Ok(extra) = consumer.poll_timeout(Duration::from_millis(300)).await
        && !extra.is_empty()
    {
        all.extend(extra);
    }
    consumer.close().await.expect("close");
    all
}

fn values(records: &[kafka_client::ConsumerRecord]) -> HashSet<String> {
    records.iter().map(display_value).collect()
}

/// Human-readable value for assertions/messages: `<tombstone>` for a null
/// value, otherwise the UTF-8 lossy payload.
fn display_value(record: &kafka_client::ConsumerRecord) -> String {
    record
        .value
        .as_deref()
        .map(|v| String::from_utf8_lossy(v).into_owned())
        .unwrap_or_else(|| "<tombstone>".to_string())
}

#[tokio::test]
async fn read_committed_filters_aborted_and_keeps_committed() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("cs-read-committed");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;

        // Aborted transaction: must never be visible to READ_COMMITTED.
        let producer = client
            .producer(ProducerConfig::new().with_transactional_id(unique("cs-txn")))
            .await
            .expect("Failed to create producer");
        producer.init_transactions().await.unwrap();
        producer.begin_transaction().await.unwrap();
        producer
            .send(ProducerRecord::new(topic.clone(), "aborted-1".into()))
            .await
            .unwrap();
        producer
            .send(ProducerRecord::new(topic.clone(), "aborted-2".into()))
            .await
            .unwrap();
        producer.abort_transaction().await.unwrap();

        // Committed transaction: visible to both isolation levels.
        producer.begin_transaction().await.unwrap();
        producer
            .send(ProducerRecord::new(topic.clone(), "committed-1".into()))
            .await
            .unwrap();
        producer
            .send(ProducerRecord::new(topic.clone(), "committed-2".into()))
            .await
            .unwrap();
        producer.commit_transaction().await.unwrap();

        // Non-transactional record: always visible.
        let plain = client
            .producer(ProducerConfig::new())
            .await
            .expect("Failed to create producer");
        plain
            .send(ProducerRecord::new(topic.clone(), "plain-1".into()))
            .await
            .unwrap();
        plain.flush().await.unwrap();
        drop(plain);

        // READ_UNCOMMITTED (default): all five data records.
        let uncommitted = collect_direct(
            &client,
            &topic,
            ConsumerConfig::new().with_earliest(),
            5,
            Duration::from_secs(20),
        )
        .await;
        let uncommitted_values = values(&uncommitted);
        assert_eq!(
            uncommitted_values,
            HashSet::from([
                "aborted-1".to_string(),
                "aborted-2".to_string(),
                "committed-1".to_string(),
                "committed-2".to_string(),
                "plain-1".to_string(),
            ]),
            "READ_UNCOMMITTED should expose every data record (control markers excluded)"
        );

        // READ_COMMITTED: aborted records filtered out.
        let committed = collect_direct(
            &client,
            &topic,
            ConsumerConfig::new().with_earliest().with_read_committed(),
            3,
            Duration::from_secs(20),
        )
        .await;
        let committed_values = values(&committed);
        assert_eq!(
            committed_values,
            HashSet::from([
                "committed-1".to_string(),
                "committed-2".to_string(),
                "plain-1".to_string(),
            ]),
            "READ_COMMITTED must filter aborted records and return committed/plain ones"
        );
        assert_eq!(
            committed.len(),
            3,
            "no duplicate or control records expected: {:?}",
            committed
                .iter()
                .map(|r| (r.offset, display_value(r)))
                .collect::<Vec<_>>()
        );

        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn poll_never_exceeds_max_poll_records() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("cs-poll-cap");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;
        common::produce_messages(&client, &topic, 30).await;

        let mut consumer = client
            .consumer(
                ConsumerConfig::new()
                    .with_earliest()
                    .with_max_poll_records(5),
            )
            .expect("Failed to create consumer");
        consumer
            .assign(topic.clone(), vec![0])
            .await
            .expect("assign");

        let mut all = Vec::new();
        let mut largest_batch = 0usize;
        let deadline = Instant::now() + Duration::from_secs(20);
        while all.len() < 30 && Instant::now() < deadline {
            let batch = consumer
                .poll_timeout(Duration::from_millis(1500))
                .await
                .expect("poll");
            largest_batch = largest_batch.max(batch.len());
            all.extend(batch);
        }
        consumer.close().await.unwrap();

        assert_eq!(all.len(), 30, "all 30 records should be consumed");
        assert!(
            largest_batch <= 5,
            "max_poll_records=5 violated: one poll returned {largest_batch} records"
        );
        let mut offsets: Vec<i64> = all.iter().map(|r| r.offset).collect();
        offsets.sort_unstable();
        assert_eq!(offsets, (0..30).collect::<Vec<_>>());

        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn seek_and_wait_replays_from_requested_offset_without_stale_duplicates() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("cs-seek-epoch");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;
        common::produce_messages(&client, &topic, 12).await;

        let mut consumer = client
            .consumer(
                ConsumerConfig::new()
                    .with_earliest()
                    .with_max_poll_records(4),
            )
            .expect("Failed to create consumer");
        consumer
            .assign(topic.clone(), vec![0])
            .await
            .expect("assign");

        // Read far enough that later fetches may already be in flight/prefetched.
        let mut first_pass = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while !first_pass
            .iter()
            .any(|r: &kafka_client::ConsumerRecord| r.offset >= 8)
            && Instant::now() < deadline
        {
            first_pass.extend(
                consumer
                    .poll_timeout(Duration::from_millis(1500))
                    .await
                    .expect("poll"),
            );
        }
        assert!(
            first_pass.iter().any(|r| r.offset >= 8),
            "should have advanced past offset 8 before seeking: {first_pass:?}"
        );

        // Seek back to offset 4 and wait for the epoch invalidation ack.
        consumer
            .seek_and_wait(topic.clone(), 0, 4)
            .await
            .expect("seek_and_wait");

        let mut replay = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while replay.len() < 8 && Instant::now() < deadline {
            replay.extend(
                consumer
                    .poll_timeout(Duration::from_millis(1500))
                    .await
                    .expect("poll after seek"),
            );
        }
        consumer.close().await.unwrap();

        let offsets: Vec<i64> = replay.iter().map(|r| r.offset).collect();
        assert!(
            offsets.iter().all(|&o| o >= 4),
            "stale pre-seek records leaked after seek: {offsets:?}"
        );
        let unique_offsets: HashSet<i64> = offsets.iter().copied().collect();
        assert_eq!(
            unique_offsets.len(),
            offsets.len(),
            "duplicate offsets after seek: {offsets:?}"
        );
        assert!(
            offsets.contains(&4),
            "replay should start at the requested offset 4: {offsets:?}"
        );
        assert_eq!(
            unique_offsets,
            (4..12).collect::<HashSet<_>>(),
            "replay should cover offsets 4..12 exactly: {offsets:?}"
        );

        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn tombstone_null_value_roundtrips_and_is_distinct_from_empty_value() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("cs-tombstones");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;

        let producer = client
            .producer(ProducerConfig::new())
            .await
            .expect("Failed to create producer");

        // 1) Baseline: key + normal value.
        producer
            .send(ProducerRecord::new(topic.clone(), "alive".into()).with_key("user-1"))
            .await
            .expect("send alive");
        // 2) key + null value (tombstone).
        producer
            .send(ProducerRecord::tombstone(topic.clone()).with_key("user-1"))
            .await
            .expect("send tombstone");
        // 3) key + explicit zero-length value: must stay Some(empty), not None.
        producer
            .send(ProducerRecord::new(topic.clone(), bytes::Bytes::new()).with_key("user-2"))
            .await
            .expect("send empty value");
        // 4) A second tombstone for the same key: the tombstone itself is still
        //    a readable record (compaction/delete semantics).
        producer
            .send(ProducerRecord::tombstone(topic.clone()).with_key("user-2"))
            .await
            .expect("send second tombstone");
        // 5) A tombstone may carry headers; they must survive next to the null
        //    value.
        producer
            .send(
                ProducerRecord::tombstone(topic.clone())
                    .with_key("user-3")
                    .with_headers(vec![Header {
                        key: "reason".into(),
                        value: "gdpr-delete".into(),
                    }]),
            )
            .await
            .expect("send tombstone with header");
        producer.flush().await.expect("flush");
        producer.close().await.expect("close producer");

        let records = collect_direct(
            &client,
            &topic,
            ConsumerConfig::new().with_earliest(),
            5,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            records.len(),
            5,
            "all five records must be readable: {records:?}"
        );

        let keys: Vec<Option<&[u8]>> = records.iter().map(|r| r.key.as_deref()).collect();
        assert_eq!(
            keys,
            vec![
                Some(&b"user-1"[..]),
                Some(&b"user-1"[..]),
                Some(&b"user-2"[..]),
                Some(&b"user-2"[..]),
                Some(&b"user-3"[..]),
            ],
            "keys must be preserved on normal, tombstone and empty-value records"
        );

        // value semantics: None = tombstone, Some(empty) = zero-length value.
        assert_eq!(records[0].value.as_deref(), Some(&b"alive"[..]));
        assert_eq!(
            records[1].value, None,
            "key + null value must decode as None"
        );
        assert_eq!(
            records[2].value,
            Some(bytes::Bytes::new()),
            "key + empty value must decode as Some(empty), not None"
        );
        assert_ne!(
            records[1].value, records[2].value,
            "tombstone and empty value must stay distinct end to end"
        );
        assert_eq!(
            records[3].value, None,
            "a repeated tombstone for the same key must remain readable"
        );
        assert_eq!(
            records[4].value, None,
            "tombstone with headers must keep a null value"
        );
        assert_eq!(records[4].key.as_deref(), Some(&b"user-3"[..]));
        assert_eq!(records[4].headers.len(), 1);
        assert_eq!(records[4].headers[0].key, "reason");
        assert_eq!(
            records[4].headers[0].value.as_ref(),
            &b"gdpr-delete"[..],
            "headers on a tombstone must survive"
        );

        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn transactional_tombstones_respect_read_committed() {
    run_with_timeout(async {
        setup().await;
        let client = build_test_client().await;
        let topic = unique("cs-txn-tombstones");
        common::create_topic(&client, &topic, 1).await;
        common::wait_for_topic_ready(&client, &topic, 1).await;

        let producer = client
            .producer(ProducerConfig::new().with_transactional_id(unique("cs-txn-tombstone")))
            .await
            .expect("Failed to create producer");
        producer
            .init_transactions()
            .await
            .expect("init_transactions");

        // Aborted transaction: a tombstone and a normal record; both must be
        // invisible to READ_COMMITTED.
        producer.begin_transaction().await.expect("begin");
        producer
            .send(ProducerRecord::tombstone(topic.clone()).with_key("aborted-key"))
            .await
            .expect("send aborted tombstone");
        producer
            .send(
                ProducerRecord::new(topic.clone(), "aborted-value".into()).with_key("aborted-key"),
            )
            .await
            .expect("send aborted value");
        producer.abort_transaction().await.expect("abort");

        // Committed transaction: a normal record and a tombstone for another key.
        producer.begin_transaction().await.expect("begin 2");
        producer
            .send(ProducerRecord::new(topic.clone(), "committed-value".into()).with_key("live-key"))
            .await
            .expect("send committed value");
        producer
            .send(ProducerRecord::tombstone(topic.clone()).with_key("deleted-key"))
            .await
            .expect("send committed tombstone");
        producer.commit_transaction().await.expect("commit");

        // READ_COMMITTED: only the two committed records; the committed
        // tombstone stays a null value while the aborted tombstone is filtered.
        let committed = collect_direct(
            &client,
            &topic,
            ConsumerConfig::new().with_earliest().with_read_committed(),
            2,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            committed.len(),
            2,
            "aborted transaction must be filtered: {:?}",
            committed
                .iter()
                .map(|r| (r.offset, r.key.clone(), r.value.clone()))
                .collect::<Vec<_>>()
        );
        let committed_keys: Vec<Option<&[u8]>> =
            committed.iter().map(|r| r.key.as_deref()).collect();
        assert_eq!(
            committed_keys,
            vec![Some(&b"live-key"[..]), Some(&b"deleted-key"[..])]
        );
        assert_eq!(committed[0].value.as_deref(), Some(&b"committed-value"[..]));
        assert_eq!(
            committed[1].value, None,
            "a committed tombstone must be visible as None under read_committed"
        );

        // READ_UNCOMMITTED: the aborted records are visible too, including the
        // aborted tombstone as None; control markers stay hidden.
        let uncommitted = collect_direct(
            &client,
            &topic,
            ConsumerConfig::new().with_earliest(),
            4,
            Duration::from_secs(20),
        )
        .await;
        assert_eq!(
            uncommitted.len(),
            4,
            "read_uncommitted should expose aborted + committed data records"
        );
        assert_eq!(
            uncommitted[0].value, None,
            "aborted tombstone is readable under read_uncommitted"
        );
        assert_eq!(uncommitted[1].value.as_deref(), Some(&b"aborted-value"[..]));
        assert_eq!(uncommitted[2].key.as_deref(), Some(&b"live-key"[..]));
        assert_eq!(uncommitted[3].value, None, "committed tombstone");

        delete_topics(&client, &[&topic]).await;
        client.close().await.unwrap();
    })
    .await;
}
