//! Fault-injection integration tests for metadata / topic re-creation recovery
//! (Q-07).
//!
//! Runs against a live cluster (the local single-node KRaft broker is enough):
//!
//! ```text
//! KAFKA_BOOTSTRAP=127.0.0.1:9092 KAFKA_CLUSTER_SIZE=1 RUST_TEST_THREADS=1 \
//!   cargo test --features integration_tests --test fault_injection -- --nocapture
//! ```
//!
//! Coverage:
//!
//! * `consumer_recovers_from_stale_metadata_after_topic_recreate` — a client
//!   whose metadata cache still holds the *old* topic id (short TTL, expired)
//!   consumes the old records, then the topic is deleted and recreated under
//!   the same name through a separate admin client. A new consumer assigned to
//!   the recreated topic with `auto.offset.reset=earliest` must refresh the
//!   expired metadata before fetching, resolve offset 0 of the new log, and
//!   deliver exactly the new records — no loss, no duplicate, no error leaking
//!   to `poll()`.
//! * `producer_recovers_after_topic_delete_and_recreate` — a producer created
//!   before the delete (client metadata TTL pinned for 5 minutes, so the cached
//!   topic id is stale) is reused after the same-named topic is recreated. Its
//!   first `send()` must self-heal inside the in-send retry loop (it refreshes
//!   metadata and re-resolves the recreated topic's new id), and a group
//!   consumer on the same client then reads exactly the two new records.
//! * `l1_group_subscribe_recovers_from_stale_topic_id_after_recreate` (F-1) —
//!   a group consumer's `subscribe()` on a client pinned to the OLD topic id
//!   must refresh metadata on the `OffsetFetch` stale-topic error, rebuild the
//!   request with the new topic id and succeed (no `GroupError(UNKNOWN_TOPIC_ID)`).
//! * `l2_direct_consumer_recovers_from_stale_fetch_session_after_recreate`
//!   (F-2) — a direct consumer that already holds an incremental fetch session
//!   keyed by the old topic id must discard that session on the stale-topic
//!   fetch error, force a metadata refresh, send a full request with the new
//!   topic id and deliver the recreated log's records within a bounded time.
//! * `l3_producer_single_send_self_heals_after_topic_recreate` (F-3) — with
//!   only one retry budget (`retries = 1`), a single `send()` on a producer
//!   whose client is pinned to the old topic id must succeed after the in-send
//!   metadata refresh and topic-id re-resolution, and the record must be
//!   readable from the recreated topic.
//!
//! All tests use unique topic/group names, delete the topic and groups at the
//! end, and poll for metadata propagation instead of assuming fixed sleeps. The
//! delete/re-create is driven through a *separate* admin client so the
//! "stale" client's metadata cache is not refreshed by the admin calls.
//!
//! ACL fault injection needs an ACL-enabled broker (the local single-node
//! broker has no authorizer); existing `tests/acl.rs` covers ACL allow/deny
//! enforcement against an ACL cluster and is not duplicated here.

#![cfg(feature = "integration_tests")]

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{build_test_client, compose, run_with_timeout};
use kafka_client::admin::NewTopic;
use kafka_client::{
    AutoOffsetReset, Client, ConsumerConfig, KafkaErrorCode, ProducerConfig, ProducerRecord,
};
use tokio::time::sleep;

/// Metadata TTL for the "pinned/stale" clients: long enough that TTL expiry
/// cannot explain any recovery (only an error-driven refresh can).
const PINNED_METADATA_TTL: Duration = Duration::from_secs(300);
/// Metadata TTL for the consumer client: short enough that the metadata is
/// expired by the time the recreated topic is consumed, so the fetch schedule
/// path refreshes it before sending any request.
const SHORT_METADATA_TTL: Duration = Duration::from_millis(300);
/// Safety margin past [`SHORT_METADATA_TTL`] so expiry is deterministic.
const TTL_EXPIRY_MARGIN: Duration = Duration::from_millis(400);

/// Attempts for the producer in the re-create test: enough to exercise the
/// in-send retry loop against stale metadata without a multi-second backoff
/// tail (`retry_delay` grows exponentially per attempt).
const PRODUCER_RETRIES: u32 = 2;

static UNIQUE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = UNIQUE_COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}-{}-{nanos}-{seq}", std::process::id())
}

fn bootstrap_addrs() -> Vec<String> {
    let servers = std::env::var("KAFKA_BOOTSTRAP")
        .unwrap_or_else(|_| "127.0.0.1:29093,127.0.0.1:29095,127.0.0.1:29097".to_string());
    servers.split(',').map(|s| s.trim().to_string()).collect()
}

/// A client whose metadata cache TTL is pinned to `ttl`.
async fn build_client_with_metadata_ttl(client_id: &str, ttl: Duration) -> Client {
    Client::builder(bootstrap_addrs())
        .with_client_id(client_id)
        .with_metadata_ttl(ttl)
        .build()
        .await
        .unwrap_or_else(|e| panic!("failed to build {client_id} client: {e}"))
}

fn producer_config() -> ProducerConfig {
    ProducerConfig::new()
        .with_timeout(15_000)
        .with_retries(PRODUCER_RETRIES)
        .with_linger(1)
}

/// Produce `count` records with values `<prefix>-<i>`, returning the
/// `(partition, offset)` set assigned by the broker.
async fn produce_records(
    client: &Client,
    topic: &str,
    prefix: &str,
    count: usize,
) -> BTreeSet<(i32, i64)> {
    let producer = client
        .producer(producer_config())
        .await
        .expect("failed to create producer");
    let mut offsets = BTreeSet::new();
    for i in 0..count {
        let record = ProducerRecord::new(
            topic.to_string(),
            bytes::Bytes::from(format!("{prefix}-{i}")),
        );
        let meta = producer
            .send(record)
            .await
            .unwrap_or_else(|e| panic!("failed to produce {prefix}-{i} to '{topic}': {e}"));
        assert_eq!(meta.topic, topic);
        assert!(
            meta.offset >= 0,
            "record {prefix}-{i} was acknowledged with a negative offset {}",
            meta.offset
        );
        offsets.insert((meta.partition, meta.offset));
    }
    producer.flush().await.expect("flush producer");
    offsets
}

/// Delete `topic` through `admin_client` and wait until it no longer appears in
/// the cluster's topic listing (deletion is asynchronous on the broker).
async fn delete_topic_and_wait(admin_client: &Client, topic: &str) {
    let admin = admin_client.admin();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match admin.delete_topic(topic).await {
            Ok(result) if result.is_success() => break,
            Ok(result) if result.error_code == KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION => {
                println!("  delete_topic({topic}): topic already gone");
                break;
            }
            Ok(result) if Instant::now() < deadline => {
                eprintln!(
                    "  delete_topic({topic}) returned {} ({:?}); retrying",
                    result.error_code, result.error_message
                );
            }
            Ok(result) => panic!(
                "delete_topic({topic}) failed: {} ({:?})",
                result.error_code, result.error_message
            ),
            Err(error) if Instant::now() < deadline => {
                eprintln!("  delete_topic({topic}) request failed: {error}; retrying");
            }
            Err(error) => panic!("delete_topic({topic}) request failed: {error}"),
        }
        sleep(Duration::from_millis(200)).await;
    }

    let listed_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let topics = admin
            .list_topics()
            .await
            .expect("list_topics after delete_topic");
        if !topics.iter().any(|t| t.name == topic) {
            println!("  topic '{topic}' deleted and no longer listed");
            return;
        }
        assert!(
            Instant::now() < listed_deadline,
            "topic '{topic}' is still listed 15s after delete_topic succeeded"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

/// Create `topic` under its old name again, retrying while the broker finishes
/// the asynchronous delete or metadata propagation, then wait for its leaders.
async fn create_topic_retry(admin_client: &Client, topic: &str, partitions: i32) {
    let rf = if common::cluster_size() >= 3 { 3 } else { 1 };
    let admin = admin_client.admin();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match admin
            .create_topic(&NewTopic::new(topic, partitions, rf as i16))
            .await
        {
            Ok(result) if result.is_success() || result.already_exists() => break,
            Ok(result) if Instant::now() < deadline => {
                eprintln!(
                    "  create_topic({topic}) returned {} ({:?}); retrying",
                    result.error_code, result.error_message
                );
            }
            Ok(result) => panic!(
                "create_topic({topic}) failed: {} ({:?})",
                result.error_code, result.error_message
            ),
            Err(error) if Instant::now() < deadline => {
                eprintln!("  create_topic({topic}) request failed: {error}; retrying");
            }
            Err(error) => panic!("create_topic({topic}) request failed: {error}"),
        }
        sleep(Duration::from_millis(250)).await;
    }
    common::wait_for_topic_ready(admin_client, topic, partitions).await;
}

/// Consume exactly `expected` records from `topic` with a fresh group
/// (earliest), failing with diagnostics on timeout / errors / extra records.
async fn consume_exactly(
    client: &Client,
    group: &str,
    topic: &str,
    expected: &BTreeSet<(i32, i64)>,
    label: &str,
) -> Vec<(i32, i64)> {
    let mut consumer = client
        .consumer(common::consumer_config(group, AutoOffsetReset::Earliest))
        .expect("failed to create consumer");
    tokio::time::timeout(
        Duration::from_secs(20),
        consumer.subscribe(vec![topic.to_string()]),
    )
    .await
    .unwrap_or_else(|_| panic!("{label}: subscribe did not return within 20s"))
    .unwrap_or_else(|e| panic!("{label}: subscribe failed: {e}"));

    let mut records: Vec<(i32, i64)> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match consumer.poll_timeout(Duration::from_millis(500)).await {
            Ok(batch) => {
                for record in batch {
                    records.push((record.partition, record.offset));
                }
            }
            Err(error) => errors.push(error.to_string()),
        }
        let set: BTreeSet<(i32, i64)> = records.iter().copied().collect();
        if &set == expected && set.len() == records.len() && errors.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            panic!(
                "{label}: did not consume the expected records within 20s\n  expected={expected:?}\n  records={records:?}\n  errors={errors:?}"
            );
        }
    }

    // Short grace window: catch any duplicate / late re-delivery and any error
    // that surfaces only after the expected set was complete.
    let grace_end = Instant::now() + Duration::from_millis(1000);
    while Instant::now() < grace_end {
        match consumer.poll_timeout(Duration::from_millis(200)).await {
            Ok(batch) => {
                for record in batch {
                    records.push((record.partition, record.offset));
                }
            }
            Err(error) => errors.push(error.to_string()),
        }
    }

    if let Err(error) = consumer.close().await {
        eprintln!("  cleanup: {label}: consumer.close() failed: {error}");
    }

    assert!(
        errors.is_empty(),
        "{label}: poll reported errors: {errors:?} (records={records:?})"
    );
    let set: BTreeSet<(i32, i64)> = records.iter().copied().collect();
    assert_eq!(
        set.len(),
        records.len(),
        "{label}: duplicate delivery: {records:?}"
    );
    assert_eq!(
        &set, expected,
        "{label}: consumed set differs from produced set (records={records:?})"
    );
    records
}

async fn cleanup_topic_and_groups(client: &Client, topic: &str, groups: &[&str]) {
    let admin = client.admin();
    // Delete the topic (best effort with retries).
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match admin.delete_topic(topic).await {
            Ok(result) if result.is_success() => {
                println!("  cleanup: topic '{topic}' deleted");
                break;
            }
            Ok(result) if result.error_code == KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION => {
                println!("  cleanup: topic '{topic}' already gone");
                break;
            }
            Ok(result) if Instant::now() < deadline => {
                eprintln!(
                    "  cleanup: delete_topic({topic}) returned {} ({:?}); retrying",
                    result.error_code, result.error_message
                );
                sleep(Duration::from_millis(200)).await;
            }
            Ok(result) => {
                eprintln!(
                    "  cleanup: failed to delete topic '{topic}': {} ({:?})",
                    result.error_code, result.error_message
                );
                break;
            }
            Err(error) if Instant::now() < deadline => {
                eprintln!("  cleanup: delete_topic({topic}) request failed: {error}; retrying");
                sleep(Duration::from_millis(200)).await;
            }
            Err(error) => {
                eprintln!("  cleanup: failed to delete topic '{topic}': {error}");
                break;
            }
        }
    }
    // Delete every group used by the test; consumers were closed, so the
    // groups should be empty (retry briefly while the coordinator catches up).
    for group in groups {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match admin.delete_group(group).await {
                Ok(()) => {
                    println!("  cleanup: group '{group}' deleted");
                    break;
                }
                Err(error) if Instant::now() < deadline => {
                    eprintln!("  cleanup: delete_group({group}) failed: {error}; retrying");
                    sleep(Duration::from_millis(250)).await;
                }
                Err(error) => {
                    eprintln!("  cleanup: failed to delete group '{group}': {error}");
                    break;
                }
            }
        }
    }
}

// ============================================================================
// Consumer: topic delete + same-name recreate -> expired metadata refresh
// ============================================================================

#[tokio::test]
async fn consumer_recovers_from_stale_metadata_after_topic_recreate() {
    run_with_timeout(async {
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let admin_client = build_test_client().await;

        let topic = unique("tc-fi-recreate-consumer");
        let group_old = unique("cg-fi-recreate-old");
        common::create_topic(&admin_client, &topic, 1).await;
        // Built *after* the topic exists: its startup metadata refresh caches
        // the OLD topic id. The short TTL means that by the time the recreated
        // topic is consumed the cache is expired and the fetch schedule path
        // refreshes it before sending any request.
        let stale_client =
            build_client_with_metadata_ttl("fi-stale-consumer", SHORT_METADATA_TTL).await;

        // 1. Old records on the original topic.
        let old_expected = produce_records(&admin_client, &topic, "old", 3).await;
        assert_eq!(old_expected.len(), 3);
        println!("  old topic: produced {old_expected:?}");

        // 2. The stale client consumes them, which caches the OLD topic id.
        let old_records = consume_exactly(
            &stale_client,
            &group_old,
            &topic,
            &old_expected,
            "old-topic consumption",
        )
        .await;
        println!("  old topic: consumer consumed {old_records:?}");
        let old_topic_id = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("stale client must have cached the old topic metadata");
        println!("  old topic id cached by the client: {old_topic_id}");

        // 3. Delete + same-name recreate through the separate admin client, so
        //    the consumer client's metadata cache is untouched.
        delete_topic_and_wait(&admin_client, &topic).await;
        create_topic_retry(&admin_client, &topic, 1).await;
        let new_topic_id = admin_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("admin client must see the recreated topic");
        assert_ne!(
            new_topic_id, old_topic_id,
            "a recreated topic must get a fresh topic id"
        );

        // 4. New records on the recreated topic (offsets 0 and 1 of the new
        //    log). Produced through the admin client, which only touches its
        //    own metadata cache.
        let new_expected = produce_records(&admin_client, &topic, "new", 2).await;
        assert_eq!(new_expected.len(), 2);
        println!("  recreated topic id {new_topic_id}: produced {new_expected:?}");

        // 5. Guarantee the short TTL has expired without any refresh on the
        //    consumer client, and confirm its cache still holds the old id.
        sleep(TTL_EXPIRY_MARGIN).await;
        assert_eq!(
            stale_client
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id),
            Some(old_topic_id),
            "consumer client must still hold the old topic id before it refreshes"
        );

        // 6. A consumer assigned directly to the recreated topic with
        //    `auto.offset.reset=earliest`: ListOffsets resolves offset 0 of the
        //    new log by name, then the fetch schedule sees the expired metadata
        //    and refreshes it to the new topic id before the first Fetch. The
        //    consumer must deliver exactly the two new records.
        let mut consumer = stale_client
            .consumer(
                ConsumerConfig::new()
                    .with_earliest()
                    .with_min_bytes(0)
                    .with_max_wait(Duration::from_millis(500)),
            )
            .expect("failed to create consumer");
        consumer
            .assign(topic.clone(), vec![0])
            .await
            .expect("direct assign failed");

        let mut records: Vec<(i32, i64)> = Vec::new();
        let mut errors: Vec<String> = Vec::new();
        let mut refreshed = false;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match consumer.poll_timeout(Duration::from_millis(500)).await {
                Ok(batch) => {
                    for record in batch {
                        records.push((record.partition, record.offset));
                    }
                }
                Err(error) => errors.push(error.to_string()),
            }
            if !refreshed {
                let cached = stale_client
                    .metadata()
                    .get_topic(&topic)
                    .await
                    .map(|t| t.topic_id);
                if cached == Some(new_topic_id) {
                    refreshed = true;
                    println!(
                        "  consumer client refreshed expired metadata to the new topic id before fetching"
                    );
                }
            }
            let set: BTreeSet<(i32, i64)> = records.iter().copied().collect();
            if set == new_expected && set.len() == records.len() {
                break;
            }
            if Instant::now() >= deadline {
                let cached = stale_client
                    .metadata()
                    .get_topic(&topic)
                    .await
                    .map(|t| t.topic_id);
                panic!(
                    "consumer did not deliver the new records within 20s\n  \
                     expected={new_expected:?}\n  records={records:?}\n  errors={errors:?}\n  \
                     cached topic id={cached:?} (old={old_topic_id}, new={new_topic_id})\n  \
                     refreshed={refreshed}"
                );
            }
        }

        // Watch for late / duplicate delivery after the expected set completed.
        let grace_end = Instant::now() + Duration::from_millis(1200);
        while Instant::now() < grace_end {
            match consumer.poll_timeout(Duration::from_millis(200)).await {
                Ok(batch) => {
                    for record in batch {
                        records.push((record.partition, record.offset));
                    }
                }
                Err(error) => errors.push(error.to_string()),
            }
        }
        let records_snapshot = records.clone();
        let errors_snapshot = errors.clone();

        if let Err(error) = consumer.close().await {
            eprintln!("  cleanup: consumer.close() failed: {error}");
        }
        cleanup_topic_and_groups(&admin_client, &topic, &[&group_old]).await;

        // --- assertions (after cleanup) ---
        assert!(
            refreshed,
            "the consumer client never refreshed its metadata to the new topic id"
        );
        assert!(
            errors_snapshot.is_empty(),
            "poll reported errors while recovering from stale metadata: {errors_snapshot:?}"
        );
        assert_eq!(
            records_snapshot.len(),
            new_expected.len(),
            "duplicate or extra delivery after metadata recovery: {records_snapshot:?}"
        );
        let set: BTreeSet<(i32, i64)> = records_snapshot.iter().copied().collect();
        assert_eq!(
            set, new_expected,
            "consumed set differs from the new topic's records: {records_snapshot:?}"
        );
        println!(
            "  PASS consumer stale-metadata recovery: consumed {records_snapshot:?} with no errors"
        );
    })
    .await;
}

// ============================================================================
// Producer: reuse a producer across delete + same-name recreate
// ============================================================================

#[tokio::test]
async fn producer_recovers_after_topic_delete_and_recreate() {
    run_with_timeout(async {
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let admin_client = build_test_client().await;

        let topic = unique("tc-fi-recreate-producer");
        let group_new = unique("cg-fi-recreate-producer");
        common::create_topic(&admin_client, &topic, 1).await;
        // Built *after* the topic exists; its metadata TTL is pinned to five
        // minutes, so only error-driven refresh can explain a recovery.
        let stale_client =
            build_client_with_metadata_ttl("fi-stale-producer", PINNED_METADATA_TTL).await;

        // A producer owned by the pinned-metadata client: producing the old
        // records caches the OLD topic id (and leader) in that client.
        let producer = stale_client
            .producer(producer_config())
            .await
            .expect("failed to create producer");
        let mut old_expected = BTreeSet::new();
        for i in 0..3 {
            let record = ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("old-{i}")));
            let meta = producer
                .send(record)
                .await
                .unwrap_or_else(|e| panic!("failed to produce old-{i}: {e}"));
            old_expected.insert((meta.partition, meta.offset));
        }
        producer.flush().await.expect("flush producer");
        assert_eq!(old_expected.len(), 3);
        println!("  old topic: produced {old_expected:?}");
        let old_topic_id = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("stale client must have cached the old topic metadata");
        println!("  old topic id cached by producer's client: {old_topic_id}");

        // Delete + same-name recreate through the separate admin client.
        delete_topic_and_wait(&admin_client, &topic).await;
        create_topic_retry(&admin_client, &topic, 1).await;
        let new_topic_id = admin_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("admin client must see the recreated topic");
        assert_ne!(new_topic_id, old_topic_id);
        assert_eq!(
            stale_client
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id),
            Some(old_topic_id),
            "producer's client must still hold the old topic id before recovery"
        );
        println!("  recreated topic id {new_topic_id} (producer still has {old_topic_id})");

        // Reuse the SAME producer. The stale topic id makes the first attempt
        // fail with a retryable metadata error; the in-send retry refreshes
        // metadata and re-resolves the topic id, so the *first* `send()` must
        // self-heal instead of exhausting its retries.
        let mut new_expected = BTreeSet::new();
        for i in 0..2 {
            let record = ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("new-{i}")));
            let meta = producer.send(record).await.unwrap_or_else(|error| {
                panic!(
                    "producer.send(new-{i}) with stale topic id {old_topic_id} failed; \
                     a single send must self-heal by refreshing metadata and re-resolving \
                     the topic id (new id {new_topic_id}): {error:?}"
                )
            });
            assert_eq!(meta.topic, topic);
            assert!(
                meta.offset >= 0,
                "new-{i} was acknowledged with a negative offset {}",
                meta.offset
            );
            new_expected.insert((meta.partition, meta.offset));
        }
        // NOTE: no `flush()` here — each `send()` already awaited its delivery.
        assert_eq!(
            new_expected,
            BTreeSet::from([(0, 0), (0, 1)]),
            "the recreated topic's log must start at offset 0 with the two new records"
        );
        assert_eq!(
            stale_client
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id),
            Some(new_topic_id),
            "the producer's client must hold the new topic id after recovery"
        );
        println!("  producer self-healed inside the first send; new records at {new_expected:?}");

        // A fresh group consumer on the SAME client (its metadata is now fresh
        // after the producer's refresh) must read exactly the two new records
        // from the recreated topic.
        let consumed = consume_exactly(
            &stale_client,
            &group_new,
            &topic,
            &new_expected,
            "recreated-topic consumption",
        )
        .await;
        println!("  recreated topic: consumer read {consumed:?}");

        drop(producer);
        cleanup_topic_and_groups(&admin_client, &topic, &[&group_new]).await;

        println!("  PASS producer delete/recreate recovery (single-send self-heal)");
    })
    .await;
}

// ============================================================================
// L1: group consumer subscribe() with a stale cached topic id
// ============================================================================

#[tokio::test]
async fn l1_group_subscribe_recovers_from_stale_topic_id_after_recreate() {
    run_with_timeout(async {
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let admin_client = build_test_client().await;

        let topic = unique("tc-fi-l1-group");
        let group_old = unique("cg-fi-l1-old");
        let group_new = unique("cg-fi-l1-new");
        common::create_topic(&admin_client, &topic, 1).await;

        // Pinned metadata TTL (5 minutes): the stale client's cache can only be
        // refreshed by an error-driven refresh, never by TTL expiry.
        let stale_client =
            build_client_with_metadata_ttl("fi-l1-stale-consumer", PINNED_METADATA_TTL).await;

        // 1. Consume the old records with a group consumer on the pinned client,
        //    which caches the OLD topic id in that client's metadata.
        let old_expected = produce_records(&admin_client, &topic, "old", 2).await;
        let old_records = consume_exactly(
            &stale_client,
            &group_old,
            &topic,
            &old_expected,
            "L1 old-topic group consumption",
        )
        .await;
        println!("  L1: old group consumer read {old_records:?}");
        let old_topic_id = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("stale client must have cached the old topic metadata");
        println!("  L1: old topic id cached by stale client: {old_topic_id}");

        // 2. Delete + same-name recreate through the separate admin client.
        delete_topic_and_wait(&admin_client, &topic).await;
        create_topic_retry(&admin_client, &topic, 1).await;
        let new_topic_id = admin_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("admin client must see the recreated topic");
        assert_ne!(new_topic_id, old_topic_id);
        assert_eq!(
            stale_client
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id),
            Some(old_topic_id),
            "pinned TTL must keep the stale client on the old topic id before subscribe()"
        );
        let new_expected = produce_records(&admin_client, &topic, "new", 2).await;
        assert_eq!(new_expected, BTreeSet::from([(0, 0), (0, 1)]));
        println!("  L1: recreated topic id {new_topic_id}; produced {new_expected:?}");

        // 3. A brand-new group consumer on the SAME client: `subscribe()` hits
        //    OffsetFetch with the stale topic id, receives UNKNOWN_TOPIC_ID,
        //    must refresh metadata + retry with the new topic id and succeed.
        let mut consumer = stale_client
            .consumer(common::consumer_config(&group_new, AutoOffsetReset::Earliest))
            .expect("failed to create L1 group consumer");
        let subscribe_result = tokio::time::timeout(
            Duration::from_secs(20),
            consumer.subscribe(vec![topic.clone()]),
        )
        .await
        .unwrap_or_else(|_| panic!("L1: subscribe() did not return within 20s"));
        if let Err(error) = &subscribe_result {
            panic!(
                "L1: subscribe() failed on a stale cached topic id {old_topic_id} \
                 (recreated id is {new_topic_id}): {error}"
            );
        }
        let cached_after_subscribe = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id);
        println!(
            "  L1: subscribe() succeeded; stale client topic id after subscribe: {cached_after_subscribe:?}"
        );
        assert_eq!(
            cached_after_subscribe,
            Some(new_topic_id),
            "F-1 fix must refresh metadata to the new topic id during subscribe()"
        );

        // 4. The new group consumer must read exactly the new records.
        let mut records: Vec<(i32, i64)> = Vec::new();
        let mut errors: Vec<String> = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match consumer.poll_timeout(Duration::from_millis(500)).await {
                Ok(batch) => {
                    for record in batch {
                        records.push((record.partition, record.offset));
                    }
                }
                Err(error) => errors.push(error.to_string()),
            }
            let set: BTreeSet<(i32, i64)> = records.iter().copied().collect();
            if set == new_expected && set.len() == records.len() && errors.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                panic!(
                    "L1: consumer did not deliver the new records within 20s\n  \
                     expected={new_expected:?}\n  records={records:?}\n  errors={errors:?}"
                );
            }
        }
        let grace_end = Instant::now() + Duration::from_millis(1000);
        while Instant::now() < grace_end {
            match consumer.poll_timeout(Duration::from_millis(200)).await {
                Ok(batch) => {
                    for record in batch {
                        records.push((record.partition, record.offset));
                    }
                }
                Err(error) => errors.push(error.to_string()),
            }
        }
        if let Err(error) = consumer.close().await {
            eprintln!("  cleanup: L1 consumer.close() failed: {error}");
        }
        cleanup_topic_and_groups(&admin_client, &topic, &[&group_old, &group_new]).await;

        assert!(
            errors.is_empty(),
            "L1: poll reported errors: {errors:?} (records={records:?})"
        );
        let set: BTreeSet<(i32, i64)> = records.iter().copied().collect();
        assert_eq!(set.len(), records.len(), "L1: duplicate delivery: {records:?}");
        assert_eq!(set, new_expected, "L1: unexpected records: {records:?}");
        println!("  PASS L1 group subscribe stale-topic-id recovery: {records:?}");
    })
    .await;
}

// ============================================================================
// L2: direct consumer with an established fetch session across a recreate
// ============================================================================

#[tokio::test]
async fn l2_direct_consumer_recovers_from_stale_fetch_session_after_recreate() {
    run_with_timeout(async {
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let admin_client = build_test_client().await;

        let topic = unique("tc-fi-l2-direct");
        common::create_topic(&admin_client, &topic, 1).await;
        let stale_client =
            build_client_with_metadata_ttl("fi-l2-stale-consumer", PINNED_METADATA_TTL).await;

        let old_expected_offsets = produce_records(&admin_client, &topic, "old", 3).await;
        assert_eq!(
            old_expected_offsets,
            BTreeSet::from([(0, 0), (0, 1), (0, 2)])
        );
        let old_topic_id = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("stale client must have cached the old topic metadata");

        // Direct-assign consumer on the pinned-metadata client. Consuming the old
        // records establishes a broker fetch session keyed by the OLD topic id
        // (and leaves the fetch position at offset 3).
        let mut consumer = stale_client
            .consumer(
                ConsumerConfig::new()
                    .with_earliest()
                    .with_min_bytes(0)
                    .with_max_wait(Duration::from_millis(500)),
            )
            .expect("failed to create L2 direct consumer");
        consumer
            .assign(topic.clone(), vec![0])
            .await
            .expect("L2 direct assign failed");

        let mut old_values: Vec<String> = Vec::new();
        let mut errors: Vec<String> = Vec::new();
        let old_expected_values: BTreeSet<String> = (0..3).map(|i| format!("old-{i}")).collect();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match consumer.poll_timeout(Duration::from_millis(400)).await {
                Ok(batch) => {
                    for record in batch {
                        old_values.push(value_of(&record));
                    }
                }
                Err(error) => errors.push(error.to_string()),
            }
            let set: BTreeSet<String> = old_values.iter().cloned().collect();
            if set == old_expected_values
                && old_values.len() == old_expected_values.len()
                && errors.is_empty()
            {
                break;
            }
            if Instant::now() >= deadline {
                panic!(
                    "L2: did not consume the old records within 20s\n  \
                     expected={old_expected_values:?}\n  values={old_values:?}\n  errors={errors:?}"
                );
            }
        }
        println!(
            "  L2: old direct consumer read {old_values:?}; fetch session is keyed by old topic id {old_topic_id}"
        );

        // Delete + same-name recreate; produce 2 new records at offsets 0..1
        // (the consumer position is 3, so the first fetch of the recreated log
        // hits OFFSET_OUT_OF_RANGE and auto.offset.reset=earliest rewinds to 0).
        delete_topic_and_wait(&admin_client, &topic).await;
        create_topic_retry(&admin_client, &topic, 1).await;
        let new_topic_id = admin_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("admin client must see the recreated topic");
        assert_ne!(new_topic_id, old_topic_id);
        let new_expected_offsets = produce_records(&admin_client, &topic, "new", 2).await;
        assert_eq!(
            new_expected_offsets,
            BTreeSet::from([(0, 0), (0, 1)])
        );
        // The pinned TTL (five minutes) means the metadata cache can only change
        // through the consumer's own error-driven refresh path. While the old
        // fetch session is keyed by `old_topic_id`, the error path may already
        // have refreshed the client cache (to `None` while the topic was deleted,
        // or to the new id after recreation); record what it is for diagnostics.
        let cached_before_recovery = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id);
        println!(
            "  L2: stale client topic id before recovery: {cached_before_recovery:?} \
             (old={old_topic_id}, new={new_topic_id})"
        );
        println!(
            "  L2: recreated topic id {new_topic_id}; produced new records at {new_expected_offsets:?}"
        );

        // Continue polling the SAME consumer: the stale fetch session must be
        // discarded, metadata forced fresh, and the next (full) fetch must carry
        // the new topic id and deliver the new records.
        let mut new_records: Vec<(i64, String)> = Vec::new();
        let mut recovery_errors: Vec<String> = Vec::new();
        let new_expected_values: BTreeSet<String> = (0..2).map(|i| format!("new-{i}")).collect();
        let deadline = Instant::now() + Duration::from_secs(25);
        loop {
            match consumer.poll_timeout(Duration::from_millis(500)).await {
                Ok(batch) => {
                    for record in batch {
                        new_records.push((record.offset, value_of(&record)));
                    }
                }
                Err(error) => recovery_errors.push(error.to_string()),
            }
            let values: BTreeSet<String> = new_records.iter().map(|(_, v)| v.clone()).collect();
            if values == new_expected_values
                && new_records.len() == new_expected_values.len()
                && recovery_errors.is_empty()
            {
                break;
            }
            if Instant::now() >= deadline {
                let cached = stale_client
                    .metadata()
                    .get_topic(&topic)
                    .await
                    .map(|t| t.topic_id);
                panic!(
                    "L2: consumer did not recover to the new records within 25s\n  \
                     expected={new_expected_values:?}\n  new_records={new_records:?}\n  \
                     errors={recovery_errors:?}\n  cached topic id={cached:?} \
                     (old={old_topic_id}, new={new_topic_id})"
                );
            }
        }
        let grace_end = Instant::now() + Duration::from_millis(1200);
        while Instant::now() < grace_end {
            match consumer.poll_timeout(Duration::from_millis(200)).await {
                Ok(batch) => {
                    for record in batch {
                        new_records.push((record.offset, value_of(&record)));
                    }
                }
                Err(error) => recovery_errors.push(error.to_string()),
            }
        }
        let cached_after_recovery = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id);
        if let Err(error) = consumer.close().await {
            eprintln!("  cleanup: L2 consumer.close() failed: {error}");
        }
        cleanup_topic_and_groups(&admin_client, &topic, &[]).await;

        assert!(
            recovery_errors.is_empty(),
            "L2: poll reported errors while recovering: {recovery_errors:?}"
        );
        assert_eq!(
            cached_after_recovery,
            Some(new_topic_id),
            "L2: error-driven refresh must update the pinned metadata to the new topic id"
        );
        let values: BTreeSet<String> = new_records.iter().map(|(_, v)| v.clone()).collect();
        assert_eq!(
            values, new_expected_values,
            "L2: unexpected recovery records: {new_records:?}"
        );
        assert_eq!(
            new_records.len(),
            new_expected_values.len(),
            "L2: duplicate delivery during recovery: {new_records:?}"
        );
        assert_eq!(
            new_records,
            vec![(0, "new-0".to_string()), (1, "new-1".to_string())],
            "L2: new records must be delivered at the recreated log's offsets 0 and 1"
        );
        println!(
            "  PASS L2 direct consumer stale-fetch-session recovery: {new_records:?}"
        );
    })
    .await;
}

fn value_of(record: &kafka_client::ConsumerRecord) -> String {
    record
        .value
        .as_ref()
        .map(|value| String::from_utf8_lossy(value).into_owned())
        .unwrap_or_default()
}

// ============================================================================
// L3: producer single send self-heals on stale cached topic id
// ============================================================================

#[tokio::test]
async fn l3_producer_single_send_self_heals_after_topic_recreate() {
    run_with_timeout(async {
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let admin_client = build_test_client().await;

        let topic = unique("tc-fi-l3-producer");
        let group_read = unique("cg-fi-l3-reader");
        common::create_topic(&admin_client, &topic, 1).await;

        // Pinned metadata TTL (5 minutes): only an error-driven refresh can
        // update the stale client's cached topic id.
        let stale_client =
            build_client_with_metadata_ttl("fi-l3-stale-producer", PINNED_METADATA_TTL).await;
        // `retries = 1`: the per-partition retry tree gets a single attempt, so
        // the aggregate first attempt plus one metadata-refreshing retry must
        // already be enough for one `send()` to self-heal.
        let producer = stale_client
            .producer(
                ProducerConfig::new()
                    .with_timeout(15_000)
                    .with_retries(1)
                    .with_linger(1),
            )
            .await
            .expect("failed to create L3 producer");

        // 1. Produce the old record through the pinned client: its metadata now
        //    holds the OLD topic id.
        let old_meta = producer
            .send(ProducerRecord::new(
                topic.clone(),
                bytes::Bytes::from("old-0"),
            ))
            .await
            .expect("failed to produce the old record");
        assert_eq!(old_meta.partition, 0);
        assert_eq!(old_meta.offset, 0);
        let old_topic_id = stale_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("stale client must have cached the old topic metadata");
        println!(
            "  L3: old record at (0, {}); cached old topic id {old_topic_id}",
            old_meta.offset
        );

        // 2. Delete + same-name recreate through the separate admin client, then
        //    produce one new record (offset 0 of the new log) through that client
        //    so the stale producer's cache stays stale until its own send.
        delete_topic_and_wait(&admin_client, &topic).await;
        create_topic_retry(&admin_client, &topic, 1).await;
        let new_topic_id = admin_client
            .metadata()
            .get_topic(&topic)
            .await
            .map(|t| t.topic_id)
            .expect("admin client must see the recreated topic");
        assert_ne!(new_topic_id, old_topic_id);
        assert_eq!(
            stale_client
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id),
            Some(old_topic_id),
            "pinned TTL must keep the producer client on the old topic id before its send"
        );
        let admin_expected = produce_records(&admin_client, &topic, "new", 1).await;
        assert_eq!(admin_expected, BTreeSet::from([(0, 0)]));
        println!(
            "  L3: recreated topic id {new_topic_id}; admin-produced record at {admin_expected:?}"
        );

        // 3. Exactly ONE `send()` on the stale producer: no caller retry and no
        //    second send. The first attempt fails with the stale topic id; the
        //    in-send retry refreshes metadata and re-resolves the topic id.
        let meta = producer
            .send(ProducerRecord::new(
                topic.clone(),
                bytes::Bytes::from("new-by-stale-producer"),
            ))
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "L3: a single send() with stale topic id {old_topic_id} failed \
                     (new id {new_topic_id}): {error:?}"
                )
            });
        assert_eq!(meta.topic, topic);
        assert_eq!(meta.partition, 0);
        assert_eq!(
            meta.offset, 1,
            "the self-healed send must append after the admin-produced record"
        );
        assert_eq!(
            stale_client
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id),
            Some(new_topic_id),
            "the in-send retry must have refreshed metadata to the new topic id"
        );
        println!(
            "  L3: single send self-healed; record acknowledged at (0, {})",
            meta.offset
        );

        // 4. A fresh consumer must read both records of the recreated log.
        let expected_all = BTreeSet::from([(0, 0), (0, 1)]);
        let consumed = consume_exactly(
            &admin_client,
            &group_read,
            &topic,
            &expected_all,
            "L3 recreated-topic consumption",
        )
        .await;
        println!("  L3: consumer read the recreated log offsets {consumed:?}");

        drop(producer);
        cleanup_topic_and_groups(&admin_client, &topic, &[&group_read]).await;

        println!("  PASS L3 producer single-send stale-topic-id self-heal");
    })
    .await;
}
