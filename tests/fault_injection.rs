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
//!   first `send()` fails with a retryable `UNKNOWN_TOPIC_ID` after the
//!   in-send retry loop, but that retry loop refreshes the client metadata; the
//!   next `send()` on the same producer succeeds, and a group consumer on the
//!   same client then reads exactly the two new records.
//!
//! Findings recorded by these tests (Q-07 report):
//!
//! * **F-1** — a *group* consumer's `subscribe()` on a client with a stale
//!   topic id does not refresh metadata on `UNKNOWN_TOPIC_ID`: its `OffsetFetch`
//!   carries the stale topic id and `subscribe()` returns
//!   `GroupError(UNKNOWN_TOPIC_ID)` (only `UNSTABLE_OFFSET_COMMIT` is retried
//!   there).
//! * **F-2** — a direct-assignment consumer that *does* reach the fetch stage
//!   with a stale topic id refreshes metadata on the first `UNKNOWN_TOPIC_ID`
//!   fetch error, but the incremental fetch session is not reset: every
//!   following incremental request keeps the stale session and repeats
//!   `UNKNOWN_TOPIC_ID` with growing backoff instead of recovering. (The
//!   consumer test below therefore pins the metadata by TTL expiry rather than
//!   by a fetch error; see the report for the log excerpt.)
//! * **F-3** — the buffered producer's in-send retry loop refreshes metadata on
//!   a retryable `UNKNOWN_TOPIC_ID`, but the retried `ProduceRequest` still
//!   carries the dispatch-time (stale) topic id, so `send()` exhausts its
//!   retries; only the *next* `send()` picks up the refreshed topic id.
//!
//! Both tests use unique topic/group names, delete the topic and groups at the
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

/// Metadata TTL for the "pinned/stale" producer client: long enough that TTL
/// expiry cannot explain any recovery.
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
        // fail with a retryable metadata error; the in-send retry loop refreshes
        // metadata, but the retried request still carries the dispatch-time
        // topic id (finding F-3), so the first send() fails. The next send() on
        // the same producer dispatches with the refreshed topic id and succeeds.
        // If the producer ever self-heals inside the first send(), the Ok branch
        // handles that too.
        let mut first_send_failed = false;
        let mut new_expected = BTreeSet::new();
        for i in 0..2 {
            let record = ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("new-{i}")));
            let meta = match producer.send(record).await {
                Ok(meta) => meta,
                Err(error) => {
                    first_send_failed = true;
                    println!(
                        "  producer.send(new-{i}) with stale metadata failed after {PRODUCER_RETRIES} in-send attempt(s): \
                         {error:?}; retrying on the same producer"
                    );
                    assert!(
                        error.is_retryable(),
                        "stale-metadata produce failure must be retryable, got {error:?}"
                    );
                    let cached_after_failure = stale_client
                        .metadata()
                        .get_topic(&topic)
                        .await
                        .map(|t| t.topic_id);
                    println!(
                        "  topic id cached by the producer's client after the failed send: {cached_after_failure:?}"
                    );
                    assert_eq!(
                        cached_after_failure,
                        Some(new_topic_id),
                        "the failed send's retry loop must have refreshed metadata to the new topic id"
                    );
                    producer
                        .send(ProducerRecord::new(
                            topic.clone(),
                            bytes::Bytes::from(format!("new-{i}")),
                        ))
                        .await
                        .unwrap_or_else(|e| {
                            panic!("send after the metadata-refreshing failure still failed: {e}")
                        })
                }
            };
            assert_eq!(meta.topic, topic);
            assert!(
                meta.offset >= 0,
                "new-{i} was acknowledged with a negative offset {}",
                meta.offset
            );
            new_expected.insert((meta.partition, meta.offset));
        }
        // NOTE: no `flush()` here — each `send()` already awaited its delivery.
        // A failed `send` stays in the producer's failure memory, so the next
        // `flush()` barrier would (by design) report the already-handled error
        // again.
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
        println!(
            "  producer recovered (first_send_failed_with_stale_metadata={first_send_failed}); new records at {new_expected:?}"
        );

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

        println!(
            "  PASS producer delete/recreate recovery (first_send_failed_with_stale_metadata={first_send_failed})"
        );
    })
    .await;
}
