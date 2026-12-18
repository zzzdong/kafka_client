#![allow(dead_code)]
//! Shared infrastructure for Kafka integration tests.
//!
//! # Cluster management
//!
//! Each test function declares the cluster type it needs by calling
//! `compose::ensure()`:
//!
//! ```ignore
//! use common::compose;
//!
//! #[tokio::test]
//! async fn test_foo() {
//!     compose::ensure(&compose::clusters::SINGLE_NODE).await;
//!     // ...
//! }
//! ```
//!
//! If the environment variable for the cluster is already set (managed by
//! `run-all-tests.sh` or CI), compose operations are skipped and the running
//! cluster is used directly.
//!
//! # Resource isolation and cleanup
//!
//! Integration tests must be repeatable against a long-lived broker:
//!
//! * use [`unique`] (or [`TestContext::unique_topic`] /
//!   [`TestContext::unique_group`]) for every topic and consumer group name;
//! * track created resources in a [`TestContext`] and call [`TestContext::close`]
//!   (or [`TestContext::cleanup`]) at the end of the test.
//!
//! [`TestContext::cleanup`] deletes tracked topics and consumer groups with
//! retries so leftovers do not accumulate. Cleanup is best-effort and never
//! masks a test assertion failure; unique names keep failed-run leftovers from
//! colliding with later runs.
//!
//! # Hard timeouts
//!
//! Every wait helper has a hard deadline and panics with a diagnostic instead
//! of continuing optimistically. Use [`run_with_timeout`] around test bodies so
//! a hung broker or client cannot stall the test runner indefinitely.

pub mod compose;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::sleep;

use kafka_client::admin::NewTopic;
use kafka_client::{
    AutoOffsetReset, Client, Consumer, ConsumerConfig, ConsumerRecord, KafkaError, KafkaErrorCode,
    ProducerConfig, ProducerRecord, RecordMetadata,
};

/// Default hard timeout for a single integration test body.
pub const DEFAULT_TEST_TIMEOUT: Duration = Duration::from_secs(180);

static UNIQUE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Generate a process- and time-unique resource name.
///
/// Names are safe for Kafka topics and consumer groups and short enough for
/// the Kafka name-length limit. The atomic sequence disambiguates concurrent
/// calls within the same nanosecond.
pub fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = UNIQUE_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{}-{nanos}-{seq}", std::process::id())
}

/// Get the bootstrap addresses. Reads from environment variables, falling back
/// to defaults.
pub fn bootstrap_addrs() -> Vec<String> {
    let servers = std::env::var("KAFKA_BOOTSTRAP")
        .unwrap_or_else(|_| "127.0.0.1:29093,127.0.0.1:29095,127.0.0.1:29097".to_string());
    servers
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Get the bootstrap addresses as a single comma-separated string.
pub fn bootstrap_string() -> String {
    bootstrap_addrs().join(",")
}

pub fn cluster_size() -> usize {
    std::env::var("KAFKA_CLUSTER_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
}

/// Parse a Kafka version string such as `4.2.0` or `apache/kafka:4.2.0`.
fn parse_kafka_version(value: &str) -> Option<(u32, u32, u32)> {
    let value = value.rsplit('/').next().unwrap_or(value);
    let value = value.strip_prefix('v').unwrap_or(value);
    let mut parts = value.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts
        .next()
        .and_then(|part| part.split('-').next())
        .and_then(|part| part.parse().ok())
        .unwrap_or(0);
    Some((major, minor, patch))
}

/// Version of the broker under test, when known from `KAFKA_VERSION` or the
/// `KAFKA_IMAGE` tag. `None` means "assume a current broker" for local test
/// runs that manage the cluster manually.
pub fn kafka_version() -> Option<(u32, u32, u32)> {
    let raw = std::env::var("KAFKA_VERSION").ok().or_else(|| {
        std::env::var("KAFKA_IMAGE")
            .ok()
            .and_then(|image| image.rsplit(':').next().map(str::to_string))
    })?;
    parse_kafka_version(&raw)
}

/// Whether the broker under test is at least `required`.
///
/// Returns true when the version is unknown so local `cargo test` runs against
/// a manually managed current broker behave normally.
pub fn kafka_version_at_least(required: (u32, u32, u32)) -> bool {
    match kafka_version() {
        Some(version) => version >= required,
        None => true,
    }
}

pub async fn build_test_client() -> Client {
    Client::builder(bootstrap_addrs())
        .with_client_id("integration-test")
        .with_metadata_ttl(Duration::from_secs(10))
        .build()
        .await
        .expect("failed to build Client")
}

// ============================================================================
// Test context: unique resource tracking and cleanup
// ============================================================================

/// Per-test context owning a client plus the resources created by the test.
pub struct TestContext {
    client: Client,
    topics: Mutex<Vec<String>>,
    groups: Mutex<Vec<String>>,
}

impl TestContext {
    /// Build a standard test client and an empty resource context.
    pub async fn new() -> Self {
        Self::from_client(build_test_client().await)
    }

    /// Wrap an existing client (for example a TLS/SASL/Kerberos client).
    pub fn from_client(client: Client) -> Self {
        Self {
            client,
            topics: Mutex::new(Vec::new()),
            groups: Mutex::new(Vec::new()),
        }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Generate a unique topic name and track it for cleanup.
    pub fn unique_topic(&self, prefix: &str) -> String {
        let topic = unique(prefix);
        self.track_topic(&topic);
        topic
    }

    /// Track an already-created/explicitly-named topic for cleanup.
    pub fn track_topic(&self, topic: &str) -> String {
        let mut topics = self.topics.lock().expect("topic tracking mutex poisoned");
        if !topics.iter().any(|t| t == topic) {
            topics.push(topic.to_string());
        }
        topic.to_string()
    }

    /// Generate a unique topic name, create it, and wait for its leaders.
    pub async fn create_topic(&self, prefix: &str, partitions: i32) -> String {
        let topic = self.unique_topic(prefix);
        create_topic(&self.client, &topic, partitions).await;
        topic
    }

    /// Generate a unique consumer group name and track it for cleanup.
    pub fn unique_group(&self, prefix: &str) -> String {
        let group = unique(prefix);
        self.track_group(&group);
        group
    }

    /// Track an already-used consumer group name for cleanup.
    pub fn track_group(&self, group: &str) -> String {
        let mut groups = self.groups.lock().expect("group tracking mutex poisoned");
        if !groups.iter().any(|g| g == group) {
            groups.push(group.to_string());
        }
        group.to_string()
    }

    /// Delete all tracked topics and consumer groups (draining the lists).
    pub async fn cleanup(&self) {
        let topics: Vec<String> = self
            .topics
            .lock()
            .expect("topic tracking mutex poisoned")
            .drain(..)
            .collect();
        let groups: Vec<String> = self
            .groups
            .lock()
            .expect("group tracking mutex poisoned")
            .drain(..)
            .collect();
        cleanup_topics(&self.client, &topics).await;
        cleanup_groups(&self.client, &groups).await;
    }

    /// Clean up tracked resources and close the test client.
    pub async fn close(self) -> Result<(), KafkaError> {
        self.cleanup().await;
        self.client.close().await
    }
}

// ============================================================================
// Topic helpers
// ============================================================================

pub async fn create_topic(client: &Client, topic: &str, partitions: i32) {
    let replication_factor = if cluster_size() >= 3 { 3 } else { 1 };

    println!(
        "  Creating topic '{}' ({} partitions, rf={})...",
        topic, partitions, replication_factor
    );

    let result = client
        .admin()
        .create_topic(&NewTopic::new(topic, partitions, replication_factor as i16))
        .await
        .unwrap();

    if !result.is_success() && !result.already_exists() {
        panic!(
            "Create topic '{}' failed: error_code {} (message: {:?})",
            topic, result.error_code, result.error_message
        );
    }
    println!("  Topic '{}' created", topic);

    wait_for_topic_ready(client, topic, partitions).await;
}

/// Wait until every partition of `topic` reports an online leader.
///
/// Panics after 30 seconds instead of continuing optimistically.
pub async fn wait_for_topic_ready(client: &Client, topic: &str, partitions: i32) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client.refresh_metadata().await {
            Ok(()) => {
                if let Some(tm) = client.metadata().get_topic(topic).await {
                    let online = tm.partitions.iter().filter(|p| p.leader_id >= 0).count();
                    if online == partitions as usize {
                        println!("  Topic '{}' ready ({} online leader(s))", topic, online);
                        return;
                    }
                    println!("  Topic '{}': {}/{} leaders", topic, online, partitions);
                } else {
                    println!("  Topic '{}': not present in metadata yet", topic);
                }
            }
            Err(error) => {
                eprintln!("  Topic '{}': metadata refresh failed: {error}", topic);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "Timed out after 30s waiting for topic '{}' to have {} online leader(s)",
                topic, partitions
            );
        }
        sleep(Duration::from_secs(1)).await;
    }
}

/// Poll `condition` until it returns `Some(value)`.
///
/// The wait has a hard deadline: if the condition is not met within `timeout`
/// (or a single poll hangs past the deadline), this panics with `description`.
pub async fn wait_until<F, Fut, T>(
    description: &str,
    timeout: Duration,
    interval: Duration,
    mut condition: F,
) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            panic!("Timed out after {timeout:?} waiting for {description}");
        }
        match tokio::time::timeout(remaining, condition()).await {
            Ok(Some(value)) => return value,
            Ok(None) => {}
            Err(_) => panic!("Timed out after {timeout:?} waiting for {description}"),
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("Timed out after {timeout:?} waiting for {description}");
        }
        sleep(interval).await;
    }
}

/// Subscribe a consumer, retrying transient broker errors.
///
/// A freshly created topic can briefly reject the offset lookup inside
/// `subscribe()` with a retriable broker error (for example
/// `UNKNOWN_TOPIC_OR_PARTITION` / `NOT_LEADER_OR_FOLLOWER`) while the leader
/// finishes initializing. Retrying with a hard deadline keeps the tests stable
/// across broker versions without hiding non-retriable failures.
pub async fn subscribe_with_retry(consumer: &mut Consumer, topics: Vec<String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        match consumer.subscribe(topics.clone()).await {
            Ok(()) => return,
            Err(error) if error.is_retryable() && tokio::time::Instant::now() < deadline => {
                eprintln!("  subscribe transient error: {error}; retrying");
            }
            Err(error) => panic!("subscribe failed: {error}"),
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            panic!("subscribe did not succeed within 15s");
        }
        sleep(remaining.min(Duration::from_millis(250))).await;
    }
}

/// Wait for a consumer to receive at least one partition assignment.
pub async fn wait_for_assignment(
    consumer: &Consumer,
    timeout: Duration,
) -> HashMap<String, Vec<i32>> {
    wait_until(
        &format!("consumer group partition assignment within {timeout:?}"),
        timeout,
        Duration::from_millis(500),
        || async {
            match consumer.group().assignment().await {
                Ok(assignment) => {
                    let total: usize = assignment.values().map(|v| v.len()).sum();
                    (total > 0).then_some(assignment)
                }
                Err(error) => {
                    eprintln!("  waiting for group assignment: {error}");
                    None
                }
            }
        },
    )
    .await
}

/// Best-effort topic deletion with retries.
///
/// Treats `UNKNOWN_TOPIC_OR_PARTITION` as already deleted and logs warnings if
/// deletion still fails after the deadline; cleanup must not mask test results.
pub async fn cleanup_topics(client: &Client, topics: &[String]) {
    for topic in topics {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match client.admin().delete_topic(topic).await {
                Ok(result) if result.is_success() => {
                    println!("  cleanup: topic '{topic}' deleted");
                    break;
                }
                Ok(result)
                    if matches!(
                        result.error_code,
                        KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
                            | KafkaErrorCode::UNKNOWN_TOPIC_ID
                    ) =>
                {
                    println!("  cleanup: topic '{topic}' already gone");
                    break;
                }
                Ok(result) if tokio::time::Instant::now() < deadline => {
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
                Err(error) if tokio::time::Instant::now() < deadline => {
                    eprintln!("  cleanup: delete_topic({topic}) request failed: {error}; retrying");
                    sleep(Duration::from_millis(200)).await;
                }
                Err(error) => {
                    eprintln!("  cleanup: failed to delete topic '{topic}': {error}");
                    break;
                }
            }
        }
    }
}

/// Best-effort consumer-group deletion with retries.
///
/// Treats `GROUP_ID_NOT_FOUND` as already deleted and logs warnings if deletion
/// still fails after the deadline.
pub async fn cleanup_groups(client: &Client, groups: &[String]) {
    for group in groups {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            match client.admin().delete_group(group).await {
                Ok(()) => {
                    println!("  cleanup: group '{group}' deleted");
                    break;
                }
                Err(KafkaError::GroupError {
                    error: KafkaErrorCode::GROUP_ID_NOT_FOUND,
                    ..
                }) => {
                    println!("  cleanup: group '{group}' already gone");
                    break;
                }
                Err(error) if tokio::time::Instant::now() < deadline => {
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

/// Best-effort cleanup for a single topic and its consumer groups.
pub async fn cleanup_topic_and_groups(client: &Client, topic: &str, groups: &[&str]) {
    cleanup_topics(client, &[topic.to_string()]).await;
    let groups: Vec<String> = groups.iter().map(|g| (*g).to_string()).collect();
    cleanup_groups(client, &groups).await;
}

/// Delete `topic` and wait until it no longer appears in the topic listing.
///
/// Unlike the best-effort cleanup helpers this panics if deletion cannot be
/// confirmed; tests that delete/recreate a topic use it as a synchronization
/// point.
pub async fn delete_topic_and_wait(client: &Client, topic: &str) {
    let admin = client.admin();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        match admin.delete_topic(topic).await {
            Ok(result) if result.is_success() => break,
            Ok(result) if result.error_code == KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION => {
                println!("  delete_topic({topic}): topic already gone");
                break;
            }
            Ok(result) if tokio::time::Instant::now() < deadline => {
                eprintln!(
                    "  delete_topic({topic}) returned {} ({:?}); retrying",
                    result.error_code, result.error_message
                );
            }
            Ok(result) => panic!(
                "delete_topic({topic}) failed: {} ({:?})",
                result.error_code, result.error_message
            ),
            Err(error) if tokio::time::Instant::now() < deadline => {
                eprintln!("  delete_topic({topic}) request failed: {error}; retrying");
            }
            Err(error) => panic!("delete_topic({topic}) request failed: {error}"),
        }
        sleep(Duration::from_millis(200)).await;
    }

    let listed_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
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
            tokio::time::Instant::now() < listed_deadline,
            "topic '{topic}' is still listed 15s after delete_topic succeeded"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

/// Create `topic` again, retrying while the broker finishes an asynchronous
/// delete or metadata propagation, then wait for its leaders.
pub async fn create_topic_retry(client: &Client, topic: &str, partitions: i32) {
    let rf = if cluster_size() >= 3 { 3 } else { 1 };
    let admin = client.admin();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        match admin
            .create_topic(&NewTopic::new(topic, partitions, rf as i16))
            .await
        {
            Ok(result) if result.is_success() || result.already_exists() => break,
            Ok(result) if tokio::time::Instant::now() < deadline => {
                eprintln!(
                    "  create_topic({topic}) returned {} ({:?}); retrying",
                    result.error_code, result.error_message
                );
            }
            Ok(result) => panic!(
                "create_topic({topic}) failed: {} ({:?})",
                result.error_code, result.error_message
            ),
            Err(error) if tokio::time::Instant::now() < deadline => {
                eprintln!("  create_topic({topic}) request failed: {error}; retrying");
            }
            Err(error) => panic!("create_topic({topic}) request failed: {error}"),
        }
        sleep(Duration::from_millis(250)).await;
    }
    wait_for_topic_ready(client, topic, partitions).await;
}

// ============================================================================
// Producer/Consumer helpers
// ============================================================================

pub fn default_producer_config() -> ProducerConfig {
    ProducerConfig::new()
        .with_timeout(10000)
        .with_retries(5)
        .with_linger(50)
}

pub fn consumer_config(group_id: &str, reset: AutoOffsetReset) -> ConsumerConfig {
    ConsumerConfig::new()
        .with_group_id(group_id)
        .with_auto_commit_interval(Duration::from_secs(1))
        .with_auto_offset_reset(reset)
        .with_min_bytes(0)
        .with_max_bytes(1048576)
        .with_max_wait(Duration::from_secs(5))
}

pub async fn produce_messages(client: &Client, topic: &str, count: i32) -> Vec<RecordMetadata> {
    let config = ProducerConfig::new()
        .with_timeout(15000)
        .with_retries(10)
        .with_linger(1); // minimum positive linger (interval requires > 0)

    let producer = client
        .producer(config)
        .await
        .expect("failed to create producer");

    let mut metadatas = Vec::with_capacity(count as usize);
    for i in 0..count {
        let record = ProducerRecord::new(topic, bytes::Bytes::from(format!("msg-{}", i)));
        // Library handles retries internally via send_single
        let meta = producer
            .send(record)
            .await
            .unwrap_or_else(|e| panic!("Failed to produce msg-{i}: {e}"));
        metadatas.push(meta);
    }
    producer.flush().await.unwrap();
    drop(producer);
    println!("  Produced {} messages to '{}'", count, topic);
    metadatas
}

pub async fn produce_messages_with_keys(
    client: &Client,
    topic: &str,
    count: i32,
    key_count: i32,
) -> Vec<RecordMetadata> {
    let config = ProducerConfig::new()
        .with_timeout(15000)
        .with_retries(10)
        .with_linger(1);
    let producer = client
        .producer(config)
        .await
        .expect("failed to create producer");
    let mut metadatas = Vec::with_capacity(count as usize);
    for i in 0..count {
        let key = bytes::Bytes::from(format!("key-{}", i % key_count));
        let record =
            ProducerRecord::new(topic, bytes::Bytes::from(format!("val-{}", i))).with_key(key);
        // Library handles retries internally via send_single
        let meta = producer
            .send(record)
            .await
            .unwrap_or_else(|e| panic!("Failed to produce keyed msg-{i}: {e}"));
        metadatas.push(meta);
    }
    producer.flush().await.unwrap();
    drop(producer);
    println!("  Produced {} keyed messages to '{}'", count, topic);
    metadatas
}

pub async fn consume_all(
    client: &Client,
    group_id: &str,
    topic: &str,
    expected_count: i32,
) -> Vec<ConsumerRecord> {
    consume_all_timeout(
        client,
        group_id,
        topic,
        expected_count,
        Duration::from_secs(30),
    )
    .await
}

pub async fn consume_all_timeout(
    client: &Client,
    group_id: &str,
    topic: &str,
    expected_count: i32,
    timeout: Duration,
) -> Vec<ConsumerRecord> {
    let mut consumer = client
        .consumer(consumer_config(group_id, AutoOffsetReset::Earliest))
        .expect("failed to create consumer");
    subscribe_with_retry(&mut consumer, vec![topic.to_string()]).await;

    // No assignment wait loop — consumer auto-joins on first poll().
    let mut all = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while all.len() < expected_count as usize && tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let poll_timeout = remaining.min(Duration::from_millis(3000));
        let records = consumer.poll_timeout(poll_timeout).await.unwrap();
        all.extend(records);
    }
    println!(
        "  Consumed {} messages from '{}' (expected {})",
        all.len(),
        topic,
        expected_count
    );
    assert!(
        all.len() as i32 >= expected_count,
        "Consumer '{}' got only {} messages from '{}' within {timeout:?}, expected at least {}",
        group_id,
        all.len(),
        topic,
        expected_count
    );
    drop(consumer);
    all
}

// ============================================================================
// Cluster helpers
// ============================================================================

pub async fn assert_cluster_size(client: &Client, expected: usize) {
    client.refresh_metadata().await.unwrap();
    let brokers = client.metadata().get_all_brokers().await;
    let actual = brokers.len();
    println!(
        "  Cluster metadata reports {} brokers (expected >= {})",
        actual, expected
    );
    assert!(
        actual >= expected,
        "Expected at least {} brokers, got {}",
        expected,
        actual
    );
}

pub async fn partition_leader_distribution(
    client: &Client,
    topic: &str,
) -> std::collections::HashMap<i32, Vec<i32>> {
    client.refresh_metadata().await.unwrap();
    let mut dist: std::collections::HashMap<i32, Vec<i32>> = std::collections::HashMap::new();
    if let Some(tm) = client.metadata().get_topic(topic).await {
        for p in &tm.partitions {
            dist.entry(p.leader_id).or_default().push(p.partition_index);
        }
    }
    dist
}

pub async fn wait_for_new_leader(
    client: &Client,
    topic: &str,
    partition: i32,
    old_leader: i32,
    max_secs: u64,
) -> Option<i32> {
    for _ in 0..max_secs {
        client.refresh_metadata().await.unwrap();
        if let Some(tm) = client.metadata().get_topic(topic).await
            && let Some(p) = tm
                .partitions
                .iter()
                .find(|p| p.partition_index == partition)
            && p.leader_id != old_leader
            && p.leader_id >= 0
        {
            println!(
                "  Partition {}/{} leader changed: {} -> {}",
                topic, partition, old_leader, p.leader_id
            );
            return Some(p.leader_id);
        }
        sleep(Duration::from_secs(1)).await;
    }
    None
}

/// Run a test body with a 180-second hard timeout.
///
/// Without this wrapper a hanging test will stall the test runner
/// indefinitely (cargo test only prints a warning after 60s).
///
/// # Usage
///
/// ```ignore
/// #[tokio::test]
/// async fn test_foo() {
///     common::run_with_timeout(async {
///         // ... test body ...
///     }).await;
/// }
/// ```
pub async fn run_with_timeout<F, T>(f: F) -> T
where
    F: Future<Output = T>,
{
    tokio::time::timeout(DEFAULT_TEST_TIMEOUT, f)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Test timed out after {:?} — check Docker cluster and Kafka connectivity",
                DEFAULT_TEST_TIMEOUT
            )
        })
}
