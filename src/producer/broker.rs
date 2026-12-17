//! Per-broker request construction, in-flight accounting and I/O execution.
//!
//! # Request aggregation
//!
//! The producer actor groups all ready partition chunks that share a leader
//! broker into **one** `ProduceRequest` containing multiple topic-partitions
//! ([`build_produce_request`]) instead of one request per partition. Each
//! partition's batch still respects
//! [`max_batch_bytes`](super::ProducerConfig::max_batch_bytes).
//!
//! # In-flight limits
//!
//! [`BrokerInflight`] gives every broker its own semaphore of
//! [`max_in_flight_requests`](super::ProducerConfig::max_in_flight_requests)
//! permits. The actor holds a permit for each aggregated request and
//! `send_direct` tasks acquire one directly, so a slow broker only queues work
//! for itself. Partitions are additionally serialized by the actor, which
//! keeps record order and idempotent sequence numbers correct even when a
//! broker accepts multiple requests concurrently.
//!
//! # Failure classification and sequence safety
//!
//! A failure is classified as [`FailureClass::NotAccepted`] only when the
//! broker definitely did not append the batch (local build/leader failure,
//! explicit broker rejection such as `MESSAGE_TOO_LARGE`/`INVALID_RECORD`,
//! `DUPLICATE_SEQUENCE_NUMBER` on a retry of the same pending chunk is the
//! only duplicate that counts as success). Only those failures may roll the
//! partition sequence back to the chunk's base sequence.
//!
//! Timeouts, connection loss, retry exhaustion and other ambiguous failures
//! may have been accepted by the broker: the sequence is never reused. Instead
//! the identity is marked for re-initialization (a fresh PID/epoch before the
//! next send) and, for transactional producers, the transaction becomes fatal
//! and must be aborted. Identity errors (`UNKNOWN_PRODUCER_ID`,
//! `PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH`, `OUT_OF_ORDER_SEQUENCE_NUMBER`)
//! follow the same policy.
//!
//! `MESSAGE_TOO_LARGE` splits a batch into a serial tree: the left half is
//! sent first (with retries), and the right half is sent only if the left half
//! was fully delivered. If the left half fails, the right half is never sent
//! and both halves fail. Sequence watermarks follow the accepted prefix:
//! left-failed rolls back to the subtree base, left-ok/right-failed lands on
//! `base + left_len`.
//!
//! # Deadlines
//!
//! Aggregated requests use the **maximum** per-partition deadline so one
//! nearly-expired partition cannot cancel a request carrying fresh partitions.
//! After the response, each partition is judged against its own deadline.
//! Retries and metadata refreshes are bounded by the chunk deadline measured
//! from enqueue time.
//!
//! # Retries and stale metadata
//!
//! [`ProducerConfig::retries`] counts retries **after** the initial send
//! attempt: the aggregated per-broker request is the initial attempt, so a
//! failed partition gets at most `retries` further attempts in the
//! per-partition retry tree (`retries = 0` means no retry). A
//! `MESSAGE_TOO_LARGE` split starts fresh chunks, each with its own initial
//! attempt plus `retries` retries.
//!
//! When a retryable failure indicates stale metadata (`PartitionNotFound` /
//! `TopicNotFound` or a broker code in
//! [`KafkaError::broker_code_needs_metadata_refresh`], such as
//! `UNKNOWN_TOPIC_ID` after a topic delete/recreate, `NOT_LEADER_OR_FOLLOWER`
//! or `LEADER_NOT_AVAILABLE`), the retry tree forces one deadline-bounded
//! metadata refresh before the next attempt; the next attempt re-resolves the
//! topic id from current metadata and the leader from the refreshed cache. A
//! failed or timed-out refresh never replaces the original produce error. The
//! retry tree only refreshes before an attempt that will actually follow (not
//! after the last allowed attempt or once the deadline has expired); the
//! aggregated first-round refresh is best-effort even when `retries = 0`, so
//! the next send can route with fresh metadata.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout_at};
use tracing::debug;
use uuid::Uuid;

use crate::cluster::ClusterClient;
use crate::error::{KafkaError, Result, UNKNOWN_SERVER_ERROR};
use crate::protocol::{
    PartitionProduceData, ProduceRequest, ProduceResponse, Record, RecordBatch, TopicProduceData,
};
use kafka_client_protocol::KafkaErrorCode;
use kafka_client_protocol_core::record_batch::attributes;

use super::accumulator::{PartitionChunk, PartitionKey, split_chunk};
use super::config::ProducerConfig;
use super::retry::{
    delivery_deadline, fresh_chunk_attempts, now_millis, remaining_until, retry_delay,
};
use super::txn::{
    ProducerIdentity, SequenceNumbers, SharedProducer, is_identity_error_code, lock_shared,
    mark_txn_failed, record_identity_failure, rollback_sequence_if_generation,
};
use super::{ProducerRecord, RecordMetadata};

/// Maximum number of background metadata lookups before a partition chunk is
/// declared unroutable.
pub(crate) const MAX_LEADER_LOOKUP_ATTEMPTS: u32 = 5;

// ===========================================================================
// Record batch / ProduceRequest construction
// ===========================================================================

/// A partition chunk with its reserved sequence range and identity
/// generation.
///
/// The chunk is moved through the retry/split tree; the fields describe the
/// identity it was reserved under so a stale chunk can never touch a newer
/// identity's sequence state.
pub(crate) struct ChunkTask {
    pub(crate) chunk: PartitionChunk,
    /// Base sequence reserved for this chunk (0 when not idempotent).
    pub(crate) base_sequence: i32,
    /// Identity generation at reservation time.
    pub(crate) generation: u64,
    /// Whether `base_sequence` was actually reserved from the shared tracker.
    pub(crate) sequence_reserved: bool,
    /// Whether this chunk belongs to an open transaction.
    pub(crate) transactional: bool,
    /// Whether an earlier attempt of this chunk may have been accepted by the
    /// broker (used to decide whether `DUPLICATE_SEQUENCE_NUMBER` acknowledges
    /// this chunk's earlier attempt).
    pub(crate) maybe_accepted: bool,
}

impl ChunkTask {
    pub(crate) fn key(&self) -> PartitionKey {
        self.chunk.key()
    }
}

/// The wire payload of one partition entry in a ProduceRequest.
pub(crate) struct PartitionPayload {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) records: Vec<ProducerRecord>,
    pub(crate) base_sequence: i32,
}

impl PartitionPayload {
    pub(crate) fn from_chunk(chunk: &PartitionChunk, base_sequence: i32) -> Self {
        Self {
            topic: chunk.topic.clone(),
            partition: chunk.partition,
            records: chunk.wire_records(),
            base_sequence,
        }
    }
}

/// Build a record batch for one partition, applying compression, idempotent
/// identity fields and the transactional attribute as configured.
pub(crate) fn build_record_batch(
    records: &[ProducerRecord],
    config: &ProducerConfig,
    base_sequence: i32,
    identity: &ProducerIdentity,
) -> Result<RecordBatch> {
    if records.is_empty() {
        return Err(KafkaError::InvalidConfiguration("Empty batch".to_string()));
    }
    let mut batch = RecordBatch::new(0).with_compression(config.compression);
    let timestamps: Vec<i64> = records.iter().map(record_timestamp).collect();
    batch.first_timestamp = *timestamps.iter().min().unwrap_or(&0);
    batch.max_timestamp = *timestamps.iter().max().unwrap_or(&0);

    for (idx, (record, timestamp)) in records.iter().zip(timestamps).enumerate() {
        // Extreme user timestamps (e.g. i64::MIN next to i64::MAX) would
        // overflow the `timestamp - first_timestamp` delta in debug builds
        // and panic the actor; saturate instead.
        let timestamp_delta = timestamp
            .checked_sub(batch.first_timestamp)
            .unwrap_or_else(|| timestamp.saturating_sub(batch.first_timestamp));
        // `Record::new` leaves `value = None`, which the protocol encoder writes
        // as length `-1` (a null value / tombstone). Only call `with_value` when
        // the producer record actually carries a value, so a tombstone stays
        // null on the wire instead of turning into a zero-length value.
        let mut rec = Record::new(idx as i32, timestamp_delta);
        if let Some(value) = &record.value {
            rec = rec.with_value(value.clone());
        }
        if let Some(ref key) = record.key {
            rec = rec.with_key(key.clone());
        }
        for header in &record.headers {
            rec = rec.with_header(header.key.clone(), header.value.clone());
        }
        batch.add_record(rec);
    }

    if identity.idempotent {
        batch.producer_id = identity.producer_id;
        batch.producer_epoch = identity.producer_epoch;
        batch.base_sequence = base_sequence;
    }
    if identity.transactional {
        // Kafka identifies transactional batches by this attribute bit.
        // Without it the broker appends the data as a normal batch: it is not
        // registered in the transaction index, so abort/commit have no effect
        // on it.
        batch.attributes |= attributes::TRANSACTIONAL;
    }
    Ok(batch)
}

/// Timestamp used for a produced record: explicit timestamp, else now.
fn record_timestamp(record: &ProducerRecord) -> i64 {
    record.timestamp.unwrap_or_else(now_millis)
}

/// Build one ProduceRequest containing every payload (possibly across topics
/// and partitions). This is the per-broker aggregation point: the caller groups
/// chunks by leader and this function turns them into a single request.
pub(crate) fn build_produce_request(
    config: &ProducerConfig,
    identity: &ProducerIdentity,
    transactional_id: Option<&str>,
    topic_ids: &HashMap<String, Uuid>,
    payloads: &[PartitionPayload],
) -> Result<ProduceRequest> {
    let mut topics: BTreeMap<String, Vec<PartitionProduceData>> = BTreeMap::new();
    for payload in payloads {
        let batch = build_record_batch(&payload.records, config, payload.base_sequence, identity)?;
        topics
            .entry(payload.topic.clone())
            .or_default()
            .push(PartitionProduceData {
                index: payload.partition,
                records: Some(batch),
            });
    }

    let topic_data = topics
        .into_iter()
        .map(|(name, partition_data)| {
            let topic_id = topic_ids.get(&name).copied().unwrap_or_else(Uuid::nil);
            TopicProduceData {
                name,
                topic_id,
                partition_data,
            }
        })
        .collect();

    Ok(ProduceRequest {
        transactional_id: transactional_id.map(str::to_string),
        // Idempotent/transactional producers require acks=-1.
        acks: if identity.idempotent { -1 } else { config.acks },
        timeout_ms: config.timeout_ms,
        topic_data,
    })
}

/// One partition's entry in a ProduceResponse.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PartitionResult {
    pub(crate) error_code: i16,
    pub(crate) base_offset: i64,
    pub(crate) timestamp: i64,
}

/// Extract per-partition results from a ProduceResponse.
///
/// Handles both the legacy `name` keying (v0-12) and the topic-id keying used
/// by newer flexible versions (v13+), where the name is empty.
pub(crate) fn parse_partition_results(
    response: &ProduceResponse,
    topic_ids: &HashMap<String, Uuid>,
) -> HashMap<PartitionKey, PartitionResult> {
    let name_by_id: HashMap<Uuid, &str> = topic_ids
        .iter()
        .map(|(name, id)| (*id, name.as_str()))
        .collect();
    let mut results = HashMap::new();
    for topic in &response.responses {
        let name = if !topic.name.is_empty() {
            Some(topic.name.clone())
        } else {
            name_by_id.get(&topic.topic_id).map(|name| name.to_string())
        };
        let Some(name) = name else {
            continue;
        };
        for partition in &topic.partition_responses {
            results.insert(
                (name.clone(), partition.index),
                PartitionResult {
                    error_code: partition.error_code,
                    base_offset: partition.base_offset,
                    timestamp: partition.log_append_time_ms,
                },
            );
        }
    }
    results
}

/// Base metadata for a successfully produced chunk.
fn success_metadata(chunk: &PartitionChunk, base_offset: i64, timestamp: i64) -> RecordMetadata {
    RecordMetadata {
        topic: chunk.topic.clone(),
        partition: chunk.partition,
        offset: base_offset,
        timestamp,
    }
}

/// Metadata for an `acks=0` chunk (no broker offset is returned).
fn acks_zero_metadata(chunk: &PartitionChunk) -> RecordMetadata {
    RecordMetadata {
        topic: chunk.topic.clone(),
        partition: chunk.partition,
        offset: -1,
        timestamp: chunk
            .entries
            .first()
            .and_then(|pending| pending.record.timestamp)
            .unwrap_or_else(now_millis),
    }
}

// ===========================================================================
// In-flight accounting
// ===========================================================================

/// Per-broker in-flight semaphores.
///
/// Each broker gets its own [`Semaphore`], so a slow broker can only exhaust
/// its own permits. The actor holds one permit per aggregated request; direct
/// sends acquire a permit themselves.
pub(crate) struct BrokerInflight {
    max_per_broker: usize,
    semaphores: Mutex<HashMap<SocketAddr, Arc<tokio::sync::Semaphore>>>,
}

impl BrokerInflight {
    pub(crate) fn new(max_per_broker: usize) -> Self {
        Self {
            max_per_broker: max_per_broker.max(1),
            semaphores: Mutex::new(HashMap::new()),
        }
    }

    /// Semaphore for a broker, created on first use.
    pub(crate) fn semaphore(&self, broker: SocketAddr) -> Arc<tokio::sync::Semaphore> {
        let mut semaphores = self
            .semaphores
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(
            semaphores
                .entry(broker)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(self.max_per_broker))),
        )
    }

    /// Non-blocking acquire for the dispatcher.
    pub(crate) fn try_acquire(
        &self,
        broker: SocketAddr,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.semaphore(broker).try_acquire_owned().ok()
    }

    /// Blocking acquire for `send_direct`.
    pub(crate) async fn acquire(
        &self,
        broker: SocketAddr,
        deadline: Instant,
    ) -> Result<tokio::sync::OwnedSemaphorePermit> {
        let semaphore = self.semaphore(broker);
        match timeout_at(deadline, semaphore.acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(KafkaError::ConnectionClosed),
            Err(_) => Err(KafkaError::RequestTimeout),
        }
    }

    /// Available permits for a broker (diagnostics/tests).
    #[cfg(test)]
    pub(crate) fn available(&self, broker: SocketAddr) -> usize {
        self.semaphore(broker).available_permits()
    }

    #[cfg(test)]
    pub(crate) fn max_per_broker(&self) -> usize {
        self.max_per_broker
    }
}

// ===========================================================================
// Completion messages
// ===========================================================================

/// A failed chunk reported back to the actor, tagged with the highest
/// submission sequence it contained (for flush error attribution).
pub(crate) struct FailedChunk {
    pub(crate) max_seq: u64,
    pub(crate) error: KafkaError,
}

/// Outcome reported by a background I/O task back to the producer actor.
pub(crate) enum Completion {
    /// An aggregated per-broker request finished (every record resolved).
    Batch {
        broker: SocketAddr,
        partitions: Vec<PartitionKey>,
        resolved: usize,
        errors: Vec<FailedChunk>,
    },
    /// A `send_direct` request finished.
    Direct {
        partition: PartitionKey,
        resolved: usize,
        errors: Vec<FailedChunk>,
    },
    /// A background metadata refresh finished.
    MetadataRefreshed { attempt: u32 },
}

/// Group ready `(partition, leader)` pairs by broker, preserving a
/// deterministic partition order inside each group.
///
/// Each returned group is dispatched as exactly one aggregated
/// `ProduceRequest` (subject to the broker's in-flight limit), so all
/// partitions of a broker in this batch share one request.
pub(crate) fn group_by_broker(
    dispatchable: Vec<(PartitionKey, SocketAddr)>,
) -> BTreeMap<SocketAddr, Vec<PartitionKey>> {
    let mut by_broker: BTreeMap<SocketAddr, Vec<PartitionKey>> = BTreeMap::new();
    for (key, broker) in dispatchable {
        by_broker.entry(broker).or_default().push(key);
    }
    by_broker
}

// ===========================================================================
// Failure classification
// ===========================================================================

/// How a chunk failure affects the idempotent sequence state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureClass {
    /// The broker definitely did not accept the batch; rolling the sequence
    /// back to the chunk's base is safe.
    NotAccepted,
    /// The broker may have accepted the batch; the sequence must not be
    /// reused. Re-initialize the identity (and fail the transaction).
    Ambiguous,
    /// The producer identity/sequence state is broken; same re-init/fatal
    /// treatment, never keep using the old PID.
    IdentityBroken,
}

/// Classification of a broker error code for a partition result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorDisposition {
    /// `DUPLICATE_SEQUENCE_NUMBER` acknowledging a retry of this same pending
    /// chunk.
    Duplicate,
    /// Explicit rejection; the batch was not appended.
    Rejected { message_too_large: bool },
    /// Identity/sequence state is broken.
    IdentityBroken,
    /// Transient broker error; retry within the deadline.
    Retryable,
}

/// Classify a non-zero ProduceResponse error code.
///
/// `maybe_accepted` is true only when an earlier attempt of the *same* chunk
/// may have been accepted by the broker. `DUPLICATE_SEQUENCE_NUMBER` is a
/// success only in that case; on a first attempt it means the broker's state
/// disagrees with ours and the identity must be reset.
pub(crate) fn classify_broker_error(
    code: KafkaErrorCode,
    maybe_accepted: bool,
) -> ErrorDisposition {
    if code == KafkaErrorCode::DUPLICATE_SEQUENCE_NUMBER {
        return if maybe_accepted {
            ErrorDisposition::Duplicate
        } else {
            ErrorDisposition::IdentityBroken
        };
    }
    if is_identity_error_code(code) {
        return ErrorDisposition::IdentityBroken;
    }
    if code == KafkaErrorCode::MESSAGE_TOO_LARGE {
        return ErrorDisposition::Rejected {
            message_too_large: true,
        };
    }
    // Central broker-code retry policy: protocol-retriable codes, unknown
    // server error (-1) and rebalance-in-progress. Exhaustion is treated as
    // ambiguous by the caller.
    if KafkaError::broker_code_is_retryable(code) {
        return ErrorDisposition::Retryable;
    }
    ErrorDisposition::Rejected {
        message_too_large: false,
    }
}

/// Outcome of one request/response attempt for one partition chunk.
#[derive(Debug)]
pub(crate) enum AttemptOutcome {
    /// Batch appended at `offset`.
    Delivered { offset: i64, timestamp: i64 },
    /// `DUPLICATE_SEQUENCE_NUMBER` acknowledging a retried pending chunk
    /// (offset unknown; keep the `-1` sentinel).
    Duplicate { timestamp: i64 },
    /// Broker explicitly rejected the whole batch (not appended).
    Rejected {
        error: KafkaError,
        message_too_large: bool,
    },
    /// Identity/sequence state is broken.
    IdentityBroken(KafkaError),
    /// Transient failure; `maybe_accepted` tells whether this attempt may have
    /// been appended before failing.
    Retryable {
        error: KafkaError,
        maybe_accepted: bool,
    },
    /// Non-retryable failure with uncertain broker outcome.
    Ambiguous(KafkaError),
}

/// Apply a failure classification to the shared identity/sequence state.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_failure(
    shared: &SharedProducer,
    sequences: &SequenceNumbers,
    key: &PartitionKey,
    base_sequence: i32,
    generation: u64,
    sequence_reserved: bool,
    transactional: bool,
    error: &KafkaError,
    class: FailureClass,
) {
    match class {
        FailureClass::NotAccepted => {
            if sequence_reserved {
                rollback_sequence_if_generation(shared, sequences, key, base_sequence, generation);
            }
            if transactional {
                // A failed record dooms the transaction even when the batch
                // was definitely rejected: commit must never commit a partial
                // transaction.
                mark_txn_failed(shared, error);
            }
        }
        FailureClass::Ambiguous | FailureClass::IdentityBroken => {
            record_identity_failure(shared, sequences, generation, error);
        }
    }
}

/// A chunk failure candidate: the error and how it should affect sequences.
fn finish_chunk_failure(
    shared: &SharedProducer,
    sequences: &SequenceNumbers,
    task: ChunkTask,
    error: KafkaError,
    class: FailureClass,
) -> ChunkOutcome {
    let key = task.chunk.key();
    apply_failure(
        shared,
        sequences,
        &key,
        task.base_sequence,
        task.generation,
        task.sequence_reserved,
        task.transactional,
        &error,
        class,
    );
    let count = task.chunk.len();
    let max_seq = task.chunk.max_enqueue_seq();
    task.chunk.fail(&error);
    ChunkOutcome {
        resolved: count,
        errors: vec![FailedChunk { error, max_seq }],
    }
}

/// Result of delivering one chunk subtree.
pub(crate) struct ChunkOutcome {
    /// Total records resolved (delivered + failed) in this subtree.
    pub(crate) resolved: usize,
    /// Failures, each tagged with the highest submission sequence it covers.
    pub(crate) errors: Vec<FailedChunk>,
}

// ===========================================================================
// Metadata help
// ===========================================================================

/// Whether a produce failure indicates stale metadata. Producer-specific
/// supplement on top of the central classification: the code set lives in
/// [`KafkaError::broker_code_needs_metadata_refresh`], and metadata misses
/// (`TopicNotFound`/`PartitionNotFound`) always count.
fn is_leader_error(error: &KafkaError) -> bool {
    match error {
        KafkaError::ProduceError(code) => KafkaError::broker_code_needs_metadata_refresh(*code),
        KafkaError::PartitionNotFound(_, _) | KafkaError::TopicNotFound(_) => true,
        _ => false,
    }
}

/// Whether a retryable failure means the cached metadata may be stale, so the
/// retry tree should force a metadata refresh before the next attempt.
///
/// * Metadata misses ([`KafkaError::PartitionNotFound`] /
///   [`KafkaError::TopicNotFound`]) and broker codes in
///   [`KafkaError::broker_code_needs_metadata_refresh`] (for example
///   `UNKNOWN_TOPIC_ID`, `INCONSISTENT_TOPIC_ID`, `NOT_LEADER_OR_FOLLOWER`,
///   `LEADER_NOT_AVAILABLE`, `UNKNOWN_TOPIC_OR_PARTITION`) need fresh
///   metadata to re-resolve the topic id and partition leader.
/// * `UNKNOWN_SERVER_ERROR` (`-1`) is transient during leader movement and is
///   refreshed best-effort as well.
/// * Retryable transport/connection/protocol failures refresh best-effort: the
///   cached leader may be unreachable or have been replaced.
/// * Other retryable broker codes (`REBALANCE_IN_PROGRESS`, ...) are retried
///   without a metadata refresh.
pub(crate) fn needs_metadata_refresh_before_retry(error: &KafkaError) -> bool {
    match error {
        KafkaError::PartitionNotFound(_, _) | KafkaError::TopicNotFound(_) => true,
        KafkaError::ProduceError(code) => {
            KafkaError::broker_code_needs_metadata_refresh(*code) || *code == UNKNOWN_SERVER_ERROR
        }
        _ => error.is_retryable(),
    }
}

/// Resolve a partition leader, refreshing metadata (bounded by `deadline`).
pub(crate) async fn resolve_leader(
    cluster: &Arc<ClusterClient>,
    topic: &str,
    partition: i32,
    deadline: Instant,
) -> Result<SocketAddr> {
    if cluster.metadata().is_expired().await {
        let _ = timeout_at(deadline, cluster.refresh_metadata()).await;
    }
    let mut attempt = 0u32;
    loop {
        if let Some(addr) = cluster
            .metadata()
            .get_partition_leader(topic, partition)
            .await
        {
            return Ok(addr);
        }
        if remaining_until(deadline).is_none() {
            return Err(KafkaError::RequestTimeout);
        }
        let _ = timeout_at(deadline, cluster.refresh_metadata()).await;
        attempt += 1;
        if let Some(remaining) = remaining_until(deadline) {
            tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
        } else {
            return Err(KafkaError::RequestTimeout);
        }
    }
}

/// Spawn a background metadata refresh; the actor re-runs leader discovery
/// when the completion arrives. Bounded by `deadline`.
pub(crate) fn spawn_metadata_refresh(
    cluster: Arc<ClusterClient>,
    attempt: u32,
    deadline: Instant,
    completion_tx: mpsc::UnboundedSender<Completion>,
) {
    tokio::spawn(async move {
        if attempt > 0
            && let Some(remaining) = remaining_until(deadline)
        {
            let delay = retry_delay(attempt - 1).min(remaining);
            tokio::time::sleep(delay).await;
        }
        let result = timeout_at(deadline, cluster.refresh_metadata()).await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => debug!(
                "Background metadata refresh failed (attempt {}): {}",
                attempt, e
            ),
            Err(_) => debug!(
                "Background metadata refresh timed out (attempt {})",
                attempt
            ),
        }
        let _ = completion_tx.send(Completion::MetadataRefreshed { attempt });
    });
}

// ===========================================================================
// Chunk transport abstraction (testable retry/split tree)
// ===========================================================================

/// One send attempt of a chunk for a single partition.
///
/// The production implementation ([`KafkaChunkTransport`]) performs one
/// `ProduceRequest` round-trip (with the current identity snapshot); unit
/// tests substitute a scripted mock to exercise retry/duplicate/split/rollback
/// behaviour without a broker.
pub(crate) trait ChunkTransport {
    fn send_attempt<'a>(
        &'a self,
        chunk: &'a PartitionChunk,
        base_sequence: i32,
        identity: &'a ProducerIdentity,
        maybe_accepted: bool,
    ) -> Pin<Box<dyn Future<Output = AttemptOutcome> + Send + 'a>>;

    /// Best-effort metadata refresh before the next retry attempt, bounded by
    /// `deadline`.
    ///
    /// The retry tree calls this only when the last retryable failure
    /// indicates stale metadata (see
    /// [`needs_metadata_refresh_before_retry`]) and another attempt will
    /// follow. The next [`send_attempt`](Self::send_attempt) must re-resolve
    /// the topic id and leader from the refreshed metadata. Implementations
    /// log refresh failures/timeouts; the retry tree keeps the original
    /// produce error and respects the chunk deadline either way. The default
    /// implementation is a no-op for tests that do not exercise refresh
    /// behaviour.
    fn refresh_metadata<'a>(
        &'a self,
        _deadline: Instant,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
}

/// Real transport: one single-partition ProduceRequest attempt with the
/// current identity snapshot, bounded by the chunk's enqueue-anchored
/// deadline. Every attempt re-resolves the topic id from the current metadata
/// cache so a retry after a metadata refresh carries a recreated topic's new
/// id; retryable failures are returned to the retry tree, which refreshes
/// metadata (bounded by the chunk deadline) when the failure indicates stale
/// metadata and re-resolves the leader before the next attempt.
struct KafkaChunkTransport {
    cluster: Arc<ClusterClient>,
    config: ProducerConfig,
    /// Topic ids captured when the request was first scheduled. Used only as a
    /// fallback when the metadata cache has no entry for the topic; retries
    /// always prefer the current metadata id.
    topic_ids: HashMap<String, Uuid>,
    transactional_id: Option<String>,
}

/// Topic-id map for one [`KafkaChunkTransport`] attempt.
///
/// Prefers the topic id currently in metadata so a retry after a stale-topic
/// error (which refreshes metadata) sends the recreated topic's new id; falls
/// back to the dispatch-time map captured when the request was first scheduled,
/// and finally to the nil UUID (the historical default of
/// [`build_produce_request`]).
fn attempt_topic_ids(
    topic: &str,
    metadata_topic_id: Option<Uuid>,
    dispatch_topic_ids: &HashMap<String, Uuid>,
) -> HashMap<String, Uuid> {
    let topic_id = metadata_topic_id
        .or_else(|| dispatch_topic_ids.get(topic).copied())
        .unwrap_or_else(Uuid::nil);
    HashMap::from([(topic.to_string(), topic_id)])
}

impl ChunkTransport for KafkaChunkTransport {
    fn send_attempt<'a>(
        &'a self,
        chunk: &'a PartitionChunk,
        base_sequence: i32,
        identity: &'a ProducerIdentity,
        maybe_accepted: bool,
    ) -> Pin<Box<dyn Future<Output = AttemptOutcome> + Send + 'a>> {
        Box::pin(async move {
            let deadline = chunk.deadline(self.config.delivery_timeout_ms);
            let key = chunk.key();
            let payload = PartitionPayload::from_chunk(chunk, base_sequence);
            let transactional_id = if identity.transactional {
                self.transactional_id.as_deref()
            } else {
                None
            };
            // Re-resolve the topic id on every attempt: the dispatch-time map
            // was captured before the in-send retry loop, and after a retryable
            // stale-topic error (which refreshes metadata) the retry must carry
            // the recreated topic's new id or it can never succeed.
            let metadata_topic_id = self
                .cluster
                .metadata()
                .get_topic(&chunk.topic)
                .await
                .map(|topic| topic.topic_id);
            let topic_ids = attempt_topic_ids(&chunk.topic, metadata_topic_id, &self.topic_ids);
            let request = match build_produce_request(
                &self.config,
                identity,
                transactional_id,
                &topic_ids,
                &[payload],
            ) {
                Ok(request) => request,
                // Local encoding failure: nothing was sent.
                Err(error) => {
                    return AttemptOutcome::Rejected {
                        error,
                        message_too_large: false,
                    };
                }
            };

            let response = timeout_at(
                deadline,
                self.cluster.send_to_partition::<_, ProduceResponse>(
                    &chunk.topic,
                    chunk.partition,
                    &request,
                ),
            )
            .await;

            match response {
                // Timed out while waiting: the request may have reached the
                // broker and been appended.
                Err(_) => AttemptOutcome::Retryable {
                    error: KafkaError::RequestTimeout,
                    maybe_accepted: true,
                },
                Ok(Err(error)) => match &error {
                    KafkaError::PartitionNotFound(_, _) | KafkaError::TopicNotFound(_) => {
                        // Leader lookup failed before any request was sent. The
                        // retry tree refreshes metadata before the next attempt
                        // and may retry with the recreated topic/leader.
                        AttemptOutcome::Retryable {
                            error,
                            maybe_accepted,
                        }
                    }
                    KafkaError::UnsupportedApi(_) | KafkaError::InvalidConfiguration(_) => {
                        AttemptOutcome::Rejected {
                            error,
                            message_too_large: false,
                        }
                    }
                    _ if error.is_retryable() => {
                        // Transport/connection failure: the request may have
                        // reached the broker; the retry tree refreshes metadata
                        // before the next attempt.
                        AttemptOutcome::Retryable {
                            error,
                            maybe_accepted: true,
                        }
                    }
                    _ => AttemptOutcome::Ambiguous(error),
                },
                Ok(Ok(response)) => {
                    let results = parse_partition_results(&response, &topic_ids);
                    match results.get(&key).copied() {
                        // Missing partition entry: outcome unknown.
                        None => AttemptOutcome::Retryable {
                            error: KafkaError::ProduceError(UNKNOWN_SERVER_ERROR),
                            maybe_accepted: true,
                        },
                        Some(result) if result.error_code == 0 => AttemptOutcome::Delivered {
                            offset: result.base_offset,
                            timestamp: result.timestamp,
                        },
                        Some(result) => {
                            let code = KafkaErrorCode::from_i16(result.error_code);
                            let error = KafkaError::ProduceError(code);
                            match classify_broker_error(code, maybe_accepted) {
                                ErrorDisposition::Duplicate => AttemptOutcome::Duplicate {
                                    timestamp: result.timestamp,
                                },
                                ErrorDisposition::Rejected { message_too_large } => {
                                    AttemptOutcome::Rejected {
                                        error,
                                        message_too_large,
                                    }
                                }
                                ErrorDisposition::IdentityBroken => {
                                    AttemptOutcome::IdentityBroken(error)
                                }
                                ErrorDisposition::Retryable => {
                                    // Explicit broker rejection: this attempt
                                    // was not appended. The retry tree refreshes
                                    // metadata before the next attempt when the
                                    // code indicates stale metadata/topic id.
                                    AttemptOutcome::Retryable {
                                        error,
                                        maybe_accepted: false,
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
    }

    fn refresh_metadata<'a>(
        &'a self,
        deadline: Instant,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            match timeout_at(deadline, self.cluster.refresh_metadata()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    debug!("Metadata refresh before producer retry failed: {}", error);
                }
                Err(_) => {
                    debug!("Metadata refresh before producer retry timed out");
                }
            }
        })
    }
}

/// Why a chunk enters the per-partition retry/split tree after the aggregated
/// per-broker request.
#[derive(Debug)]
enum RetryEntry {
    /// The aggregated (initial) attempt failed with this error. At most
    /// `config.retries` further attempts remain.
    AfterAggregate { error: KafkaError },
    /// The aggregated attempt was rejected with `MESSAGE_TOO_LARGE`; split the
    /// chunk without resending the oversized batch. Each half is a fresh chunk
    /// with its own `1 + retries` budget.
    SplitTooLarge,
}

/// A chunk handed to the per-partition retry/split tree, with the reason it is
/// there.
struct RetryTask {
    task: ChunkTask,
    entry: RetryEntry,
}

/// Deliver a fresh chunk: one initial attempt plus up to `config.retries`
/// retries (so `retries = 0` makes exactly one attempt and never retries),
/// recursively splitting on `MESSAGE_TOO_LARGE`.
///
/// Returns the number of resolved records (delivered + failed) and one
/// [`FailedChunk`] per failed chunk/subchunk. All record deliveries are
/// resolved before returning.
#[allow(clippy::too_many_arguments)]
pub(crate) fn deliver_chunk_tree<'a, T: ChunkTransport + Send + Sync + 'a>(
    transport: &'a T,
    shared: &'a SharedProducer,
    sequences: &'a SequenceNumbers,
    config: &'a ProducerConfig,
    task: ChunkTask,
) -> Pin<Box<dyn Future<Output = ChunkOutcome> + Send + 'a>> {
    Box::pin(deliver_chunk_tree_with_budget(
        transport,
        shared,
        sequences,
        config,
        task,
        fresh_chunk_attempts(config.retries),
        None,
    ))
}

/// Deliver a chunk with an explicit total-attempt budget and an optional error
/// from an attempt that already happened outside this tree.
///
/// `attempts` is the total number of `send_attempt` calls this invocation may
/// make. A fresh chunk gets `1 + retries`; a chunk whose aggregated attempt
/// already failed gets `retries` (so `retries = 0` makes no further attempt and
/// reports `prior_error`). When the deadline expires before or between
/// attempts, the last real failure is kept (a fresh chunk that never attempted
/// anything reports [`KafkaError::RequestTimeout`]); a failed or timed-out
/// metadata refresh never replaces that failure. The failure class still comes
/// from `maybe_accepted`, so sequence/identity safety is unchanged.
#[allow(clippy::too_many_arguments)]
async fn deliver_chunk_tree_with_budget<T: ChunkTransport + Send + Sync>(
    transport: &T,
    shared: &SharedProducer,
    sequences: &SequenceNumbers,
    config: &ProducerConfig,
    task: ChunkTask,
    attempts: u32,
    prior_error: Option<KafkaError>,
) -> ChunkOutcome {
    let len = task.chunk.len();
    let deadline = task.chunk.deadline(config.delivery_timeout_ms);
    let mut maybe_accepted = task.maybe_accepted;
    let mut last_error: Option<KafkaError> = prior_error;

    // Another chunk already doomed the transaction: fail fast instead of
    // sending more records into a transaction that must be aborted.
    // Clone the fatal error out of the lock before handling the failure
    // (which re-locks the shared state).
    let txn_fatal = if task.transactional {
        lock_shared(shared).txn_fatal.clone()
    } else {
        None
    };
    if let Some(fatal) = txn_fatal {
        // The chunk's own sequence is rolled back only if it was never
        // accepted; the transaction is aborted anyway.
        let class = if maybe_accepted {
            FailureClass::Ambiguous
        } else {
            FailureClass::NotAccepted
        };
        return finish_chunk_failure(shared, sequences, task, fatal, class);
    }

    for attempt in 0..attempts {
        if remaining_until(deadline).is_none() {
            // No time left for another attempt. Keep the last real failure when
            // there is one (for example a PartitionNotFound followed by a
            // metadata refresh that consumed the budget, or the aggregated
            // failure when `retries = 0`); a chunk that never got to attempt
            // anything reports RequestTimeout.
            last_error.get_or_insert(KafkaError::RequestTimeout);
            break;
        }

        // Read the latest identity on every attempt and make sure the
        // generation this chunk reserved under is still current. The lock
        // is released before any failure handling (which re-locks the
        // shared state).
        let identity = {
            let sh = lock_shared(shared);
            if sh.idempotent
                && (sh.generation != task.generation || !sh.initialized || sh.needs_reinit)
            {
                None
            } else {
                Some(ProducerIdentity {
                    idempotent: sh.idempotent,
                    producer_id: sh.producer_id,
                    producer_epoch: sh.producer_epoch,
                    transactional: task.transactional,
                })
            }
        };
        let Some(identity) = identity else {
            // Identity reset / not ready: never send this chunk's old
            // sequence range under a newer identity and never reuse it.
            let error = KafkaError::ProduceError(KafkaErrorCode::UNKNOWN_PRODUCER_ID);
            return finish_chunk_failure(shared, sequences, task, error, FailureClass::Ambiguous);
        };

        let outcome = transport
            .send_attempt(&task.chunk, task.base_sequence, &identity, maybe_accepted)
            .await;

        match outcome {
            AttemptOutcome::Delivered { offset, timestamp } => {
                let metadata = success_metadata(&task.chunk, offset, timestamp);
                task.chunk.resolve(&metadata);
                return ChunkOutcome {
                    resolved: len,
                    errors: Vec::new(),
                };
            }
            AttemptOutcome::Duplicate { timestamp } => {
                // Only reachable when `maybe_accepted` was true (the
                // transport only returns Duplicate for a retry of the
                // same pending chunk); the batch is already in the log.
                let metadata = success_metadata(&task.chunk, -1, timestamp);
                task.chunk.resolve(&metadata);
                return ChunkOutcome {
                    resolved: len,
                    errors: Vec::new(),
                };
            }
            AttemptOutcome::Rejected {
                error,
                message_too_large,
            } => {
                if message_too_large && len > 1 {
                    return split_and_deliver(transport, shared, sequences, config, task).await;
                }
                return finish_chunk_failure(
                    shared,
                    sequences,
                    task,
                    error,
                    FailureClass::NotAccepted,
                );
            }
            AttemptOutcome::IdentityBroken(error) => {
                return finish_chunk_failure(
                    shared,
                    sequences,
                    task,
                    error,
                    FailureClass::IdentityBroken,
                );
            }
            AttemptOutcome::Ambiguous(error) => {
                return finish_chunk_failure(
                    shared,
                    sequences,
                    task,
                    error,
                    FailureClass::Ambiguous,
                );
            }
            AttemptOutcome::Retryable {
                error,
                maybe_accepted: sent,
            } => {
                maybe_accepted = maybe_accepted || sent;
                let refresh = needs_metadata_refresh_before_retry(&error);
                last_error = Some(error);
                // This was the last allowed attempt: no retry, so no refresh.
                if attempt + 1 >= attempts {
                    break;
                }
                // Back off first so a metadata refresh happens as late as
                // possible before the next attempt (a recreated topic/leader
                // has more time to appear), then force one deadline-bounded
                // refresh when the failure indicates stale metadata.
                let Some(remaining) = remaining_until(deadline) else {
                    break;
                };
                tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                if remaining_until(deadline).is_none() {
                    break;
                }
                if refresh {
                    // A failed refresh is logged by the transport and never
                    // replaces the produce error; a refresh that times out
                    // consumes the remaining budget and the loop exits with
                    // that original error.
                    transport.refresh_metadata(deadline).await;
                }
            }
        }
    }

    let error = last_error.unwrap_or(KafkaError::RequestTimeout);
    // Retry exhaustion: if an attempt may have reached the broker, the
    // outcome is ambiguous and the sequence must not be reused.
    let class = if maybe_accepted {
        FailureClass::Ambiguous
    } else {
        FailureClass::NotAccepted
    };
    finish_chunk_failure(shared, sequences, task, error, class)
}

/// Split on `MESSAGE_TOO_LARGE` and deliver the two halves as a serial tree:
/// left first; right only if the entire left subtree was delivered.
fn split_and_deliver<'a, T: ChunkTransport + Send + Sync + 'a>(
    transport: &'a T,
    shared: &'a SharedProducer,
    sequences: &'a SequenceNumbers,
    config: &'a ProducerConfig,
    task: ChunkTask,
) -> Pin<Box<dyn Future<Output = ChunkOutcome> + Send + 'a>> {
    Box::pin(async move {
        let base = task.base_sequence;
        let generation = task.generation;
        let sequence_reserved = task.sequence_reserved;
        let transactional = task.transactional;
        let (left, right) = split_chunk(task.chunk);
        let left_len = left.len();

        let left_task = ChunkTask {
            chunk: left,
            base_sequence: base,
            generation,
            sequence_reserved,
            transactional,
            maybe_accepted: false,
        };
        let right_task = ChunkTask {
            chunk: right,
            base_sequence: base + left_len as i32,
            generation,
            sequence_reserved,
            transactional,
            maybe_accepted: false,
        };

        let left_outcome =
            deliver_chunk_tree(transport, shared, sequences, config, left_task).await;
        if left_outcome.errors.is_empty() {
            // Left half fully delivered: send the right half at
            // `base + left_len`.
            let right_outcome =
                deliver_chunk_tree(transport, shared, sequences, config, right_task).await;
            ChunkOutcome {
                resolved: left_outcome.resolved + right_outcome.resolved,
                errors: right_outcome.errors,
            }
        } else {
            // Left half failed: never send the right half; fail it with the
            // same error. Sequence handling already happened in the left
            // subtree: a definite left failure rolled back to the subtree base
            // (== root base); an ambiguous one reset the identity.
            let first_error = left_outcome.errors[0].error.clone();
            let right_len = right_task.chunk.len();
            let right_max_seq = right_task.chunk.max_enqueue_seq();
            right_task.chunk.fail(&first_error);
            let mut errors = left_outcome.errors;
            errors.push(FailedChunk {
                error: first_error,
                max_seq: right_max_seq,
            });
            ChunkOutcome {
                resolved: left_outcome.resolved + right_len,
                errors,
            }
        }
    })
}

// ===========================================================================
// Aggregated per-broker execution
// ===========================================================================

/// Execute one aggregated ProduceRequest and resolve every record it carries.
///
/// The first attempt is the single aggregated request built by the actor. Any
/// partition that needs a retry (explicit retriable broker error, missing
/// partition result, transport error) or a `MESSAGE_TOO_LARGE` split is handed
/// to the per-partition retry / split tree. Because the aggregated request was
/// the chunk's initial attempt, a failed partition gets at most
/// `config.retries` further attempts ([`deliver_chunk_tree_with_budget`]);
/// `retries = 0` therefore fails without sending a second attempt. A
/// `MESSAGE_TOO_LARGE` batch is split directly into fresh halves, each with
/// its own initial attempt plus `retries` retries.
///
/// Stale-metadata failures refresh metadata (bounded by the request deadline)
/// before the retry tree starts; the retry tree then refreshes metadata again
/// between attempts when a retry fails with a metadata-related error, so a
/// topic recreated during the send is picked up without waiting for the
/// metadata TTL. The first-round refresh happens even when `retries = 0` (no
/// retry follows) so the next send can use the fresh metadata.
///
/// The aggregated request uses the **maximum** per-partition deadline; after
/// the response, each partition is judged against its own deadline (a
/// successful partition resolves even if late; a failed partition whose
/// deadline has passed fails with `RequestTimeout` instead of retrying).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_broker_batch(
    cluster: Arc<ClusterClient>,
    config: ProducerConfig,
    shared: SharedProducer,
    sequences: SequenceNumbers,
    transactional_id: Option<String>,
    broker: SocketAddr,
    topic_ids: HashMap<String, Uuid>,
    request: ProduceRequest,
    tasks: Vec<ChunkTask>,
    completion_tx: mpsc::UnboundedSender<Completion>,
) {
    let partitions: Vec<PartitionKey> = tasks.iter().map(ChunkTask::key).collect();
    let mut errors: Vec<FailedChunk> = Vec::new();
    let mut resolved = 0usize;

    // One fast-expiring partition must not cancel a request that also carries
    // newer partitions: the request-level deadline is the latest partition
    // deadline. Every chunk's own deadline is still enforced when deciding
    // retries and outcomes.
    let request_deadline = tasks
        .iter()
        .map(|task| task.chunk.deadline(config.delivery_timeout_ms))
        .max()
        .unwrap_or_else(Instant::now);

    // acks=0: the broker sends no response; the request must not go through
    // the request/response path. The frame write is still bounded by the
    // request deadline.
    let no_response = !config.enable_idempotence && config.acks == 0;
    if no_response {
        match timeout_at(
            request_deadline,
            cluster.send_to_broker_no_response(broker, &request),
        )
        .await
        .unwrap_or(Err(KafkaError::RequestTimeout))
        {
            Ok(()) => {
                for task in tasks {
                    let metadata = acks_zero_metadata(&task.chunk);
                    resolved += task.chunk.len();
                    task.chunk.resolve(&metadata);
                }
            }
            Err(error) => {
                for task in tasks {
                    // Non-idempotent path: no sequence state to roll back.
                    let outcome = finish_chunk_failure(
                        &shared,
                        &sequences,
                        task,
                        error.clone(),
                        FailureClass::Ambiguous,
                    );
                    resolved += outcome.resolved;
                    errors.extend(outcome.errors);
                }
            }
        }
        let _ = completion_tx.send(Completion::Batch {
            broker,
            partitions,
            resolved,
            errors,
        });
        return;
    }

    let transport = KafkaChunkTransport {
        cluster: Arc::clone(&cluster),
        config: config.clone(),
        topic_ids: topic_ids.clone(),
        transactional_id: transactional_id.clone(),
    };
    let mut retry_tasks: Vec<RetryTask> = Vec::new();
    // Metadata is refreshed at most once before handing rejected partitions to
    // the per-partition retry tree, so the retry attempts re-resolve topic ids
    // and leaders from fresh metadata within this same send.
    let mut metadata_refreshed = false;

    match timeout_at(
        request_deadline,
        cluster.send_to_broker::<_, ProduceResponse>(broker, &request),
    )
    .await
    {
        Ok(Ok(response)) => {
            let results = parse_partition_results(&response, &topic_ids);
            for task in tasks {
                let key = task.key();
                match results.get(&key).copied() {
                    Some(result) if result.error_code == 0 => {
                        // The broker appended the batch: report success even
                        // if this partition's own deadline has since passed.
                        resolved += task.chunk.len();
                        let metadata =
                            success_metadata(&task.chunk, result.base_offset, result.timestamp);
                        task.chunk.resolve(&metadata);
                    }
                    Some(result) => {
                        let code = KafkaErrorCode::from_i16(result.error_code);
                        let error = KafkaError::ProduceError(code);
                        // This is the first attempt of the chunk: it was not
                        // sent before, so a duplicate is an identity anomaly.
                        match classify_broker_error(code, false) {
                            ErrorDisposition::Duplicate => {
                                let outcome = finish_chunk_failure(
                                    &shared,
                                    &sequences,
                                    task,
                                    error,
                                    FailureClass::IdentityBroken,
                                );
                                resolved += outcome.resolved;
                                errors.extend(outcome.errors);
                            }
                            ErrorDisposition::Rejected { message_too_large } => {
                                if message_too_large && task.chunk.len() > 1 {
                                    // Explicit rejection: not accepted. Split
                                    // the batch directly instead of resending
                                    // the same oversized chunk; each half gets a
                                    // fresh initial-attempt-plus-retries budget.
                                    retry_tasks.push(RetryTask {
                                        task,
                                        entry: RetryEntry::SplitTooLarge,
                                    });
                                } else {
                                    let outcome = finish_chunk_failure(
                                        &shared,
                                        &sequences,
                                        task,
                                        error,
                                        FailureClass::NotAccepted,
                                    );
                                    resolved += outcome.resolved;
                                    errors.extend(outcome.errors);
                                }
                            }
                            ErrorDisposition::IdentityBroken => {
                                let outcome = finish_chunk_failure(
                                    &shared,
                                    &sequences,
                                    task,
                                    error,
                                    FailureClass::IdentityBroken,
                                );
                                resolved += outcome.resolved;
                                errors.extend(outcome.errors);
                            }
                            ErrorDisposition::Retryable => {
                                // Explicit broker rejection: this attempt did
                                // not append the batch. The retry tree decides
                                // against the partition's own deadline.
                                // Stale-metadata codes (UNKNOWN_TOPIC_ID after
                                // a topic delete + recreate, leader changes,
                                // ...) refresh metadata here so the retry
                                // tree's next attempt builds its request with
                                // the refreshed topic id/leader and self-heals
                                // inside this send.
                                if !metadata_refreshed
                                    && needs_metadata_refresh_before_retry(&error)
                                {
                                    metadata_refreshed = true;
                                    let _ =
                                        timeout_at(request_deadline, cluster.refresh_metadata())
                                            .await;
                                }
                                // The aggregated attempt was this chunk's initial
                                // attempt: only `config.retries` retries remain.
                                retry_tasks.push(RetryTask {
                                    task,
                                    entry: RetryEntry::AfterAggregate { error },
                                });
                            }
                        }
                    }
                    None => {
                        // Missing partition result: outcome unknown, treat as
                        // possibly accepted when retrying.
                        let mut task = task;
                        task.maybe_accepted = true;
                        retry_tasks.push(RetryTask {
                            task,
                            entry: RetryEntry::AfterAggregate {
                                error: KafkaError::ProduceError(UNKNOWN_SERVER_ERROR),
                            },
                        });
                    }
                }
            }
        }
        Ok(Err(error)) => {
            let not_sent = matches!(
                error,
                KafkaError::PartitionNotFound(_, _)
                    | KafkaError::TopicNotFound(_)
                    | KafkaError::UnsupportedApi(_)
                    | KafkaError::InvalidConfiguration(_)
            );
            if error.is_retryable() {
                // Any retryable aggregate failure may mean the cached leader is
                // unreachable or has moved (stale metadata, metadata miss after
                // a recreate, connection loss): refresh once, bounded by the
                // request deadline, before the retry tree starts.
                let _ = timeout_at(request_deadline, cluster.refresh_metadata()).await;
                for mut task in tasks {
                    task.maybe_accepted = !not_sent;
                    retry_tasks.push(RetryTask {
                        task,
                        entry: RetryEntry::AfterAggregate {
                            error: error.clone(),
                        },
                    });
                }
            } else {
                let class = if not_sent {
                    FailureClass::NotAccepted
                } else {
                    FailureClass::Ambiguous
                };
                for task in tasks {
                    let outcome =
                        finish_chunk_failure(&shared, &sequences, task, error.clone(), class);
                    resolved += outcome.resolved;
                    errors.extend(outcome.errors);
                }
            }
        }
        Err(_) => {
            // Request-level timeout at the latest partition deadline: every
            // chunk may have been accepted. The retry tree sees each chunk's
            // own (now expired) deadline and reports an ambiguous failure.
            for mut task in tasks {
                task.maybe_accepted = true;
                retry_tasks.push(RetryTask {
                    task,
                    entry: RetryEntry::AfterAggregate {
                        error: KafkaError::RequestTimeout,
                    },
                });
            }
        }
    }

    // Retry: regroup per partition (one chunk per partition at a time) and
    // deliver through the retry/split tree; partitions run concurrently.
    if !retry_tasks.is_empty() {
        let mut by_partition: BTreeMap<PartitionKey, VecDeque<RetryTask>> = BTreeMap::new();
        for retry in retry_tasks {
            by_partition
                .entry(retry.task.key())
                .or_default()
                .push_back(retry);
        }
        let futures = by_partition.into_values().map(|mut queue| {
            let transport = &transport;
            let shared = &shared;
            let sequences = &sequences;
            let config = &config;
            async move {
                let mut resolved = 0usize;
                let mut errors: Vec<FailedChunk> = Vec::new();
                while let Some(RetryTask { task, entry }) = queue.pop_front() {
                    let outcome = match entry {
                        RetryEntry::SplitTooLarge => {
                            split_and_deliver(transport, shared, sequences, config, task).await
                        }
                        RetryEntry::AfterAggregate { error } => {
                            // The initial attempt already happened in the
                            // aggregated request: at most `config.retries`
                            // further attempts remain (`0` = fail now).
                            deliver_chunk_tree_with_budget(
                                transport,
                                shared,
                                sequences,
                                config,
                                task,
                                config.retries,
                                Some(error),
                            )
                            .await
                        }
                    };
                    resolved += outcome.resolved;
                    errors.extend(outcome.errors);
                }
                (resolved, errors)
            }
        });
        for (count, mut partition_errors) in futures::future::join_all(futures).await {
            resolved += count;
            errors.append(&mut partition_errors);
        }
    }

    let _ = completion_tx.send(Completion::Batch {
        broker,
        partitions,
        resolved,
        errors,
    });
}

// ===========================================================================
// Direct sends
// ===========================================================================

/// One queued `send_direct` request.
pub(crate) struct DirectJob {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) record: ProducerRecord,
    pub(crate) record_timestamp: Option<i64>,
    pub(crate) reply: oneshot::Sender<Result<RecordMetadata>>,
    /// Command-submission time (delivery timeout starts here, before leader
    /// resolution / in-flight permit waiting).
    pub(crate) enqueued_at: Instant,
    pub(crate) enqueue_seq: u64,
    pub(crate) base_sequence: i32,
    pub(crate) generation: u64,
    pub(crate) sequence_reserved: bool,
    pub(crate) transactional: bool,
}

impl DirectJob {
    pub(crate) fn key(&self) -> PartitionKey {
        (self.topic.clone(), self.partition)
    }

    pub(crate) fn deadline(&self, delivery_timeout_ms: u64) -> Instant {
        delivery_deadline(self.enqueued_at, delivery_timeout_ms)
    }
}

fn finish_direct_reply(
    reply: &mut Option<oneshot::Sender<Result<RecordMetadata>>>,
    metadata: RecordMetadata,
) {
    if let Some(reply) = reply.take() {
        let _ = reply.send(Ok(metadata));
    }
}

/// Execute exactly one direct ProduceRequest (no buffer, no retries, no
/// batching) and report its outcome through the caller's reply channel and
/// the actor completion channel.
///
/// Leader-class failures refresh metadata (bounded) for the next call, but the
/// current call still returns the error: the single request is never retried.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_direct(
    cluster: Arc<ClusterClient>,
    config: ProducerConfig,
    shared: SharedProducer,
    sequences: SequenceNumbers,
    inflight: Arc<BrokerInflight>,
    transactional_id: Option<String>,
    job: DirectJob,
    completion_tx: mpsc::UnboundedSender<Completion>,
) {
    let DirectJob {
        topic,
        partition,
        record,
        record_timestamp,
        reply,
        enqueued_at,
        enqueue_seq,
        base_sequence,
        generation,
        sequence_reserved,
        transactional,
    } = job;
    let key: PartitionKey = (topic.clone(), partition);
    let deadline = delivery_deadline(enqueued_at, config.delivery_timeout_ms);
    let mut reply = Some(reply);
    let mut errors: Vec<FailedChunk> = Vec::new();

    let fail = |error: KafkaError,
                class: FailureClass,
                reply: &mut Option<oneshot::Sender<Result<RecordMetadata>>>,
                errors: &mut Vec<FailedChunk>| {
        apply_failure(
            &shared,
            &sequences,
            &key,
            base_sequence,
            generation,
            sequence_reserved,
            transactional,
            &error,
            class,
        );
        if let Some(reply) = reply.take() {
            let _ = reply.send(Err(error.clone()));
        }
        errors.push(FailedChunk {
            max_seq: enqueue_seq,
            error,
        });
    };

    // Identity snapshot: direct has no retry loop, but it must still not send
    // a stale sequence range under a newer identity. Release the shared lock
    // before handling a failure (which re-locks the shared state).
    let identity = {
        let sh = lock_shared(&shared);
        if sh.idempotent && (sh.generation != generation || !sh.initialized || sh.needs_reinit) {
            None
        } else {
            Some(ProducerIdentity {
                idempotent: sh.idempotent,
                producer_id: sh.producer_id,
                producer_epoch: sh.producer_epoch,
                transactional,
            })
        }
    };
    let Some(identity) = identity else {
        let error = KafkaError::ProduceError(KafkaErrorCode::UNKNOWN_PRODUCER_ID);
        fail(error, FailureClass::Ambiguous, &mut reply, &mut errors);
        let _ = completion_tx.send(Completion::Direct {
            partition: key,
            resolved: 1,
            errors,
        });
        return;
    };

    // Resolve the leader ourselves so the request goes to a known broker and
    // can acquire that broker's in-flight permit. Nothing has been sent on
    // failure, so the reserved sequence may be rolled back.
    let leader = match resolve_leader(&cluster, &topic, partition, deadline).await {
        Ok(addr) => addr,
        Err(error) => {
            fail(error, FailureClass::NotAccepted, &mut reply, &mut errors);
            let _ = completion_tx.send(Completion::Direct {
                partition: key,
                resolved: 1,
                errors,
            });
            return;
        }
    };

    let permit = match inflight.acquire(leader, deadline).await {
        Ok(permit) => permit,
        Err(error) => {
            fail(error, FailureClass::NotAccepted, &mut reply, &mut errors);
            let _ = completion_tx.send(Completion::Direct {
                partition: key,
                resolved: 1,
                errors,
            });
            return;
        }
    };

    let topic_id = cluster
        .metadata()
        .get_topic(&topic)
        .await
        .map(|topic| topic.topic_id)
        .unwrap_or_else(Uuid::nil);
    let topic_ids = HashMap::from([(topic.clone(), topic_id)]);
    let payload = PartitionPayload {
        topic: topic.clone(),
        partition,
        records: vec![record],
        base_sequence,
    };
    let txn_id = if identity.transactional {
        transactional_id.as_deref()
    } else {
        None
    };
    let request = match build_produce_request(&config, &identity, txn_id, &topic_ids, &[payload]) {
        Ok(request) => request,
        Err(error) => {
            fail(error, FailureClass::NotAccepted, &mut reply, &mut errors);
            drop(permit);
            let _ = completion_tx.send(Completion::Direct {
                partition: key,
                resolved: 1,
                errors,
            });
            return;
        }
    };

    if !identity.idempotent && config.acks == 0 {
        match timeout_at(
            deadline,
            cluster.send_to_broker_no_response(leader, &request),
        )
        .await
        .unwrap_or(Err(KafkaError::RequestTimeout))
        {
            Ok(()) => {
                finish_direct_reply(
                    &mut reply,
                    RecordMetadata {
                        topic: topic.clone(),
                        partition,
                        offset: -1,
                        timestamp: record_timestamp.unwrap_or_else(now_millis),
                    },
                );
            }
            Err(error) => {
                // Non-idempotent: no sequence state to protect.
                fail(error, FailureClass::Ambiguous, &mut reply, &mut errors);
            }
        }
    } else {
        let response = timeout_at(
            deadline,
            cluster.send_to_broker::<_, ProduceResponse>(leader, &request),
        )
        .await;

        match response {
            Err(_) => {
                // Timed out waiting for the response: the request may have
                // been appended. Never retry; reset identity/fatal.
                fail(
                    KafkaError::RequestTimeout,
                    FailureClass::Ambiguous,
                    &mut reply,
                    &mut errors,
                );
            }
            Ok(Err(error)) => {
                let not_sent = matches!(
                    error,
                    KafkaError::PartitionNotFound(_, _)
                        | KafkaError::TopicNotFound(_)
                        | KafkaError::UnsupportedApi(_)
                        | KafkaError::InvalidConfiguration(_)
                );
                let class = if not_sent {
                    FailureClass::NotAccepted
                } else {
                    FailureClass::Ambiguous
                };
                if is_leader_error(&error) {
                    let _ = timeout_at(deadline, cluster.refresh_metadata()).await;
                }
                fail(error, class, &mut reply, &mut errors);
            }
            Ok(Ok(response)) => {
                let results = parse_partition_results(&response, &topic_ids);
                match results.get(&key).copied() {
                    Some(result) if result.error_code == 0 => {
                        finish_direct_reply(
                            &mut reply,
                            RecordMetadata {
                                topic: topic.clone(),
                                partition,
                                offset: result.base_offset,
                                timestamp: result.timestamp,
                            },
                        );
                    }
                    Some(result) => {
                        let code = KafkaErrorCode::from_i16(result.error_code);
                        let error = KafkaError::ProduceError(code);
                        // First and only attempt: a duplicate cannot be the
                        // acknowledgement of a retried chunk.
                        let (class, refresh) = match classify_broker_error(code, false) {
                            ErrorDisposition::Duplicate | ErrorDisposition::IdentityBroken => {
                                (FailureClass::IdentityBroken, false)
                            }
                            ErrorDisposition::Rejected { .. } => (
                                FailureClass::NotAccepted,
                                KafkaError::broker_code_needs_metadata_refresh(code),
                            ),
                            ErrorDisposition::Retryable => {
                                // No retry for send_direct: an explicit broker
                                // rejection did not append the batch.
                                (
                                    FailureClass::NotAccepted,
                                    KafkaError::broker_code_needs_metadata_refresh(code),
                                )
                            }
                        };
                        if refresh {
                            let _ = timeout_at(deadline, cluster.refresh_metadata()).await;
                        }
                        fail(error, class, &mut reply, &mut errors);
                    }
                    None => {
                        fail(
                            KafkaError::ProduceError(UNKNOWN_SERVER_ERROR),
                            FailureClass::Ambiguous,
                            &mut reply,
                            &mut errors,
                        );
                    }
                }
            }
        }
    }

    drop(permit);
    let _ = completion_tx.send(Completion::Direct {
        partition: key,
        resolved: 1,
        errors,
    });
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::producer::Header;
    use crate::producer::accumulator::{
        BufferBudget, DeliveryResult, PendingRecord, ReserveOutcome, record_wire_size,
    };
    use crate::producer::txn::{ProducerShared, reserve_identity_and_sequences};
    use crate::protocol::{PartitionProduceResponse, TopicProduceResponse};
    use bytes::Bytes;
    use kafka_client_protocol_core::CompressionType;

    fn identity(idempotent: bool) -> ProducerIdentity {
        ProducerIdentity {
            idempotent,
            producer_id: 42,
            producer_epoch: 7,
            transactional: false,
        }
    }

    fn record(value: &str) -> ProducerRecord {
        ProducerRecord::new("t", Bytes::from(value.to_string()))
    }

    fn payload(topic: &str, partition: i32, value: &str) -> PartitionPayload {
        PartitionPayload {
            topic: topic.to_string(),
            partition,
            records: vec![ProducerRecord::new(topic, Bytes::from(value.to_string()))],
            base_sequence: 0,
        }
    }

    fn test_config() -> ProducerConfig {
        ProducerConfig::new()
            .with_retries(1)
            .with_delivery_timeout(60_000)
    }

    /// Build a chunk of single-record entries plus their delivery receivers.
    fn make_chunk(
        values: &[&str],
        seq_start: u64,
    ) -> (PartitionChunk, Vec<oneshot::Receiver<DeliveryResult>>) {
        let budget = Arc::new(BufferBudget::new(1_000_000, 1000));
        let mut entries = Vec::new();
        let mut receivers = Vec::new();
        for (i, value) in values.iter().enumerate() {
            let record = record(value);
            let bytes = record_wire_size(&record);
            let reservation = match budget.try_reserve(bytes, 1).unwrap() {
                ReserveOutcome::Reserved(reservation) => reservation,
                _ => panic!("budget should be available"),
            };
            let (tx, rx) = oneshot::channel();
            entries.push(PendingRecord::new(
                record,
                tx,
                Instant::now(),
                seq_start + i as u64,
                reservation,
            ));
            receivers.push(rx);
        }
        (
            PartitionChunk {
                topic: "t".to_string(),
                partition: 0,
                entries,
            },
            receivers,
        )
    }

    fn test_shared(idempotent: bool, transactional: bool) -> (SharedProducer, SequenceNumbers) {
        let shared = Arc::new(Mutex::new(ProducerShared::new(idempotent, transactional)));
        let sequences: SequenceNumbers = Arc::new(Mutex::new(HashMap::new()));
        {
            let mut sh = lock_shared(&shared);
            sh.producer_id = 42;
            sh.producer_epoch = 7;
            sh.initialized = true;
            sh.needs_reinit = false;
            sh.generation = 1;
        }
        (shared, sequences)
    }

    /// Reserve `values.len()` sequences for `("t", 0)` and return a task.
    fn make_task(
        shared: &SharedProducer,
        sequences: &SequenceNumbers,
        values: &[&str],
        transactional: bool,
    ) -> (ChunkTask, Vec<oneshot::Receiver<DeliveryResult>>) {
        let (chunk, receivers) = make_chunk(values, 0);
        let key = chunk.key();
        let count = chunk.len();
        let reserved = reserve_identity_and_sequences(
            shared,
            sequences,
            &[(key.clone(), count)],
            transactional,
        )
        .expect("identity ready");
        let (base_sequence, sequence_reserved) = reserved.ranges[0];
        (
            ChunkTask {
                chunk,
                base_sequence,
                generation: reserved.generation,
                sequence_reserved,
                transactional,
                maybe_accepted: false,
            },
            receivers,
        )
    }

    /// How the mock's `refresh_metadata` behaves.
    #[derive(Clone, Copy)]
    enum MockRefresh {
        /// Complete immediately (successful refresh).
        Ok,
        /// Block until the retry deadline: models a refresh that hangs and is
        /// cut off by the deadline.
        HangUntilDeadline,
    }

    struct MockTransport {
        script: Mutex<VecDeque<AttemptOutcome>>,
        calls: Mutex<Vec<(usize, i32, bool)>>,
        refreshes: Mutex<usize>,
        refresh_at_send: Mutex<Vec<usize>>,
        refresh: MockRefresh,
    }

    impl MockTransport {
        fn new(script: Vec<AttemptOutcome>) -> Self {
            Self {
                script: Mutex::new(script.into()),
                calls: Mutex::new(Vec::new()),
                refreshes: Mutex::new(0),
                refresh_at_send: Mutex::new(Vec::new()),
                refresh: MockRefresh::Ok,
            }
        }

        fn with_refresh(mut self, refresh: MockRefresh) -> Self {
            self.refresh = refresh;
            self
        }

        fn calls(&self) -> Vec<(usize, i32, bool)> {
            self.calls.lock().unwrap().clone()
        }

        /// Number of metadata refresh calls requested by the retry tree.
        fn refreshes(&self) -> usize {
            *self.refreshes.lock().unwrap()
        }

        /// For each send attempt, how many metadata refreshes had happened
        /// before it. Proves a refresh happens between attempts (before the
        /// retry), not after it.
        fn refresh_at_send(&self) -> Vec<usize> {
            self.refresh_at_send.lock().unwrap().clone()
        }
    }

    impl ChunkTransport for MockTransport {
        fn send_attempt<'a>(
            &'a self,
            chunk: &'a PartitionChunk,
            base_sequence: i32,
            _identity: &'a ProducerIdentity,
            maybe_accepted: bool,
        ) -> Pin<Box<dyn Future<Output = AttemptOutcome> + Send + 'a>> {
            let refreshes = *self.refreshes.lock().unwrap();
            self.refresh_at_send.lock().unwrap().push(refreshes);
            self.calls
                .lock()
                .unwrap()
                .push((chunk.len(), base_sequence, maybe_accepted));
            let outcome = self
                .script
                .lock()
                .unwrap()
                .pop_front()
                .expect("mock script exhausted");
            Box::pin(async move { outcome })
        }

        fn refresh_metadata<'a>(
            &'a self,
            deadline: Instant,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            *self.refreshes.lock().unwrap() += 1;
            let refresh = self.refresh;
            Box::pin(async move {
                if matches!(refresh, MockRefresh::HangUntilDeadline) {
                    tokio::time::sleep_until(deadline).await;
                }
            })
        }
    }

    fn too_large() -> AttemptOutcome {
        AttemptOutcome::Rejected {
            error: KafkaError::ProduceError(KafkaErrorCode::MESSAGE_TOO_LARGE),
            message_too_large: true,
        }
    }

    fn invalid_record() -> AttemptOutcome {
        AttemptOutcome::Rejected {
            error: KafkaError::ProduceError(KafkaErrorCode::INVALID_RECORD),
            message_too_large: false,
        }
    }

    fn delivered(offset: i64) -> AttemptOutcome {
        AttemptOutcome::Delivered {
            offset,
            timestamp: 0,
        }
    }

    fn collect_offsets(
        receivers: Vec<oneshot::Receiver<DeliveryResult>>,
    ) -> Vec<std::result::Result<i64, KafkaError>> {
        receivers
            .into_iter()
            .map(|rx| match futures::executor::block_on(rx).unwrap() {
                Ok(meta) => Ok(meta.offset),
                Err(error) => Err(error),
            })
            .collect()
    }

    fn ok_offset(result: &std::result::Result<i64, KafkaError>) -> Option<i64> {
        result.as_ref().ok().copied()
    }

    fn seq_of(sequences: &SequenceNumbers, partition: i32) -> Option<i32> {
        super::super::txn::lock_sequences(sequences)
            .get(&("t".to_string(), partition))
            .copied()
    }

    // ------------------------------------------------------------------
    // Sequence model / failure classification
    // ------------------------------------------------------------------

    #[test]
    fn duplicate_is_success_only_for_a_retried_pending_chunk() {
        assert_eq!(
            classify_broker_error(KafkaErrorCode::DUPLICATE_SEQUENCE_NUMBER, false),
            ErrorDisposition::IdentityBroken
        );
        assert_eq!(
            classify_broker_error(KafkaErrorCode::DUPLICATE_SEQUENCE_NUMBER, true),
            ErrorDisposition::Duplicate
        );
    }

    #[test]
    fn broker_error_classification_table() {
        assert_eq!(
            classify_broker_error(KafkaErrorCode::MESSAGE_TOO_LARGE, false),
            ErrorDisposition::Rejected {
                message_too_large: true
            }
        );
        assert_eq!(
            classify_broker_error(KafkaErrorCode::INVALID_RECORD, false),
            ErrorDisposition::Rejected {
                message_too_large: false
            }
        );
        for code in [
            KafkaErrorCode::UNKNOWN_PRODUCER_ID,
            KafkaErrorCode::PRODUCER_FENCED,
            KafkaErrorCode::INVALID_PRODUCER_EPOCH,
            KafkaErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER,
        ] {
            assert_eq!(
                classify_broker_error(code, false),
                ErrorDisposition::IdentityBroken,
                "{code:?} must be identity-broken"
            );
            assert_eq!(
                classify_broker_error(code, true),
                ErrorDisposition::IdentityBroken,
                "{code:?} must be identity-broken even after a retry"
            );
        }
        for code in [
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER,
            KafkaErrorCode::REQUEST_TIMED_OUT,
            KafkaErrorCode::from_i16(-1),
        ] {
            assert_eq!(
                classify_broker_error(code, false),
                ErrorDisposition::Retryable,
                "{code:?} must be retryable"
            );
        }
    }

    #[test]
    fn out_of_order_does_not_keep_advanced_sequence() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["a"], false);
        assert_eq!(seq_of(&sequences, 0), Some(1));
        let outcome = finish_chunk_failure(
            &shared,
            &sequences,
            task,
            KafkaError::ProduceError(KafkaErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER),
            FailureClass::IdentityBroken,
        );
        assert_eq!(outcome.resolved, 1);
        // The sequence map is cleared and the identity needs re-init; the
        // advanced value 1 must not be kept for further sends.
        assert!(seq_of(&sequences, 0).is_none());
        {
            let sh = lock_shared(&shared);
            assert!(sh.needs_reinit);
            assert!(!sh.initialized);
        }
        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER
        ));
        assert!(
            reserve_identity_and_sequences(&shared, &sequences, &[(task_key(), 1)], false)
                .is_none()
        );
    }

    fn task_key() -> PartitionKey {
        ("t".to_string(), 0)
    }

    // ------------------------------------------------------------------
    // MESSAGE_TOO_LARGE split tree
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn split_left_failure_does_not_send_right_and_rolls_back_to_root() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["left", "right"], false);
        assert_eq!(seq_of(&sequences, 0), Some(2));

        let transport = MockTransport::new(vec![
            too_large(),      // root (2) rejected as too large -> split
            invalid_record(), // left (1) definitely rejected
        ]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;

        // Only root + left were attempted; the right half was never sent.
        assert_eq!(
            transport.calls(),
            vec![(2, 0, false), (1, 0, false)],
            "left failure must prevent the right half from being sent"
        );
        assert_eq!(outcome.resolved, 2);
        assert_eq!(outcome.errors.len(), 2);
        assert_eq!(seq_of(&sequences, 0), Some(0), "root sequence rolled back");

        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::INVALID_RECORD
        ));
        assert!(matches!(
            &offsets[1],
            Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::INVALID_RECORD
        ));
    }

    #[tokio::test]
    async fn split_left_succeeds_right_fails_watermark_is_base_plus_left_len() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["left", "right"], false);

        let transport = MockTransport::new(vec![
            too_large(),      // root -> split
            delivered(100),   // left accepted
            invalid_record(), // right rejected
        ]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;

        assert_eq!(
            transport.calls(),
            vec![(2, 0, false), (1, 0, false), (1, 1, false)]
        );
        assert_eq!(outcome.resolved, 2);
        assert_eq!(outcome.errors.len(), 1);
        assert_eq!(
            seq_of(&sequences, 0),
            Some(1),
            "left was accepted; the watermark must be base + left_len"
        );

        let offsets = collect_offsets(receivers);
        assert_eq!(ok_offset(&offsets[0]), Some(100));
        assert!(matches!(
            &offsets[1],
            Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::INVALID_RECORD
        ));
    }

    #[tokio::test]
    async fn split_both_halves_succeed_land_on_root_plus_total() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["left", "right"], false);

        let transport = MockTransport::new(vec![
            too_large(),
            delivered(100), // left
            delivered(200), // right at base 1
        ]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;

        assert_eq!(
            transport.calls(),
            vec![(2, 0, false), (1, 0, false), (1, 1, false)]
        );
        assert_eq!(outcome.resolved, 2);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(2));
        let offsets = collect_offsets(receivers);
        assert_eq!(
            offsets.iter().map(ok_offset).collect::<Vec<_>>(),
            vec![Some(100), Some(200)]
        );
    }

    #[tokio::test]
    async fn continuous_split_delivers_every_record_in_order() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["a", "b", "c", "d"], false);

        // 4 -> (2,2); left 2 -> (1,1); right 2 -> (1,1); all leaves succeed.
        let transport = MockTransport::new(vec![
            too_large(),   // root 4 @ base 0
            too_large(),   // left 2 @ base 0
            delivered(10), // a @ base 0
            delivered(11), // b @ base 1
            too_large(),   // right 2 @ base 2
            delivered(20), // c @ base 2
            delivered(21), // d @ base 3
        ]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;

        assert_eq!(
            transport.calls(),
            vec![
                (4, 0, false),
                (2, 0, false),
                (1, 0, false),
                (1, 1, false),
                (2, 2, false),
                (1, 2, false),
                (1, 3, false),
            ]
        );
        assert_eq!(outcome.resolved, 4);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(4));
        assert_eq!(
            collect_offsets(receivers)
                .iter()
                .map(ok_offset)
                .collect::<Vec<_>>(),
            vec![Some(10), Some(11), Some(20), Some(21)]
        );
    }

    #[tokio::test]
    async fn continuous_split_left_subtree_partial_failure_skips_later_halves() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["a", "b", "c", "d"], false);

        // root 4 -> (2,2); left 2 -> (1,1): a ok, b rejected -> left failed,
        // so root's right half (c,d) is never sent. Watermark lands on b's
        // base = 1 (a accepted).
        let transport = MockTransport::new(vec![
            too_large(),      // root 4 @ base 0
            too_large(),      // left 2 @ base 0
            delivered(10),    // a @ base 0
            invalid_record(), // b @ base 1
        ]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;

        assert_eq!(
            transport.calls(),
            vec![(4, 0, false), (2, 0, false), (1, 0, false), (1, 1, false)],
            "c/d must not be sent after the left subtree failed"
        );
        assert_eq!(outcome.resolved, 4);
        // Two failure entries: b (single record) and the unsent right half
        // (c + d failed together as one chunk).
        assert_eq!(outcome.errors.len(), 2);
        assert_eq!(seq_of(&sequences, 0), Some(1));
        let offsets = collect_offsets(receivers);
        assert_eq!(ok_offset(&offsets[0]), Some(10));
        for offset in &offsets[1..] {
            assert!(matches!(
                offset,
                Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::INVALID_RECORD
            ));
        }
    }

    // ------------------------------------------------------------------
    // Retry / ambiguous failures
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn duplicate_on_retry_is_success_and_first_attempt_was_not_duplicate() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);

        let transport = MockTransport::new(vec![
            AttemptOutcome::Retryable {
                error: KafkaError::io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "connection reset",
                )),
                maybe_accepted: true,
            },
            AttemptOutcome::Duplicate { timestamp: 5 },
        ]);
        let config = ProducerConfig::new()
            .with_retries(3)
            .with_delivery_timeout(60_000);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;

        assert_eq!(
            transport.calls(),
            vec![(1, 0, false), (1, 0, true)],
            "the second attempt must know an earlier attempt may have been accepted"
        );
        assert_eq!(outcome.resolved, 1);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(1));
        let offsets = collect_offsets(receivers);
        assert_eq!(ok_offset(&offsets[0]), Some(-1));
    }

    #[tokio::test]
    async fn ambiguous_retry_exhaustion_marks_reinit_without_rollback() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_retries(2)
            .with_delivery_timeout(60_000);

        let transport = MockTransport::new(vec![
            AttemptOutcome::Retryable {
                error: KafkaError::io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "reset",
                )),
                maybe_accepted: true,
            },
            AttemptOutcome::Retryable {
                error: KafkaError::io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "reset",
                )),
                maybe_accepted: true,
            },
            AttemptOutcome::Retryable {
                error: KafkaError::io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "reset",
                )),
                maybe_accepted: true,
            },
        ]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;
        // retries = 2 counts retries after the initial attempt: 1 + 2 = 3
        // attempts in total before the failure is declared ambiguous.
        assert_eq!(transport.calls().len(), 3);
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        // Ambiguous: never roll back; reset identity instead.
        assert!(
            seq_of(&sequences, 0).is_none(),
            "ambiguous failure must clear, not roll back, sequence state"
        );
        let sh = lock_shared(&shared);
        assert!(sh.needs_reinit);
        assert!(!sh.initialized);
        drop(sh);
        let offsets = collect_offsets(receivers);
        assert!(matches!(&offsets[0], Err(KafkaError::Io { .. })));
    }

    #[tokio::test]
    async fn stale_topic_id_rejection_retries_with_the_same_sequence_and_identity() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_retries(2)
            .with_delivery_timeout(60_000);

        // First attempt was definitely rejected with UNKNOWN_TOPIC_ID (the
        // batch was not appended); the retried attempt with the refreshed topic
        // id succeeds inside the same send.
        let transport = MockTransport::new(vec![
            AttemptOutcome::Retryable {
                error: KafkaError::ProduceError(KafkaErrorCode::UNKNOWN_TOPIC_ID),
                maybe_accepted: false,
            },
            delivered(0),
        ]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;
        assert_eq!(
            transport.calls(),
            vec![(1, 0, false), (1, 0, false)],
            "a definite stale-topic rejection keeps the sequence and must not mark maybe_accepted"
        );
        assert_eq!(outcome.resolved, 1);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(1));
        let sh = lock_shared(&shared);
        assert!(
            !sh.needs_reinit,
            "a definite UNKNOWN_TOPIC_ID rejection must not reset the identity"
        );
        assert!(sh.initialized);
        drop(sh);
        let offsets = collect_offsets(receivers);
        assert_eq!(ok_offset(&offsets[0]), Some(0));
    }

    #[tokio::test]
    async fn retry_exhaustion_when_never_sent_rolls_back() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_retries(2)
            .with_delivery_timeout(60_000);

        let transport = MockTransport::new(vec![
            AttemptOutcome::Retryable {
                error: KafkaError::PartitionNotFound("t".into(), 0),
                maybe_accepted: false,
            },
            AttemptOutcome::Retryable {
                error: KafkaError::PartitionNotFound("t".into(), 0),
                maybe_accepted: false,
            },
            AttemptOutcome::Retryable {
                error: KafkaError::PartitionNotFound("t".into(), 0),
                maybe_accepted: false,
            },
        ]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;
        // retries = 2: initial attempt + two retries, each retry preceded by a
        // metadata refresh for the metadata miss.
        assert_eq!(transport.calls().len(), 3);
        assert_eq!(transport.refresh_at_send(), vec![0, 1, 2]);
        assert_eq!(transport.refreshes(), 2);
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(matches!(
            &outcome.errors[0].error,
            KafkaError::PartitionNotFound(..)
        ));
        // Definitely never sent: roll back to base, identity still usable.
        assert_eq!(seq_of(&sequences, 0), Some(0));
        let sh = lock_shared(&shared);
        assert!(!sh.needs_reinit);
        assert!(sh.initialized);
        drop(sh);
        let _ = collect_offsets(receivers);
    }

    #[tokio::test]
    async fn retries_zero_attempts_once_without_retrying() {
        // A non-idempotent producer may set retries = 0 (validate accepts it).
        let (shared, sequences) = test_shared(false, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_idempotence(false)
            .with_retries(0)
            .with_delivery_timeout(60_000);
        let transport = MockTransport::new(vec![AttemptOutcome::Retryable {
            error: KafkaError::PartitionNotFound("t".into(), 0),
            maybe_accepted: false,
        }]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;

        assert_eq!(
            transport.calls().len(),
            1,
            "retries=0 must make exactly one attempt and never retry"
        );
        assert_eq!(
            transport.refreshes(),
            0,
            "no retry follows, so no metadata refresh is requested"
        );
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(
            matches!(&outcome.errors[0].error, KafkaError::PartitionNotFound(..)),
            "the first attempt's error is reported, got {:?}",
            outcome.errors[0].error
        );
        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::PartitionNotFound(..))
        ));
    }

    #[tokio::test]
    async fn retries_one_allows_exactly_one_retry() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_retries(1)
            .with_delivery_timeout(60_000);
        let transport = MockTransport::new(vec![
            AttemptOutcome::Retryable {
                error: KafkaError::PartitionNotFound("t".into(), 0),
                maybe_accepted: false,
            },
            delivered(5),
        ]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;

        assert_eq!(
            transport.calls(),
            vec![(1, 0, false), (1, 0, false)],
            "retries=1 = initial attempt + exactly one retry"
        );
        assert_eq!(
            transport.refresh_at_send(),
            vec![0, 1],
            "the retry must be preceded by a metadata refresh"
        );
        assert_eq!(transport.refreshes(), 1);
        assert_eq!(outcome.resolved, 1);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(1));
        let offsets = collect_offsets(receivers);
        assert_eq!(ok_offset(&offsets[0]), Some(5));
    }

    #[tokio::test]
    async fn partition_not_found_and_topic_not_found_refresh_before_each_retry() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_retries(2)
            .with_delivery_timeout(60_000);
        // Both metadata-miss shapes are retried only after the metadata refresh
        // has been requested; the third attempt then succeeds.
        let transport = MockTransport::new(vec![
            AttemptOutcome::Retryable {
                error: KafkaError::PartitionNotFound("t".into(), 0),
                maybe_accepted: false,
            },
            AttemptOutcome::Retryable {
                error: KafkaError::TopicNotFound("t".into()),
                maybe_accepted: false,
            },
            delivered(9),
        ]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;

        assert_eq!(transport.calls().len(), 3);
        assert_eq!(
            transport.refresh_at_send(),
            vec![0, 1, 2],
            "each retry attempt must follow a metadata refresh"
        );
        assert_eq!(transport.refreshes(), 2);
        assert_eq!(outcome.resolved, 1);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(1));
        let offsets = collect_offsets(receivers);
        assert_eq!(ok_offset(&offsets[0]), Some(9));
    }

    #[tokio::test]
    async fn aggregate_failure_with_retries_zero_does_not_send_a_second_attempt() {
        let (shared, sequences) = test_shared(true, false);
        let (mut task, receivers) = make_task(&shared, &sequences, &["v"], false);
        task.maybe_accepted = false;
        let config = ProducerConfig::new()
            .with_retries(0)
            .with_delivery_timeout(60_000);
        let transport = MockTransport::new(vec![]);
        let outcome = deliver_chunk_tree_with_budget(
            &transport,
            &shared,
            &sequences,
            &config,
            task,
            config.retries,
            Some(KafkaError::PartitionNotFound("t".into(), 0)),
        )
        .await;

        assert!(
            transport.calls().is_empty(),
            "the aggregated request was already the initial attempt; retries=0 allows no second send"
        );
        assert_eq!(transport.refreshes(), 0);
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(matches!(
            &outcome.errors[0].error,
            KafkaError::PartitionNotFound(..)
        ));
        assert_eq!(
            seq_of(&sequences, 0),
            Some(0),
            "a definite rejection rolls the sequence back"
        );
        assert!(!lock_shared(&shared).needs_reinit);
        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::PartitionNotFound(..))
        ));
    }

    #[tokio::test]
    async fn aggregate_failure_with_retries_one_allows_exactly_one_further_attempt() {
        let (shared, sequences) = test_shared(true, false);
        let (mut task, receivers) = make_task(&shared, &sequences, &["v"], false);
        task.maybe_accepted = false;
        let config = ProducerConfig::new()
            .with_retries(1)
            .with_delivery_timeout(60_000);
        // The aggregated attempt already failed; the single remaining retry
        // fails too, so the send reports that retry's error and does not
        // refresh metadata again (no retry follows).
        let transport = MockTransport::new(vec![AttemptOutcome::Retryable {
            error: KafkaError::ProduceError(KafkaErrorCode::NOT_LEADER_OR_FOLLOWER),
            maybe_accepted: false,
        }]);
        let outcome = deliver_chunk_tree_with_budget(
            &transport,
            &shared,
            &sequences,
            &config,
            task,
            config.retries,
            Some(KafkaError::ProduceError(
                KafkaErrorCode::LEADER_NOT_AVAILABLE,
            )),
        )
        .await;

        assert_eq!(
            transport.calls().len(),
            1,
            "one initial aggregate attempt + exactly one retry = two sends total"
        );
        assert_eq!(
            transport.refreshes(),
            0,
            "no refresh after the last allowed attempt"
        );
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(matches!(
            &outcome.errors[0].error,
            KafkaError::ProduceError(code) if *code == KafkaErrorCode::NOT_LEADER_OR_FOLLOWER
        ));
        assert_eq!(seq_of(&sequences, 0), Some(0));
        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::NOT_LEADER_OR_FOLLOWER
        ));
    }

    #[tokio::test]
    async fn aggregate_ambiguous_failure_with_retries_zero_marks_reinit_without_retry() {
        let (shared, sequences) = test_shared(true, false);
        let (mut task, receivers) = make_task(&shared, &sequences, &["v"], false);
        task.maybe_accepted = true;
        let config = ProducerConfig::new()
            .with_retries(0)
            .with_delivery_timeout(60_000);
        let transport = MockTransport::new(vec![]);
        let outcome = deliver_chunk_tree_with_budget(
            &transport,
            &shared,
            &sequences,
            &config,
            task,
            config.retries,
            Some(KafkaError::RequestTimeout),
        )
        .await;

        assert!(transport.calls().is_empty());
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(matches!(
            &outcome.errors[0].error,
            KafkaError::RequestTimeout
        ));
        // The aggregated attempt may have reached the broker: the sequence
        // must never be reused and the identity must be re-initialized.
        assert!(
            seq_of(&sequences, 0).is_none(),
            "an ambiguous failure must clear, not roll back, sequence state"
        );
        let sh = lock_shared(&shared);
        assert!(sh.needs_reinit);
        assert!(!sh.initialized);
        drop(sh);
        let offsets = collect_offsets(receivers);
        assert!(matches!(&offsets[0], Err(KafkaError::RequestTimeout)));
    }

    #[tokio::test]
    async fn split_too_large_retry_entry_splits_without_resending_the_root() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["left", "right"], false);
        assert_eq!(seq_of(&sequences, 0), Some(2));
        let config = ProducerConfig::new()
            .with_retries(0)
            .with_delivery_timeout(60_000);
        // The aggregated request already rejected the root with
        // MESSAGE_TOO_LARGE; the retry entry splits it straight into the two
        // fresh halves (each gets one attempt when retries=0) without sending
        // the oversized batch again.
        let transport = MockTransport::new(vec![delivered(10), delivered(11)]);
        let outcome = split_and_deliver(&transport, &shared, &sequences, &config, task).await;

        assert_eq!(
            transport.calls(),
            vec![(1, 0, false), (1, 1, false)],
            "the oversized root must not be sent again"
        );
        assert_eq!(outcome.resolved, 2);
        assert!(outcome.errors.is_empty());
        assert_eq!(seq_of(&sequences, 0), Some(2));
        let offsets = collect_offsets(receivers);
        assert_eq!(
            offsets.iter().map(ok_offset).collect::<Vec<_>>(),
            vec![Some(10), Some(11)]
        );
    }

    #[tokio::test]
    async fn refresh_timeout_keeps_original_error_and_respects_deadline() {
        let (shared, sequences) = test_shared(true, false);
        let (mut task, receivers) = make_task(&shared, &sequences, &["v"], false);
        task.maybe_accepted = false;
        // Long enough that the first backoff (100-200 ms) leaves time for the
        // refresh; the mock refresh then blocks until the chunk deadline.
        let config = ProducerConfig::new()
            .with_retries(5)
            .with_delivery_timeout(450);
        let transport = MockTransport::new(vec![AttemptOutcome::Retryable {
            error: KafkaError::PartitionNotFound("t".into(), 0),
            maybe_accepted: false,
        }])
        .with_refresh(MockRefresh::HangUntilDeadline);
        let started = Instant::now();
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;
        let elapsed = started.elapsed();

        assert_eq!(
            transport.calls().len(),
            1,
            "the expired deadline prevents another attempt"
        );
        assert_eq!(
            transport.refreshes(),
            1,
            "one deadline-bounded refresh was attempted before the retry"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "the refresh must be cut off by the chunk deadline, took {elapsed:?}"
        );
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(
            matches!(&outcome.errors[0].error, KafkaError::PartitionNotFound(..)),
            "a timed-out refresh must keep the original produce error, got {:?}",
            outcome.errors[0].error
        );
        assert_eq!(seq_of(&sequences, 0), Some(0), "never sent -> rollback");
        assert!(!lock_shared(&shared).needs_reinit);
        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::PartitionNotFound(..))
        ));
    }

    #[tokio::test]
    async fn identity_broken_failure_marks_reinit_and_fails_transaction() {
        let (shared, sequences) = test_shared(true, true);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], true);
        let transport = MockTransport::new(vec![AttemptOutcome::IdentityBroken(
            KafkaError::ProduceError(KafkaErrorCode::PRODUCER_FENCED),
        )]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;
        assert_eq!(outcome.resolved, 1);
        let sh = lock_shared(&shared);
        assert!(sh.needs_reinit);
        assert!(!sh.initialized);
        assert!(matches!(
            sh.txn_fatal,
            Some(KafkaError::ProduceError(code)) if code == KafkaErrorCode::PRODUCER_FENCED
        ));
        drop(sh);
        assert!(seq_of(&sequences, 0).is_none());
        let offsets = collect_offsets(receivers);
        assert!(matches!(&offsets[0], Err(KafkaError::ProduceError(_))));
    }

    #[tokio::test]
    async fn stale_generation_chunk_fails_without_touching_new_identity() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let old_generation = task.generation;
        // Simulate an identity reset after the chunk was reserved.
        {
            let mut sh = lock_shared(&shared);
            sh.generation = old_generation + 1;
            sh.producer_id = 43;
            sh.producer_epoch = 8;
        }
        let transport = MockTransport::new(vec![delivered(1)]);
        let outcome =
            deliver_chunk_tree(&transport, &shared, &sequences, &test_config(), task).await;
        assert!(
            transport.calls().is_empty(),
            "a stale chunk must never be sent under a newer identity"
        );
        assert_eq!(outcome.resolved, 1);
        assert_eq!(outcome.errors.len(), 1);
        let offsets = collect_offsets(receivers);
        assert!(matches!(
            &offsets[0],
            Err(KafkaError::ProduceError(code)) if *code == KafkaErrorCode::UNKNOWN_PRODUCER_ID
        ));
    }

    // ------------------------------------------------------------------
    // Request construction
    // ------------------------------------------------------------------

    #[test]
    fn record_batch_applies_compression_identity_and_transactional_bit() {
        let config = ProducerConfig::new().with_compression(CompressionType::Gzip);
        let records = vec![
            record("a").with_key(Bytes::from_static(b"k")),
            record("b").with_timestamp(1234),
        ];
        let batch = build_record_batch(&records, &config, 11, &identity(true)).expect("batch");
        assert_eq!(batch.compression_type(), CompressionType::Gzip);
        assert_eq!(
            batch.attributes & attributes::COMPRESSION_MASK,
            CompressionType::Gzip.to_bits()
        );
        assert_eq!(batch.records.len(), 2);
        assert_eq!(batch.producer_id, 42);
        assert_eq!(batch.producer_epoch, 7);
        assert_eq!(batch.base_sequence, 11);
        assert_eq!(batch.attributes & attributes::TRANSACTIONAL, 0);

        let mut transactional = identity(true);
        transactional.transactional = true;
        let tx_batch = build_record_batch(&records, &config, 0, &transactional).expect("txn batch");
        assert_ne!(tx_batch.attributes & attributes::TRANSACTIONAL, 0);
        assert_eq!(
            tx_batch.attributes & attributes::COMPRESSION_MASK,
            CompressionType::Gzip.to_bits()
        );
    }

    #[test]
    fn extreme_timestamps_do_not_overflow_timestamp_delta() {
        let records = vec![
            record("a").with_timestamp(i64::MIN),
            record("b").with_timestamp(i64::MAX),
            record("c").with_timestamp(0),
        ];
        let batch = build_record_batch(&records, &ProducerConfig::new(), 0, &identity(false))
            .expect("batch with extreme timestamps must not panic");
        assert_eq!(batch.first_timestamp, i64::MIN);
        assert_eq!(batch.max_timestamp, i64::MAX);
        assert_eq!(batch.records[0].timestamp_delta, 0);
        assert_eq!(batch.records[1].timestamp_delta, i64::MAX);
    }

    #[test]
    fn compression_none_leaves_attributes_clean() {
        let config = ProducerConfig::new();
        let batch = build_record_batch(&[record("v")], &config, 0, &identity(false)).unwrap();
        assert_eq!(batch.compression_type(), CompressionType::None);
        assert_eq!(batch.attributes & attributes::COMPRESSION_MASK, 0);
        // Non-idempotent batches must not attach an identity: they keep the
        // RecordBatch defaults.
        assert_eq!(batch.producer_id, -1);
        assert_eq!(batch.base_sequence, -1);
    }

    #[test]
    fn empty_batch_is_an_invalid_configuration() {
        let err = build_record_batch(&[], &ProducerConfig::new(), 0, &identity(true)).unwrap_err();
        assert!(matches!(err, KafkaError::InvalidConfiguration(_)));
    }

    #[test]
    fn produce_request_aggregates_multiple_topics_and_partitions() {
        let config = ProducerConfig::new().with_max_batch_bytes(1024);
        let mut payloads = vec![
            payload("topic-a", 0, "a0"),
            payload("topic-a", 2, "a2"),
            payload("topic-b", 1, "b1"),
        ];
        payloads[1].base_sequence = 5;
        let topic_ids = HashMap::from([
            ("topic-a".to_string(), Uuid::from_u128(1)),
            ("topic-b".to_string(), Uuid::from_u128(2)),
        ]);
        let request = build_produce_request(&config, &identity(true), None, &topic_ids, &payloads)
            .expect("request");

        assert_eq!(request.acks, -1, "idempotence forces acks=-1");
        assert_eq!(request.transactional_id, None);
        assert_eq!(request.topic_data.len(), 2, "one entry per topic");

        let topic_a = request
            .topic_data
            .iter()
            .find(|t| t.name == "topic-a")
            .expect("topic-a");
        assert_eq!(topic_a.topic_id, Uuid::from_u128(1));
        assert_eq!(topic_a.partition_data.len(), 2);
        assert_eq!(topic_a.partition_data[0].index, 0);
        assert_eq!(topic_a.partition_data[1].index, 2);
        assert_eq!(
            topic_a.partition_data[1]
                .records
                .as_ref()
                .unwrap()
                .base_sequence,
            5
        );

        let topic_b = request
            .topic_data
            .iter()
            .find(|t| t.name == "topic-b")
            .expect("topic-b");
        assert_eq!(topic_b.partition_data.len(), 1);
        assert_eq!(topic_b.partition_data[0].index, 1);
    }

    #[test]
    fn produce_request_respects_explicit_acks_and_transactional_id() {
        let config = ProducerConfig::new().with_idempotence(false).with_acks(1);
        let topic_ids = HashMap::from([("t".to_string(), Uuid::nil())]);
        let mut txn_identity = identity(false);
        txn_identity.transactional = true;
        let request = build_produce_request(
            &config,
            &txn_identity,
            Some("txn-1"),
            &topic_ids,
            &[payload("t", 0, "v")],
        )
        .expect("request");
        assert_eq!(request.acks, 1);
        assert_eq!(request.transactional_id.as_deref(), Some("txn-1"));

        let batch = request.topic_data[0].partition_data[0]
            .records
            .as_ref()
            .unwrap();
        assert_ne!(batch.attributes & attributes::TRANSACTIONAL, 0);
        // Non-idempotent producers must not attach a producer id.
        assert_eq!(batch.producer_id, -1);
    }

    #[test]
    fn parse_partition_results_handles_names_and_topic_ids() {
        let topic_ids = HashMap::from([("by-id".to_string(), Uuid::from_u128(9))]);
        let response = ProduceResponse {
            responses: vec![
                TopicProduceResponse {
                    name: "by-name".to_string(),
                    partition_responses: vec![PartitionProduceResponse {
                        index: 0,
                        error_code: 0,
                        base_offset: 10,
                        log_append_time_ms: 5,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                TopicProduceResponse {
                    topic_id: Uuid::from_u128(9),
                    partition_responses: vec![PartitionProduceResponse {
                        index: 3,
                        error_code: 6,
                        base_offset: -1,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let results = parse_partition_results(&response, &topic_ids);
        let named = results.get(&("by-name".to_string(), 0)).expect("named");
        assert_eq!(named.error_code, 0);
        assert_eq!(named.base_offset, 10);
        assert_eq!(named.timestamp, 5);
        let by_id = results.get(&("by-id".to_string(), 3)).expect("by id");
        assert_eq!(by_id.error_code, 6);
    }

    #[test]
    fn retry_attempt_resolves_the_topic_id_from_refreshed_metadata() {
        let old_id = Uuid::from_u128(0x01);
        let new_id = Uuid::from_u128(0x02);
        let dispatch_ids = HashMap::from([("orders".to_string(), old_id)]);
        let config = ProducerConfig::new();

        // First attempt: metadata still holds the old topic id (pinned cache).
        let first_ids = attempt_topic_ids("orders", Some(old_id), &dispatch_ids);
        let first = build_produce_request(
            &config,
            &identity(true),
            None,
            &first_ids,
            &[payload("orders", 0, "v")],
        )
        .expect("first produce request");
        assert_eq!(first.topic_data.len(), 1);
        assert_eq!(first.topic_data[0].topic_id, old_id);
        assert_eq!(first.topic_data[0].name, "orders");

        // The broker rejects the stale id with a retryable error; metadata is
        // refreshed, and the retry attempt resolves the new topic id.
        let retry_ids = attempt_topic_ids("orders", Some(new_id), &dispatch_ids);
        let retry = build_produce_request(
            &config,
            &identity(true),
            None,
            &retry_ids,
            &[payload("orders", 0, "v")],
        )
        .expect("retry produce request");
        assert_eq!(
            retry.topic_data[0].topic_id, new_id,
            "the retry must carry the recreated topic's new id"
        );
        assert_ne!(retry.topic_data[0].topic_id, old_id);
        assert_eq!(
            retry.topic_data[0].partition_data[0].index, 0,
            "the partition payload is unchanged"
        );

        // The response keyed by the new id maps back to the local partition, so
        // the retried batch can be acknowledged in the same send.
        let response = ProduceResponse {
            responses: vec![TopicProduceResponse {
                topic_id: new_id,
                partition_responses: vec![PartitionProduceResponse {
                    index: 0,
                    error_code: 0,
                    base_offset: 0,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let results = parse_partition_results(&response, &retry_ids);
        let result = results
            .get(&("orders".to_string(), 0))
            .expect("the new-id response must map to the local partition");
        assert_eq!(result.error_code, 0);
        assert_eq!(result.base_offset, 0);
    }

    #[test]
    fn attempt_topic_ids_falls_back_to_dispatch_ids_and_then_nil() {
        let dispatch_id = Uuid::from_u128(7);
        let dispatch = HashMap::from([("orders".to_string(), dispatch_id)]);
        let refreshed_id = Uuid::from_u128(8);

        assert_eq!(
            attempt_topic_ids("orders", Some(refreshed_id), &dispatch).get("orders"),
            Some(&refreshed_id),
            "current metadata wins over the dispatch-time id"
        );
        assert_eq!(
            attempt_topic_ids("orders", None, &dispatch).get("orders"),
            Some(&dispatch_id),
            "a metadata miss falls back to the dispatch-time id"
        );
        assert_eq!(
            attempt_topic_ids("missing", None, &dispatch).get("missing"),
            Some(&Uuid::nil()),
            "no metadata and no dispatch id keeps the nil-UUID default"
        );
    }

    // ------------------------------------------------------------------
    // Dispatch grouping / leader errors / deadlines
    // ------------------------------------------------------------------

    #[test]
    fn group_by_broker_aggregates_all_partitions_per_broker() {
        let broker_a: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        let broker_b: SocketAddr = "127.0.0.1:9093".parse().unwrap();
        let groups = group_by_broker(vec![
            (("topic-a".to_string(), 0), broker_a),
            (("topic-b".to_string(), 1), broker_a),
            (("topic-a".to_string(), 2), broker_b),
            (("topic-c".to_string(), 0), broker_a),
            (("topic-b".to_string(), 0), broker_b),
        ]);
        assert_eq!(groups.len(), 2, "one group (request) per broker");
        let a = groups.get(&broker_a).expect("broker a group");
        assert_eq!(
            a,
            &vec![
                ("topic-a".to_string(), 0),
                ("topic-b".to_string(), 1),
                ("topic-c".to_string(), 0),
            ],
            "all of broker A's topic-partitions share one request, in order"
        );
        let b = groups.get(&broker_b).expect("broker b group");
        assert_eq!(
            b,
            &vec![("topic-a".to_string(), 2), ("topic-b".to_string(), 0)]
        );
    }

    #[test]
    fn leader_errors_are_recognized_for_direct_refresh() {
        for code in [
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER,
            KafkaErrorCode::LEADER_NOT_AVAILABLE,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            KafkaErrorCode::FENCED_LEADER_EPOCH,
            KafkaErrorCode::UNKNOWN_LEADER_EPOCH,
        ] {
            assert!(
                is_leader_error(&KafkaError::ProduceError(code)),
                "{code:?} is a leader error"
            );
        }
        assert!(is_leader_error(&KafkaError::PartitionNotFound(
            "t".into(),
            0
        )));
        assert!(!is_leader_error(&KafkaError::ProduceError(
            KafkaErrorCode::INVALID_RECORD
        )));
        assert!(!is_leader_error(&KafkaError::RequestTimeout));
        assert!(!is_leader_error(&KafkaError::io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "reset",
        ))));
    }

    #[test]
    fn retry_metadata_refresh_predicate_covers_stale_metadata_failures() {
        for error in [
            KafkaError::PartitionNotFound("t".into(), 0),
            KafkaError::TopicNotFound("t".into()),
            KafkaError::ProduceError(KafkaErrorCode::UNKNOWN_TOPIC_ID),
            KafkaError::ProduceError(KafkaErrorCode::INCONSISTENT_TOPIC_ID),
            KafkaError::ProduceError(KafkaErrorCode::LEADER_NOT_AVAILABLE),
            KafkaError::ProduceError(KafkaErrorCode::NOT_LEADER_OR_FOLLOWER),
            KafkaError::ProduceError(KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION),
            KafkaError::ProduceError(KafkaErrorCode::REQUEST_TIMED_OUT),
            KafkaError::ProduceError(UNKNOWN_SERVER_ERROR),
            KafkaError::ConnectionClosed,
            KafkaError::RequestTimeout,
            KafkaError::io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset",
            )),
        ] {
            assert!(
                needs_metadata_refresh_before_retry(&error),
                "{error:?} must force a metadata refresh before retrying"
            );
        }
        for error in [
            KafkaError::ProduceError(KafkaErrorCode::INVALID_RECORD),
            KafkaError::ProduceError(KafkaErrorCode::MESSAGE_TOO_LARGE),
            KafkaError::ProduceError(KafkaErrorCode::REBALANCE_IN_PROGRESS),
            KafkaError::InvalidConfiguration("bad".into()),
            KafkaError::UnsupportedApi(35),
            KafkaError::io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frame too large",
            )),
        ] {
            assert!(
                !needs_metadata_refresh_before_retry(&error),
                "{error:?} must not force a metadata refresh"
            );
        }
    }

    #[tokio::test]
    async fn deadline_expired_before_any_send_rolls_back() {
        let (shared, sequences) = test_shared(true, false);
        let (task, receivers) = make_task(&shared, &sequences, &["v"], false);
        let config = ProducerConfig::new()
            .with_retries(3)
            .with_delivery_timeout(20);
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        let transport = MockTransport::new(vec![]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;
        assert!(
            transport.calls().is_empty(),
            "an already-expired chunk must not be sent"
        );
        assert_eq!(outcome.resolved, 1);
        assert_eq!(seq_of(&sequences, 0), Some(0), "never sent -> rollback");
        assert!(
            !lock_shared(&shared).needs_reinit,
            "definitely-not-sent expiry keeps the identity"
        );
        let offsets = collect_offsets(receivers);
        assert!(matches!(&offsets[0], Err(KafkaError::RequestTimeout)));
    }

    #[tokio::test]
    async fn deadline_expired_after_possible_accept_marks_reinit() {
        let (shared, sequences) = test_shared(true, false);
        let (mut task, receivers) = make_task(&shared, &sequences, &["v"], false);
        task.maybe_accepted = true;
        let config = ProducerConfig::new()
            .with_retries(3)
            .with_delivery_timeout(20);
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        let transport = MockTransport::new(vec![]);
        let outcome = deliver_chunk_tree(&transport, &shared, &sequences, &config, task).await;
        assert!(transport.calls().is_empty(), "expired chunk is not retried");
        assert_eq!(outcome.resolved, 1);
        assert!(
            seq_of(&sequences, 0).is_none(),
            "a possibly-accepted failure must not roll back the sequence"
        );
        assert!(lock_shared(&shared).needs_reinit);
        let offsets = collect_offsets(receivers);
        assert!(matches!(&offsets[0], Err(KafkaError::RequestTimeout)));
    }

    // ------------------------------------------------------------------
    // In-flight / direct
    // ------------------------------------------------------------------

    #[test]
    fn inflight_limits_are_per_broker() {
        let broker_a: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        let broker_b: SocketAddr = "127.0.0.1:9093".parse().unwrap();
        let inflight = BrokerInflight::new(2);
        assert_eq!(inflight.max_per_broker(), 2);

        let first = inflight.try_acquire(broker_a).expect("first permit");
        let second = inflight.try_acquire(broker_a).expect("second permit");
        assert!(
            inflight.try_acquire(broker_a).is_none(),
            "third request to the same broker must be rejected"
        );
        assert_eq!(inflight.available(broker_a), 0);
        // A separate broker has its own budget.
        assert!(inflight.try_acquire(broker_b).is_some());

        drop(first);
        assert_eq!(inflight.available(broker_a), 1);
        assert!(inflight.try_acquire(broker_a).is_some());
        drop(second);
    }

    #[test]
    fn direct_send_reserves_exactly_one_sequence() {
        let (shared, sequences) = test_shared(true, false);
        let key = ("t".to_string(), 0);
        let first = reserve_identity_and_sequences(&shared, &sequences, &[(key.clone(), 1)], false)
            .expect("identity ready");
        assert_eq!(first.ranges, vec![(0, true)]);
        assert_eq!(first.identity.producer_id, 42);
        let second =
            reserve_identity_and_sequences(&shared, &sequences, &[(key.clone(), 1)], false)
                .expect("identity ready");
        assert_eq!(second.ranges, vec![(1, true)]);
        assert_eq!(seq_of(&sequences, 0), Some(2));
    }

    #[test]
    fn direct_request_is_a_single_partition_single_record_request() {
        // `send_direct` builds exactly one payload with one record and uses
        // the configured acks when idempotence is disabled; there is no
        // batching or retry wrapper around it.
        let config = ProducerConfig::new().with_idempotence(false).with_acks(1);
        let topic_ids = HashMap::from([("t".to_string(), Uuid::nil())]);
        let request = build_produce_request(
            &config,
            &identity(false),
            None,
            &topic_ids,
            &[payload("t", 2, "direct")],
        )
        .expect("direct request");
        assert_eq!(request.acks, 1);
        assert_eq!(request.topic_data.len(), 1);
        assert_eq!(request.topic_data[0].partition_data.len(), 1);
        assert_eq!(request.topic_data[0].partition_data[0].index, 2);
        let batch = request.topic_data[0].partition_data[0]
            .records
            .as_ref()
            .expect("batch");
        assert_eq!(batch.records.len(), 1);
        assert_eq!(request.transactional_id, None);
    }

    #[test]
    fn batch_preserves_key_and_headers() {
        let config = ProducerConfig::new();
        let record = ProducerRecord {
            topic: "t".into(),
            partition: None,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(b"v1")),
            timestamp: Some(1000),
            headers: vec![Header {
                key: "h1".into(),
                value: Bytes::from_static(b"hv1"),
            }],
        };
        let batch = build_record_batch(&[record], &config, 0, &identity(false)).unwrap();
        let r0 = &batch.records[0];
        assert_eq!(r0.key.as_deref(), Some(&b"k1"[..]));
        assert_eq!(r0.value.as_deref(), Some(&b"v1"[..]));
        assert_eq!(r0.headers[0].key, "h1");
        assert_eq!(r0.headers[0].value.as_deref(), Some(&b"hv1"[..]));
    }

    #[test]
    fn batch_encodes_tombstone_as_null_value_on_the_wire() {
        use kafka_client_protocol_core::Message;

        let config = ProducerConfig::new();
        let records = vec![
            // key + null value (tombstone)
            ProducerRecord::tombstone("t").with_key(Bytes::from_static(b"k")),
            // key + explicit zero-length value
            ProducerRecord::new("t", Bytes::new()).with_key(Bytes::from_static(b"k")),
            // normal value
            ProducerRecord::new("t", Bytes::from_static(b"v")),
        ];
        let batch = build_record_batch(&records, &config, 0, &identity(false)).unwrap();

        // Producer-side records keep the null/empty distinction.
        assert_eq!(
            batch.records[0].value, None,
            "tombstone record has no value"
        );
        assert_eq!(
            batch.records[1].value,
            Some(Bytes::new()),
            "empty value stays Some(empty)"
        );
        assert_eq!(batch.records[2].value.as_deref(), Some(&b"v"[..]));

        // Encode -> decode through the Kafka record-batch wire format. A null
        // value is encoded as length -1 and must decode back to None; if the
        // producer had substituted an empty value (length 0) this would come
        // back as Some(empty).
        let mut buf = bytes::BytesMut::new();
        batch.encode(&mut buf, 0).expect("encode batch");
        let mut wire = buf.freeze();
        let decoded = RecordBatch::decode(&mut wire, 0).expect("decode batch");
        assert!(wire.is_empty(), "the whole batch must be consumed");
        assert_eq!(decoded.records.len(), 3);
        assert_eq!(decoded.records[0].key.as_deref(), Some(&b"k"[..]));
        assert_eq!(
            decoded.records[0].value, None,
            "tombstone must round-trip as null, not as an empty value"
        );
        assert_eq!(
            decoded.records[1].key.as_deref(),
            Some(&b"k"[..]),
            "empty-value record keeps its key"
        );
        assert_eq!(
            decoded.records[1].value,
            Some(Bytes::new()),
            "zero-length value must round-trip as Some(empty)"
        );
        assert_eq!(decoded.records[2].value.as_deref(), Some(&b"v"[..]));
    }
}
