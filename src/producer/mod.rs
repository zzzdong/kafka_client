//! Producer — high-level Kafka message producer.
//!
//! # Architecture
//!
//! ```text
//! Producer::send / send_batch / send_direct
//!   → bounded command channel (backpressure at the command level)
//!     → Producer actor (single owner of mutable state)
//!        ├─ Accumulator: bounded buffer, record↔delivery pairing, chunk assembly
//!        ├─ TxnManager: producer id/epoch, sequences, transaction state machine
//!        └─ Broker dispatcher: groups ready chunks per leader, enforces per-broker
//!           in-flight limits and spawns independent I/O tasks
//!              → per-broker ProduceRequest with multiple topic-partitions
//!              → retry / MESSAGE_TOO_LARGE split-tree / enqueue-anchored deadline
//!              → Completion messages → resolve deliveries, flush barriers, next batch
//! ```
//!
//! **Data plane:** the actor never performs `ProduceRequest` I/O inline; it only
//! builds requests and spawns tasks. A slow broker can therefore delay its own
//! partitions and an explicit `flush`, but it cannot block buffering or I/O for
//! other brokers.
//!
//! **Control plane:** `InitProducerId`, coordinator lookup,
//! `AddPartitionsToTxn`, `TxnOffsetCommit`, `AddOffsetsToTxn` and `EndTxn` are
//! still executed on the actor thread with `timeout_at(deadline)` bounds (the
//! wait is bounded by `delivery_timeout_ms`). While such a call runs, new
//! commands queue in the bounded command channel; data-plane completions queue
//! in the completion channel and are drained afterwards. This is a known
//! limitation of the current actor design (see the remediation report). These
//! control RPCs use `max(1, retries)` total attempts, which differs from the
//! data-path retry contract described below (see
//! [`ProducerConfig::retries`]).
//!
//! # Backpressure and bounded memory
//!
//! `send`/`send_batch` record their submission time at command entry and
//! append a [`PendingAdmission`] (at most one at a time, so the command channel
//! itself provides backpressure). The actor admits pending sends as buffer
//! budget becomes available while continuing to process completions and timer
//! deadlines, so a full buffer never blocks the actor's own progress. The
//! budget (`buffer_memory`/`buffer_records`) covers admitted records; a single
//! send that can never fit fails fast with `KafkaError::BufferLimitExceeded`.
//!
//! # Delivery timeout
//!
//! `delivery_timeout_ms` is measured from command submission, so waiting for
//! buffer budget, a free partition slot, a leader or retries all count against
//! the record's deadline. A deadline timer wakes the actor even when the linger
//! interval is much longer, expiring buffered, backlogged, pending and direct
//! records with `KafkaError::RequestTimeout`. For an attempt already in flight,
//! the retry tree also stops at the deadline: it reports the last retryable
//! failure (a failed or timed-out metadata refresh never replaces it), or
//! `KafkaError::RequestTimeout` when no attempt was made.
//!
//! # Retries and stale metadata
//!
//! [`ProducerConfig::retries`] counts retries **after** the initial attempt:
//! `0` means a failed record is attempted once and never retried, `1` allows
//! exactly one retry. For buffered sends the aggregated per-broker
//! `ProduceRequest` is the initial attempt; failed partitions enter the
//! per-partition retry tree with up to `retries` further attempts, while each
//! `MESSAGE_TOO_LARGE` half starts a fresh initial-attempt-plus-retries budget.
//! `send_direct` never retries. `retries = 0` is rejected for idempotent
//! producers, whose default `i32::MAX` is bounded by `delivery_timeout_ms`.
//!
//! When a retryable failure indicates stale metadata (`PartitionNotFound` /
//! `TopicNotFound`, or broker codes such as `UNKNOWN_TOPIC_ID`,
//! `INCONSISTENT_TOPIC_ID`, `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`),
//! the retry tree backs off, forces one deadline-bounded metadata refresh
//! before the next attempt, and re-resolves the topic id and leader from the
//! refreshed cache. A failed or timed-out refresh never replaces the original
//! produce error. The retry tree only refreshes before an attempt that will
//! actually follow; the aggregated first-round refresh is best-effort even
//! when `retries = 0`, so the next send can route with fresh metadata.
//!
//! # Failure / sequence safety
//!
//! * Only failures that definitely did not append (`MESSAGE_TOO_LARGE`,
//!   non-retriable broker rejection, local build/leader failure) roll a
//!   partition's sequence back to its base.
//! * Ambiguous failures (timeout, connection loss, retry exhaustion) and
//!   identity errors (`UNKNOWN_PRODUCER_ID`, `PRODUCER_FENCED`,
//!   `INVALID_PRODUCER_EPOCH`, `OUT_OF_ORDER_SEQUENCE_NUMBER`, a first-attempt
//!   `DUPLICATE_SEQUENCE_NUMBER`) never reuse the sequence: the identity is
//!   marked for re-initialization, and transactional producers become fatal
//!   (commit fails, abort required).
//! * Transactional record failures are remembered by enqueue sequence; `flush`,
//!   `commit`, `close` report the first failure of a record submitted before
//!   them, and a transactional record failure makes `commit` fail so a partial
//!   transaction can never be committed.
//! * `MESSAGE_TOO_LARGE` splits a batch into a serial left-then-right tree; the
//!   right half is never sent when the left half fails.
//!
//! # Transaction concurrency semantics
//!
//! From the moment a `commit_transaction` or `abort_transaction` command is
//! processed until its `EndTxn` result is returned, new `send`,
//! `send_batch` and `send_direct` calls are rejected with
//! `KafkaError::InvalidTransactionState`; `begin_transaction` and a second
//! commit/abort are rejected the same way, and `close` returns
//! `InvalidTransactionState` (a pending implicit shutdown waits for the
//! transaction operation to finish). The barrier covers every record accepted
//! before the command (including pending admissions); `abort` discards pending
//! admissions, buffered records, dispatch backlog and unsent direct requests,
//! and waits for in-flight requests before `EndTxn(abort)`.
//!
//! Public types live in this module and are re-exported from the crate root;
//! the implementation is split into focused submodules so each concern
//! (configuration, buffering, wire construction and I/O, retry policy,
//! transactions) can be read and tested in isolation.

mod accumulator;
mod broker;
mod config;
mod retry;
mod router;
mod txn;

pub use config::ProducerConfig;
pub use router::{PartitionRouter, PartitionRouting};

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::error::{KafkaError, Result};

use accumulator::{
    Accumulator, BufferBudget, DeliveryResult, PartitionKey, ReserveOutcome, record_wire_size,
};
use broker::{
    BrokerInflight, ChunkTask, Completion, DirectJob, FailedChunk, FailureClass,
    MAX_LEADER_LOOKUP_ATTEMPTS, PartitionPayload, apply_failure,
};
use retry::delivery_deadline;
use txn::{ReservedSequences, TxnManager, reserve_identity_and_sequences};

/// At most one send may wait for buffer budget at a time; while it waits, new
/// commands stay in the bounded command channel (backpressure). Keeping the
/// pending admission small also bounds the memory held outside the buffer
/// budget (one batch, which was validated against `buffer_memory`).
const MAX_PENDING_ADMISSIONS: usize = 1;

// ===========================================================================
// Public record types
// ===========================================================================

/// Message header.
#[derive(Debug, Clone)]
pub struct Header {
    pub key: String,
    pub value: Bytes,
}

/// Producer record.
///
/// # Tombstones (null values)
///
/// `value` is an `Option<Bytes>`:
///
/// * `Some(bytes)` produces a normal record with that value;
/// * `None` produces a **tombstone** — a record whose value is null on the
///   wire (Kafka encodes the value length as `-1`). A tombstone is *not* the
///   same as an empty value (`Some(Bytes::new())`, encoded with length `0`).
///   Compacted topics use tombstones to delete the current value of a key, so
///   a tombstone is normally produced together with a key.
///
/// Build a tombstone with [`ProducerRecord::tombstone`] (or clear the value of
/// an existing record with [`without_value`](Self::without_value)):
///
/// ```ignore
/// let delete = ProducerRecord::tombstone("users").with_key("user-42");
/// producer.send(delete).await?;
/// ```
///
/// [`ProducerRecord::new`] keeps accepting a plain value (`Bytes` or
/// `impl Into<Bytes>` through [`with_value`](Self::with_value)) for existing
/// callers.
#[derive(Debug, Clone)]
pub struct ProducerRecord {
    pub topic: String,
    pub partition: Option<i32>,
    pub key: Option<Bytes>,
    /// Record value; `None` is a tombstone (null value on the wire).
    pub value: Option<Bytes>,
    pub timestamp: Option<i64>,
    pub headers: Vec<Header>,
}

impl ProducerRecord {
    /// Create a record with a value.
    ///
    /// The value parameter is `Bytes` (as in previous releases) so existing
    /// callers that pass `"...".into()` keep compiling. Use
    /// [`tombstone`](Self::tombstone) to produce a null value, or
    /// [`with_value`](Self::with_value) to set an `impl Into<Bytes>`.
    pub fn new(topic: impl Into<String>, value: Bytes) -> Self {
        Self {
            topic: topic.into(),
            partition: None,
            key: None,
            value: Some(value),
            timestamp: None,
            headers: Vec::new(),
        }
    }

    /// Create a tombstone record: a record with a null value.
    ///
    /// Kafka encodes the value as `-1` (null), which is how compacted topics
    /// delete the current value for a key. Combine with
    /// [`with_key`](Self::with_key) so the tombstone targets a specific key.
    pub fn tombstone(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            partition: None,
            key: None,
            value: None,
            timestamp: None,
            headers: Vec::new(),
        }
    }

    /// Set the record value (`Some(value)`).
    ///
    /// Accepts anything that converts into [`Bytes`] (`Bytes`, `Vec<u8>`,
    /// `String`, `&'static str`, ...).
    pub fn with_value(mut self, value: impl Into<Bytes>) -> Self {
        self.value = Some(value.into());
        self
    }

    /// Clear the record value, turning this record into a tombstone.
    pub fn without_value(mut self) -> Self {
        self.value = None;
        self
    }

    /// Set the record key.
    pub fn with_key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn with_partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    pub fn with_timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    pub fn with_headers(mut self, headers: Vec<Header>) -> Self {
        self.headers = headers;
        self
    }

    /// Whether this record is a tombstone (null value).
    pub fn is_tombstone(&self) -> bool {
        self.value.is_none()
    }
}

/// Metadata for a successfully delivered record.
#[derive(Debug, Clone)]
pub struct RecordMetadata {
    pub topic: String,
    pub partition: i32,
    /// Broker-assigned offset, or `-1` for `acks = 0` (no response) and for
    /// duplicate-sequence acknowledgements.
    pub offset: i64,
    pub timestamp: i64,
}

/// Handle to the delivery outcome of one record submitted through
/// [`Producer::send_batch`].
///
/// `send_batch` returns one handle per input record, in the same order. A
/// handle resolves once the batch that contains its record has been flushed
/// (explicitly via [`Producer::flush`] / [`Producer::close`], when the buffer
/// reaches `batch_size`, or on the next `linger_ms` tick). It yields the
/// record's [`RecordMetadata`] on success, or the error that prevented
/// delivery.
///
/// Every handle always resolves: a failed flush, a missing partition leader, a
/// transaction abort that discards the buffer, a delivery-timeout expiry or a
/// shut-down producer all resolve the affected handles with an error instead
/// of only logging a warning. A handle dropped before it resolves does not
/// cancel delivery; its outcome is simply not observed.
///
/// `RecordDelivery` implements [`Future`], so it can be awaited directly:
///
/// ```ignore
/// let deliveries = producer.send_batch(records).await?;
/// producer.flush().await?;
/// for delivery in deliveries {
///     let metadata = delivery.await?;
///     println!("{}[{}]@{}", metadata.topic, metadata.partition, metadata.offset);
/// }
/// ```
#[must_use = "a RecordDelivery must be awaited to observe the record's delivery result"]
pub struct RecordDelivery {
    receiver: oneshot::Receiver<DeliveryResult>,
}

impl RecordDelivery {
    /// Wait for this record to be delivered, returning its metadata.
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the producer dropped the
    /// delivery channel without reporting an outcome (e.g. the background
    /// task died).
    pub async fn await_metadata(self) -> Result<RecordMetadata> {
        self.await
    }
}

impl Future for RecordDelivery {
    type Output = Result<RecordMetadata>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = std::task::ready!(Pin::new(&mut self.receiver).poll(cx));
        Poll::Ready(result.map_err(|_| KafkaError::ConnectionClosed)?)
    }
}

impl std::fmt::Debug for RecordDelivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordDelivery").finish_non_exhaustive()
    }
}

// ===========================================================================
// Actor commands and internal bookkeeping
// ===========================================================================

enum ProducerCommand {
    /// Buffer a single record — the oneshot resolves after delivery.
    Send {
        record: ProducerRecord,
        result_tx: oneshot::Sender<Result<RecordMetadata>>,
    },
    /// Buffer records for batched sending, one delivery handle per record.
    SendBatch {
        records: Vec<ProducerRecord>,
        reply: oneshot::Sender<Result<Vec<RecordDelivery>>>,
    },
    /// Send a record directly: one request, no batching, no retries.
    SendDirect {
        record: ProducerRecord,
        result_tx: oneshot::Sender<Result<RecordMetadata>>,
    },
    /// Initialize the transactional producer (find the transaction coordinator
    /// and obtain a producer id/epoch).
    InitTransactions { reply: oneshot::Sender<Result<()>> },
    /// Begin a new transaction.
    BeginTransaction { reply: oneshot::Sender<Result<()>> },
    /// Commit the current transaction (`EndTxn(commit)`).
    CommitTransaction { reply: oneshot::Sender<Result<()>> },
    /// Abort the current transaction (`EndTxn(abort)`).
    AbortTransaction { reply: oneshot::Sender<Result<()>> },
    /// Commit consumer offsets as part of the current transaction
    /// (`TxnOffsetCommit`, the consume-process-produce EOS bridge).
    SendOffsetsToTransaction {
        group_id: String,
        generation_id: i32,
        member_id: String,
        offsets: HashMap<String, HashMap<i32, i64>>,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Force flush the buffer.
    Flush {
        barrier: oneshot::Sender<Result<()>>,
    },
    /// Shut down the background loop (best-effort flush, no ack).
    Shutdown,
    /// Shut down the background loop and wait for flush to complete.
    ShutdownWithAck { done: oneshot::Sender<Result<()>> },
}

/// What a registered flush barrier should do once all its records resolve.
enum WaiterOp {
    Flush(oneshot::Sender<Result<()>>),
    Commit(oneshot::Sender<Result<()>>),
    Abort(oneshot::Sender<Result<()>>),
    Close(oneshot::Sender<Result<()>>),
    Shutdown,
}

/// Barrier waiting for every record enqueued before `target` to resolve.
struct FlushWaiter {
    /// Records with an enqueue sequence below this value belong to the wait.
    target: u64,
    /// First delivery error observed for a record below `target`.
    first_error: Option<KafkaError>,
    op: WaiterOp,
}

/// Reply channel for a send whose records are waiting for buffer budget.
enum AdmissionReply {
    Single(oneshot::Sender<Result<RecordMetadata>>),
    Batch(oneshot::Sender<Result<Vec<RecordDelivery>>>),
}

/// A send command that is waiting for buffer budget.
///
/// Sequence numbers are assigned at command arrival, so barriers
/// (`flush`/`commit`/`abort`/`close`) cover pending admissions too, and the
/// submission time anchors the delivery timeout while waiting for budget.
struct PendingAdmission {
    resolved: Vec<(i32, ProducerRecord)>,
    total_bytes: usize,
    first_enqueue_seq: u64,
    enqueued_at: Instant,
    reply: AdmissionReply,
}

/// A transaction control operation in progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnOperation {
    Commit,
    Abort,
}

// ===========================================================================
// Producer actor state
// ===========================================================================

struct ProducerState {
    cluster: Arc<ClusterClient>,
    router: PartitionRouter,
    config: ProducerConfig,
    accumulator: Accumulator,
    txn: TxnManager,
    inflight: Arc<BrokerInflight>,
    completion_tx: mpsc::UnboundedSender<Completion>,
    /// Permits held for aggregated requests that are currently in flight.
    pending_permits: HashMap<SocketAddr, Vec<OwnedSemaphorePermit>>,
    /// Per-partition chunks waiting to be dispatched, in submission order.
    backlog: HashMap<PartitionKey, VecDeque<ChunkTask>>,
    /// Partitions whose backlog front is ready for another dispatch attempt.
    ready_partitions: VecDeque<PartitionKey>,
    /// Partitions with a chunk or direct request currently in flight.
    busy: HashSet<PartitionKey>,
    /// Direct sends waiting for their partition (and broker) to be free.
    direct_backlog: VecDeque<DirectJob>,
    /// Sends waiting for buffer budget (at most `MAX_PENDING_ADMISSIONS`).
    pending_admissions: VecDeque<PendingAdmission>,
    /// Delivery failures by enqueue sequence, remembered until reported to a
    /// barrier or pruned when an earlier barrier covering them resolves.
    failures: BTreeMap<u64, KafkaError>,
    /// Whether the last dispatch found partitions without a leader.
    leader_missing: bool,
    /// Attempt of the metadata refresh currently running, if any.
    metadata_refresh: Option<u32>,
    /// Number of completed metadata refresh rounds.
    metadata_attempts: u32,
    next_enqueue_seq: u64,
    enqueued_total: u64,
    resolved_total: u64,
    waiters: Vec<FlushWaiter>,
    /// Commit/abort in progress: rejects new sends/transactions.
    txn_operation: Option<TxnOperation>,
    /// True while an abort is discarding records: record failures must not
    /// re-mark the transaction fatal (it is already being aborted).
    aborting: bool,
    /// Implicit shutdown requested while a transaction operation was pending.
    shutdown_requested: bool,
    closing: bool,
    should_exit: bool,
}

impl ProducerState {
    fn new(
        cluster: Arc<ClusterClient>,
        config: ProducerConfig,
        completion_tx: mpsc::UnboundedSender<Completion>,
    ) -> Self {
        let budget = Arc::new(BufferBudget::new(
            config.buffer_memory,
            config.buffer_records,
        ));
        let inflight = Arc::new(BrokerInflight::new(config.max_in_flight_requests));
        let txn = TxnManager::new(Arc::clone(&cluster), config.clone());
        Self {
            router: PartitionRouter::new(config.routing),
            accumulator: Accumulator::new(budget),
            config,
            cluster,
            txn,
            inflight,
            completion_tx,
            pending_permits: HashMap::new(),
            backlog: HashMap::new(),
            ready_partitions: VecDeque::new(),
            busy: HashSet::new(),
            direct_backlog: VecDeque::new(),
            pending_admissions: VecDeque::new(),
            failures: BTreeMap::new(),
            leader_missing: false,
            metadata_refresh: None,
            metadata_attempts: 0,
            next_enqueue_seq: 0,
            enqueued_total: 0,
            resolved_total: 0,
            waiters: Vec::new(),
            txn_operation: None,
            aborting: false,
            shutdown_requested: false,
            closing: false,
            should_exit: false,
        }
    }

    // ------------------------------------------------------------------
    // Guards / small helpers
    // ------------------------------------------------------------------

    fn next_enqueue_seq_range(&mut self, count: usize) -> u64 {
        let first = self.next_enqueue_seq;
        self.next_enqueue_seq += count as u64;
        self.enqueued_total += count as u64;
        first
    }

    /// Guard for transactional sends: transaction operation in progress, a
    /// fatal transaction, or sending outside an open transaction.
    fn send_guard(&self) -> Result<()> {
        if self.txn_operation.is_some() {
            return Err(KafkaError::InvalidTransactionState(
                "transaction commit/abort is in progress; new sends are rejected".into(),
            ));
        }
        if let Some(fatal) = self.txn.fatal_error() {
            return Err(fatal);
        }
        if self.txn.is_transactional() && !self.txn.in_transaction() {
            return Err(KafkaError::InvalidTransactionState(
                "transactional producer can only send inside begin_transaction()/commit_transaction()"
                    .into(),
            ));
        }
        Ok(())
    }

    fn has_dispatch_work(&self) -> bool {
        !self.accumulator.is_empty() || !self.backlog.is_empty() || !self.direct_backlog.is_empty()
    }

    fn should_dispatch_after_admit(&self) -> bool {
        self.accumulator.should_flush(self.config.batch_size)
            || !self.waiters.is_empty()
            || self.closing
    }

    /// Earliest delivery deadline among everything the actor is holding.
    ///
    /// Used as a timer so deadlines fire promptly even when `linger_ms` is
    /// much longer (or the buffer is not being flushed).
    fn next_deadline(&self) -> Option<Instant> {
        let timeout = self.config.delivery_timeout_ms;
        let mut next: Option<Instant> = None;
        let mut consider = |at: Instant| {
            next = Some(match next {
                Some(current) => current.min(at),
                None => at,
            });
        };
        if let Some(front) = self.pending_admissions.front() {
            consider(delivery_deadline(front.enqueued_at, timeout));
        }
        if let Some(enqueued_at) = self.accumulator.earliest_enqueued_at() {
            consider(delivery_deadline(enqueued_at, timeout));
        }
        for queue in self.backlog.values() {
            for task in queue {
                consider(task.chunk.deadline(timeout));
            }
        }
        for job in &self.direct_backlog {
            consider(job.deadline(timeout));
        }
        next
    }

    // ------------------------------------------------------------------
    // Failure memory for barriers
    // ------------------------------------------------------------------

    /// Remember a delivery failure for `enqueue_seq` and notify open barriers.
    fn note_failure(&mut self, enqueue_seq: u64, error: &KafkaError) {
        self.failures
            .entry(enqueue_seq)
            .or_insert_with(|| error.clone());
        for waiter in &mut self.waiters {
            if waiter.first_error.is_none() && enqueue_seq < waiter.target {
                waiter.first_error = Some(error.clone());
            }
        }
        if self.txn.in_transaction() && !self.aborting {
            // Any failed record makes the transaction uncommittable: commit
            // must fail and the caller must abort.
            self.txn.mark_txn_failed(error.clone());
        }
    }

    fn note_failures(&mut self, errors: &[FailedChunk]) {
        for failed in errors {
            self.note_failure(failed.max_seq, &failed.error);
        }
    }

    /// Take (and remove) the earliest remembered failure for `seq < target`.
    fn take_failure_before(&mut self, target: u64) -> Option<KafkaError> {
        let keys: Vec<u64> = self.failures.range(..target).map(|(seq, _)| *seq).collect();
        let mut first = None;
        for key in keys {
            if let Some(error) = self.failures.remove(&key)
                && first.is_none()
            {
                first = Some(error);
            }
        }
        first
    }

    /// Forget failures already reported to a resolved barrier.
    fn prune_failures_before(&mut self, target: u64) {
        self.failures.retain(|seq, _| *seq >= target);
    }

    fn register_waiter(&mut self, op: WaiterOp, target: u64) {
        let first_error = self.take_failure_before(target);
        self.waiters.push(FlushWaiter {
            target,
            first_error,
            op,
        });
    }

    // ------------------------------------------------------------------
    // Command handlers
    // ------------------------------------------------------------------

    async fn handle_command(&mut self, command: ProducerCommand) {
        match command {
            ProducerCommand::Send { record, result_tx } => {
                self.handle_send(record, result_tx).await;
            }
            ProducerCommand::SendBatch { records, reply } => {
                self.handle_send_batch(records, reply).await;
            }
            ProducerCommand::SendDirect { record, result_tx } => {
                self.handle_send_direct(record, result_tx).await;
            }
            ProducerCommand::InitTransactions { reply } => {
                let result = if self.closing {
                    Err(KafkaError::ConnectionClosed)
                } else if self.txn_operation.is_some() {
                    Err(KafkaError::InvalidTransactionState(
                        "transaction commit/abort is in progress".into(),
                    ))
                } else if self.config.transactional_id.is_some() {
                    self.txn.ensure_producer_id().await
                } else {
                    Err(KafkaError::InvalidConfiguration(
                        "transactional_id is not configured".into(),
                    ))
                };
                let _ = reply.send(result);
            }
            ProducerCommand::BeginTransaction { reply } => {
                let result = if self.closing {
                    Err(KafkaError::ConnectionClosed)
                } else if self.txn_operation.is_some() {
                    Err(KafkaError::InvalidTransactionState(
                        "transaction commit/abort is in progress".into(),
                    ))
                } else {
                    self.txn.begin().await
                };
                if result.is_ok() {
                    self.aborting = false;
                    // A new transaction only reports failures of its own
                    // records; forget older (already handled) failures.
                    self.prune_failures_before(self.enqueued_total);
                }
                let _ = reply.send(result);
            }
            ProducerCommand::CommitTransaction { reply } => {
                self.start_commit(reply).await;
            }
            ProducerCommand::AbortTransaction { reply } => {
                self.start_abort(reply).await;
            }
            ProducerCommand::SendOffsetsToTransaction {
                group_id,
                generation_id,
                member_id,
                offsets,
                reply,
            } => {
                let result = if self.closing {
                    Err(KafkaError::ConnectionClosed)
                } else if self.txn_operation.is_some() {
                    Err(KafkaError::InvalidTransactionState(
                        "transaction commit/abort is in progress".into(),
                    ))
                } else {
                    self.txn
                        .send_offsets_to_transaction(&group_id, generation_id, &member_id, offsets)
                        .await
                };
                let _ = reply.send(result);
            }
            ProducerCommand::Flush { barrier } => {
                self.start_flush(barrier).await;
            }
            ProducerCommand::Shutdown => {
                self.start_close(None).await;
            }
            ProducerCommand::ShutdownWithAck { done } => {
                self.start_close(Some(done)).await;
            }
        }
    }

    async fn handle_send(
        &mut self,
        record: ProducerRecord,
        result_tx: oneshot::Sender<Result<RecordMetadata>>,
    ) {
        // Enqueue time is captured at command entry, before partition lookup
        // or buffer-space waiting.
        let enqueued_at = Instant::now();
        if self.closing {
            let _ = result_tx.send(Err(KafkaError::ConnectionClosed));
            return;
        }
        if let Err(error) = self.send_guard() {
            let _ = result_tx.send(Err(error));
            return;
        }
        let partition = match self.select_partition(&record).await {
            Ok(partition) => partition,
            Err(error) => {
                let _ = result_tx.send(Err(error));
                return;
            }
        };
        let bytes = record_wire_size(&record);
        if let Err(error) = self.accumulator.budget().check_fits(bytes, 1) {
            let _ = result_tx.send(Err(error));
            return;
        }
        let first_enqueue_seq = self.next_enqueue_seq_range(1);
        self.pending_admissions.push_back(PendingAdmission {
            resolved: vec![(partition, record)],
            total_bytes: bytes,
            first_enqueue_seq,
            enqueued_at,
            reply: AdmissionReply::Single(result_tx),
        });
        self.drain_pending_admissions().await;
    }

    async fn handle_send_batch(
        &mut self,
        records: Vec<ProducerRecord>,
        reply: oneshot::Sender<Result<Vec<RecordDelivery>>>,
    ) {
        let enqueued_at = Instant::now();
        if self.closing {
            let _ = reply.send(Err(KafkaError::ConnectionClosed));
            return;
        }
        if let Err(error) = self.send_guard() {
            let _ = reply.send(Err(error));
            return;
        }
        if records.is_empty() {
            let _ = reply.send(Ok(Vec::new()));
            return;
        }

        // Phase 1: resolve partitions without mutating any state. An `Err`
        // therefore means nothing was buffered and no handle was issued.
        let mut resolved = Vec::with_capacity(records.len());
        for record in records {
            match self.select_partition(&record).await {
                Ok(partition) => resolved.push((partition, record)),
                Err(error) => {
                    let _ = reply.send(Err(error));
                    return;
                }
            }
        }
        let total_bytes: usize = resolved
            .iter()
            .map(|(_, record)| record_wire_size(record))
            .sum();
        let count = resolved.len();
        if let Err(error) = self.accumulator.budget().check_fits(total_bytes, count) {
            let _ = reply.send(Err(error));
            return;
        }
        let first_enqueue_seq = self.next_enqueue_seq_range(count);
        self.pending_admissions.push_back(PendingAdmission {
            resolved,
            total_bytes,
            first_enqueue_seq,
            enqueued_at,
            reply: AdmissionReply::Batch(reply),
        });
        self.drain_pending_admissions().await;
    }

    async fn handle_send_direct(
        &mut self,
        record: ProducerRecord,
        result_tx: oneshot::Sender<Result<RecordMetadata>>,
    ) {
        // Earliest entry time anchors the delivery timeout, including leader
        // lookup, identity initialization, partition registration and waiting
        // for the partition/broker slot.
        let enqueued_at = Instant::now();
        if self.closing {
            let _ = result_tx.send(Err(KafkaError::ConnectionClosed));
            return;
        }
        if let Err(error) = self.send_guard() {
            let _ = result_tx.send(Err(error));
            return;
        }
        let partition = match self.select_partition(&record).await {
            Ok(partition) => partition,
            Err(error) => {
                let _ = result_tx.send(Err(error));
                return;
            }
        };
        let key: PartitionKey = (record.topic.clone(), partition);

        // Idempotent direct sends need a ready producer id; transactional ones
        // must register the partition with the coordinator first.
        if self.config.enable_idempotence
            && !self.txn.identity_ready()
            && let Err(error) = self.txn.ensure_producer_id().await
        {
            let _ = result_tx.send(Err(error));
            return;
        }
        if self.txn.in_transaction()
            && let Err(error) = self
                .txn
                .add_partitions_to_txn(std::slice::from_ref(&key))
                .await
        {
            let _ = result_tx.send(Err(error));
            return;
        }

        // Preserve call order relative to already-buffered records: send them
        // first, then queue this direct request behind any in-flight chunk.
        let _ = self.dispatch().await;
        self.drain_pending_admissions().await;
        // A concurrent failure may have doomed the transaction while we were
        // dispatching; do not enqueue a direct request into a fatal
        // transaction.
        if let Some(fatal) = self.txn.fatal_error() {
            let _ = result_tx.send(Err(fatal));
            return;
        }

        let enqueue_seq = self.next_enqueue_seq_range(1);
        let record_timestamp = record.timestamp;
        self.direct_backlog.push_back(DirectJob {
            topic: record.topic.clone(),
            partition,
            record,
            record_timestamp,
            reply: result_tx,
            enqueued_at,
            enqueue_seq,
            base_sequence: 0,
            generation: 0,
            sequence_reserved: false,
            transactional: self.txn.in_transaction(),
        });
        let _ = self.dispatch_direct();
        self.resolve_waiters().await;
    }

    async fn start_flush(&mut self, barrier: oneshot::Sender<Result<()>>) {
        if self.closing {
            let _ = barrier.send(Err(KafkaError::ConnectionClosed));
            return;
        }
        let target = self.enqueued_total;
        self.register_waiter(WaiterOp::Flush(barrier), target);
        let _ = self.dispatch().await;
        self.drain_pending_admissions().await;
        self.resolve_waiters().await;
    }

    async fn start_commit(&mut self, reply: oneshot::Sender<Result<()>>) {
        if self.closing {
            let _ = reply.send(Err(KafkaError::ConnectionClosed));
            return;
        }
        if !self.txn.in_transaction() {
            let _ = reply.send(Err(KafkaError::InvalidTransactionState(
                "no transaction in progress".into(),
            )));
            return;
        }
        if self.txn_operation.is_some() {
            let _ = reply.send(Err(KafkaError::InvalidTransactionState(
                "transaction commit/abort is already in progress".into(),
            )));
            return;
        }
        if let Some(fatal) = self.txn.fatal_error() {
            // A record in this transaction failed: never commit a partial
            // transaction. The state stays InTransaction so abort works.
            let _ = reply.send(Err(fatal));
            return;
        }
        self.txn_operation = Some(TxnOperation::Commit);
        let target = self.enqueued_total;
        self.register_waiter(WaiterOp::Commit(reply), target);
        let _ = self.dispatch().await;
        self.drain_pending_admissions().await;
        self.resolve_waiters().await;
    }

    async fn start_abort(&mut self, reply: oneshot::Sender<Result<()>>) {
        if self.closing {
            let _ = reply.send(Err(KafkaError::ConnectionClosed));
            return;
        }
        if !self.txn.in_transaction() {
            let _ = reply.send(Err(KafkaError::InvalidTransactionState(
                "no transaction in progress".into(),
            )));
            return;
        }
        if self.txn_operation.is_some() {
            let _ = reply.send(Err(KafkaError::InvalidTransactionState(
                "transaction commit/abort is already in progress".into(),
            )));
            return;
        }
        self.txn_operation = Some(TxnOperation::Abort);
        self.aborting = true;

        // Records that never reached the broker are failed locally: pending
        // admissions, buffered records, dispatch backlog and unsent direct
        // requests. In-flight requests are awaited before EndTxn(abort).
        let reason = KafkaError::InvalidTransactionState(
            "transaction aborted before the records were flushed".into(),
        );
        self.fail_all_pending(&reason);
        let discarded = self.accumulator.discard_all(&reason);
        self.resolved_total += discarded.len() as u64;
        for seq in discarded {
            self.note_failure(seq, &reason);
        }
        self.fail_all_backlog(&reason);
        self.fail_queued_direct(&reason);

        let target = self.enqueued_total;
        self.register_waiter(WaiterOp::Abort(reply), target);
        self.resolve_waiters().await;
    }

    async fn start_close(&mut self, done: Option<oneshot::Sender<Result<()>>>) {
        if self.closing {
            if let Some(done) = done {
                let _ = done.send(Err(KafkaError::ConnectionClosed));
            }
            return;
        }
        if self.txn_operation.is_some() {
            match done {
                Some(done) => {
                    let _ = done.send(Err(KafkaError::InvalidTransactionState(
                        "transaction commit/abort is in progress; close after it completes".into(),
                    )));
                }
                None => {
                    // Implicit shutdown (all handles dropped): wait for the
                    // transaction operation to finish, then close.
                    self.shutdown_requested = true;
                }
            }
            return;
        }
        self.closing = true;
        let target = self.enqueued_total;
        let op = match done {
            Some(done) => WaiterOp::Close(done),
            None => WaiterOp::Shutdown,
        };
        self.register_waiter(op, target);
        let _ = self.dispatch().await;
        self.drain_pending_admissions().await;
        self.resolve_waiters().await;
    }

    /// React to the command channel closing (all `Producer` handles dropped).
    async fn begin_implicit_shutdown(&mut self) {
        self.start_close(None).await;
    }

    async fn maybe_finish_shutdown(&mut self) {
        if self.shutdown_requested && self.txn_operation.is_none() && !self.closing {
            self.shutdown_requested = false;
            self.start_close(None).await;
        }
    }

    // ------------------------------------------------------------------
    // Completion / timer handlers
    // ------------------------------------------------------------------

    async fn handle_completion(&mut self, completion: Completion) {
        match completion {
            Completion::Batch {
                broker,
                partitions,
                resolved,
                errors,
            } => {
                self.release_permit(broker);
                self.resolved_total += resolved as u64;
                self.note_failures(&errors);
                for key in partitions {
                    self.finish_partition(&key);
                }
            }
            Completion::Direct {
                partition,
                resolved,
                errors,
            } => {
                self.resolved_total += resolved as u64;
                self.note_failures(&errors);
                self.finish_partition(&partition);
            }
            Completion::MetadataRefreshed { attempt } => {
                self.metadata_refresh = None;
                self.metadata_attempts = attempt.saturating_add(1);
            }
        }

        let _ = self.dispatch().await;
        self.drain_pending_admissions().await;
        self.resolve_waiters().await;
    }

    async fn handle_tick(&mut self) {
        // Linger-driven flush; also re-attempts dispatch for broker capacity
        // and metadata lookups, expires overdue records, admits pending sends
        // and resolves barriers.
        let _ = self.dispatch().await;
        self.drain_pending_admissions().await;
        self.resolve_waiters().await;
    }

    async fn resolve_waiters(&mut self) {
        loop {
            let Some(position) = self
                .waiters
                .iter()
                .position(|waiter| self.resolved_total >= waiter.target)
            else {
                return;
            };
            let waiter = self.waiters.remove(position);
            self.prune_failures_before(waiter.target);
            let result = waiter.first_error.map_or(Ok(()), Err);
            match waiter.op {
                WaiterOp::Flush(done) => {
                    let _ = done.send(result);
                }
                WaiterOp::Commit(done) => {
                    let result = match result {
                        Err(error) => Err(error),
                        Ok(()) => self.txn.commit().await,
                    };
                    self.txn_operation = None;
                    let _ = done.send(result);
                }
                WaiterOp::Abort(done) => {
                    let result = self.txn.abort().await;
                    self.txn_operation = None;
                    self.aborting = false;
                    let _ = done.send(result);
                }
                WaiterOp::Close(done) => {
                    let _ = done.send(result);
                    self.should_exit = true;
                }
                WaiterOp::Shutdown => {
                    if let Err(ref error) = result {
                        warn!("Final flush during shutdown failed: {}", error);
                    }
                    self.should_exit = true;
                }
            }
        }
    }

    fn release_permit(&mut self, broker: SocketAddr) {
        if let Some(permits) = self.pending_permits.get_mut(&broker)
            && let Some(permit) = permits.pop()
        {
            drop(permit);
        }
    }

    fn finish_partition(&mut self, key: &PartitionKey) {
        self.busy.remove(key);
        let has_backlog = self
            .backlog
            .get(key)
            .map(|queue| !queue.is_empty())
            .unwrap_or(false);
        if has_backlog {
            self.mark_ready(key.clone());
        } else {
            self.backlog.remove(key);
        }
    }

    fn mark_ready(&mut self, key: PartitionKey) {
        if !self.ready_partitions.contains(&key) {
            self.ready_partitions.push_back(key);
        }
    }

    // ------------------------------------------------------------------
    // Pending admissions
    // ------------------------------------------------------------------

    async fn drain_pending_admissions(&mut self) {
        while let Some((bytes, records, enqueued_at)) =
            self.pending_admissions.front().map(|pending| {
                (
                    pending.total_bytes,
                    pending.resolved.len(),
                    pending.enqueued_at,
                )
            })
        {
            let deadline = delivery_deadline(enqueued_at, self.config.delivery_timeout_ms);
            if Instant::now() >= deadline {
                let pending = self.pending_admissions.pop_front().expect("front exists");
                self.fail_pending(pending, KafkaError::RequestTimeout);
                continue;
            }
            match self.accumulator.budget().try_reserve(bytes, records) {
                Ok(ReserveOutcome::Reserved(reservation)) => {
                    let pending = self.pending_admissions.pop_front().expect("front exists");
                    self.buffer_resolved(pending, reservation);
                    if self.should_dispatch_after_admit() {
                        let _ = self.dispatch().await;
                    }
                }
                Ok(ReserveOutcome::Full) => {
                    // Make progress: dispatch buffered records so completions
                    // (or synchronous failures) can release budget. `dispatch`
                    // never calls this function, so there is no recursion.
                    if self.has_dispatch_work() || !self.busy.is_empty() {
                        let _ = self.dispatch().await;
                    }
                    // Synchronous dispatch failures (expiry, local build
                    // error, init failure) may have released budget already;
                    // retry once and otherwise wait for the next completion or
                    // deadline tick.
                    match self.accumulator.budget().try_reserve(bytes, records) {
                        Ok(ReserveOutcome::Reserved(reservation)) => {
                            if let Some(pending) = self.pending_admissions.pop_front() {
                                self.buffer_resolved(pending, reservation);
                                if self.should_dispatch_after_admit() {
                                    let _ = self.dispatch().await;
                                }
                            }
                            continue;
                        }
                        Ok(ReserveOutcome::Full) => break,
                        Err(error) => {
                            if let Some(pending) = self.pending_admissions.pop_front() {
                                self.fail_pending(pending, error);
                            }
                            continue;
                        }
                    }
                }
                Err(error) => {
                    let pending = self.pending_admissions.pop_front().expect("front exists");
                    self.fail_pending(pending, error);
                }
            }
        }
    }

    fn buffer_resolved(
        &mut self,
        pending: PendingAdmission,
        reservation: Arc<accumulator::Reservation>,
    ) {
        let first = pending.first_enqueue_seq;
        let enqueued_at = pending.enqueued_at;
        match pending.reply {
            AdmissionReply::Single(result_tx) => {
                if let Some((partition, record)) = pending.resolved.into_iter().next() {
                    self.accumulator.push(
                        partition,
                        record,
                        result_tx,
                        enqueued_at,
                        first,
                        reservation,
                    );
                } else {
                    let _ =
                        result_tx.send(Err(KafkaError::InvalidConfiguration("empty send".into())));
                }
            }
            AdmissionReply::Batch(reply) => {
                let mut deliveries = Vec::with_capacity(pending.resolved.len());
                for (index, (partition, record)) in pending.resolved.into_iter().enumerate() {
                    let (delivery_tx, delivery_rx) = oneshot::channel();
                    self.accumulator.push(
                        partition,
                        record,
                        delivery_tx,
                        enqueued_at,
                        first + index as u64,
                        Arc::clone(&reservation),
                    );
                    deliveries.push(RecordDelivery {
                        receiver: delivery_rx,
                    });
                }
                let _ = reply.send(Ok(deliveries));
            }
        }
    }

    fn fail_pending(&mut self, pending: PendingAdmission, error: KafkaError) {
        let count = pending.resolved.len();
        let max_seq = pending
            .first_enqueue_seq
            .saturating_add(count.saturating_sub(1) as u64);
        match pending.reply {
            AdmissionReply::Single(result_tx) => {
                let _ = result_tx.send(Err(error.clone()));
            }
            AdmissionReply::Batch(reply) => {
                let _ = reply.send(Err(error.clone()));
            }
        }
        self.resolved_total += count as u64;
        self.note_failure(max_seq, &error);
    }

    fn fail_all_pending(&mut self, error: &KafkaError) {
        while let Some(pending) = self.pending_admissions.pop_front() {
            self.fail_pending(pending, error.clone());
        }
    }

    // ------------------------------------------------------------------
    // Dispatch
    // ------------------------------------------------------------------

    /// Drain buffered records into chunks and start every dispatch that is
    /// currently possible. Returns the first delivery error observed during
    /// this call so control operations can report it.
    async fn dispatch(&mut self) -> Option<KafkaError> {
        let mut first_error = None;

        // A fatal transaction must not send more records: fail everything not
        // yet in flight so deliveries, flush barriers and `abort` proceed.
        if let Some(fatal) = self.txn.fatal_error() {
            self.fail_all_pending(&fatal);
            let discarded = self.accumulator.discard_all(&fatal);
            self.resolved_total += discarded.len() as u64;
            for seq in discarded {
                self.note_failure(seq, &fatal);
            }
            self.fail_all_backlog(&fatal);
            self.fail_queued_direct(&fatal);
            first_error.get_or_insert(fatal);
            return first_error;
        }

        // Ensure the idempotent identity before dispatching any work. This
        // also covers backlog/direct-only dispatches where the accumulator is
        // empty (the first aggregated request may already have been drained).
        let needs_identity = self.config.enable_idempotence
            && !self.txn.identity_ready()
            && self.has_dispatch_work();
        if needs_identity && let Err(error) = self.txn.ensure_producer_id().await {
            self.fail_all_pending(&error);
            let discarded = self.accumulator.discard_all(&error);
            self.resolved_total += discarded.len() as u64;
            for seq in discarded {
                self.note_failure(seq, &error);
            }
            self.fail_all_backlog(&error);
            self.fail_queued_direct(&error);
            first_error.get_or_insert(error);
            return first_error;
        }

        if let Some(error) = self.dispatch_direct() {
            first_error.get_or_insert(error);
        }

        if !self.accumulator.is_empty() {
            let transactional = self.txn.in_transaction();
            let chunks = self.accumulator.drain_chunks(self.config.max_batch_bytes);
            for chunk in chunks {
                let key = chunk.key();
                let queue = self.backlog.entry(key.clone()).or_default();
                let was_empty = queue.is_empty();
                queue.push_back(ChunkTask {
                    chunk,
                    base_sequence: 0,
                    generation: 0,
                    sequence_reserved: false,
                    transactional,
                    maybe_accepted: false,
                });
                if was_empty {
                    self.mark_ready(key);
                }
            }
        }

        if let Some(error) = self.fail_expired_chunks() {
            first_error.get_or_insert(error);
        }
        if let Some(error) = self.dispatch_ready().await {
            first_error.get_or_insert(error);
        }
        self.ensure_metadata_refresh().await;
        if let Some(error) = self.dispatch_direct() {
            first_error.get_or_insert(error);
        }
        first_error
    }

    /// Spawn direct requests whose partition is free and whose submission
    /// order precedes any buffered chunk for that partition.
    fn dispatch_direct(&mut self) -> Option<KafkaError> {
        let mut first_error = None;
        let mut remaining = VecDeque::new();
        while let Some(mut job) = self.direct_backlog.pop_front() {
            let key = job.key();
            let timeout = self.config.delivery_timeout_ms;
            if Instant::now() >= job.deadline(timeout) {
                let error = KafkaError::RequestTimeout;
                let enqueue_seq = job.enqueue_seq;
                let _ = job.reply.send(Err(error.clone()));
                self.resolved_total += 1;
                self.note_failure(enqueue_seq, &error);
                first_error.get_or_insert(error);
                continue;
            }
            // Dispatch order on a partition follows submission order: a
            // buffered chunk submitted earlier must go first, while a chunk
            // submitted after this direct job must wait for it.
            let older_buffered = self
                .backlog
                .get(&key)
                .and_then(|queue| queue.front())
                .is_some_and(|task| task.chunk.min_enqueue_seq() < job.enqueue_seq);
            if self.busy.contains(&key) || older_buffered {
                remaining.push_back(job);
                continue;
            }

            let transactional = job.transactional;
            let shared = self.txn.shared();
            let sequences = self.txn.sequences();
            let Some(ReservedSequences {
                generation, ranges, ..
            }) = reserve_identity_and_sequences(
                &shared,
                &sequences,
                &[(key.clone(), 1)],
                transactional,
            )
            else {
                // Identity is being reset; re-attempt after the next
                // completion/tick re-initializes it.
                remaining.push_back(job);
                continue;
            };
            job.base_sequence = ranges[0].0;
            job.sequence_reserved = ranges[0].1;
            job.generation = generation;
            self.busy.insert(key.clone());
            let transactional_id = if transactional {
                self.txn.txn_id().map(str::to_string)
            } else {
                None
            };
            tokio::spawn(broker::run_direct(
                Arc::clone(&self.cluster),
                self.config.clone(),
                shared,
                sequences,
                Arc::clone(&self.inflight),
                transactional_id,
                job,
                self.completion_tx.clone(),
            ));
        }
        self.direct_backlog = remaining;
        first_error
    }

    /// Fail buffered chunks whose delivery deadline has already passed.
    fn fail_expired_chunks(&mut self) -> Option<KafkaError> {
        let mut first_error = None;
        let now = Instant::now();
        let timeout = self.config.delivery_timeout_ms;
        let keys: Vec<PartitionKey> = self.backlog.keys().cloned().collect();
        for key in keys {
            let mut expired = Vec::new();
            if let Some(queue) = self.backlog.get_mut(&key) {
                let mut index = 0;
                while index < queue.len() {
                    let deadline = queue[index].chunk.deadline(timeout);
                    if now >= deadline {
                        if let Some(task) = queue.remove(index) {
                            expired.push(task);
                        }
                    } else {
                        index += 1;
                    }
                }
            }
            for task in expired {
                let error = KafkaError::RequestTimeout;
                let count = task.chunk.len();
                let max_seq = task.chunk.max_enqueue_seq();
                task.chunk.fail(&error);
                self.resolved_total += count as u64;
                self.note_failure(max_seq, &error);
                first_error.get_or_insert(error);
            }
            let empty = self
                .backlog
                .get(&key)
                .map(|queue| queue.is_empty())
                .unwrap_or(true);
            if empty {
                self.backlog.remove(&key);
            }
        }
        first_error
    }

    /// Dispatch ready partitions, grouping chunks by leader broker so each
    /// broker receives one ProduceRequest with multiple topic-partitions.
    async fn dispatch_ready(&mut self) -> Option<KafkaError> {
        let mut first_error = None;
        let mut ready = std::mem::take(&mut self.ready_partitions);
        let mut still_ready = VecDeque::new();
        let mut dispatchable: Vec<(PartitionKey, SocketAddr)> = Vec::new();
        let mut leader_missing = false;

        while let Some(key) = ready.pop_front() {
            if self.backlog.get(&key).is_none_or(|queue| queue.is_empty()) {
                self.backlog.remove(&key);
                continue;
            }
            if self.busy.contains(&key) {
                continue;
            }
            // Per-partition dispatch follows submission order: if a queued
            // direct send was submitted before the front buffered chunk, the
            // direct send goes first.
            let front_seq = self
                .backlog
                .get(&key)
                .and_then(|queue| queue.front())
                .map(|task| task.chunk.min_enqueue_seq());
            let older_direct = self
                .direct_backlog
                .iter()
                .filter(|job| job.key() == key)
                .map(|job| job.enqueue_seq)
                .min();
            if let (Some(direct_seq), Some(front_seq)) = (older_direct, front_seq)
                && direct_seq < front_seq
            {
                still_ready.push_back(key);
                continue;
            }
            match self
                .cluster
                .metadata()
                .get_partition_leader(&key.0, key.1)
                .await
            {
                Some(broker) => dispatchable.push((key, broker)),
                None => {
                    leader_missing = true;
                    still_ready.push_back(key);
                }
            }
        }
        self.ready_partitions = still_ready;
        self.leader_missing = leader_missing;
        if dispatchable.is_empty() {
            return first_error;
        }

        // One aggregated request per broker: all ready partitions of a broker
        // are grouped together.
        let by_broker = broker::group_by_broker(dispatchable);

        for (broker, keys) in by_broker {
            let Some(permit) = self.inflight.try_acquire(broker) else {
                for key in keys {
                    self.mark_ready(key);
                }
                continue;
            };

            if self.txn.in_transaction()
                && let Err(error) = self.txn.add_partitions_to_txn(&keys).await
            {
                self.fail_partition_backlog(&keys, &error);
                drop(permit);
                first_error.get_or_insert(error);
                continue;
            }

            // Pop one chunk per partition, then reserve all sequence ranges
            // under one identity snapshot so the whole request shares one
            // generation.
            let mut popped: Vec<(PartitionKey, ChunkTask)> = Vec::new();
            for key in &keys {
                if let Some(task) = self
                    .backlog
                    .get_mut(key)
                    .and_then(|queue| queue.pop_front())
                {
                    popped.push((key.clone(), task));
                }
            }
            if popped.is_empty() {
                drop(permit);
                continue;
            }

            let transactional = self.txn.in_transaction();
            let counts: Vec<(PartitionKey, usize)> = popped
                .iter()
                .map(|(key, task)| (key.clone(), task.chunk.len()))
                .collect();
            let shared = self.txn.shared();
            let sequences = self.txn.sequences();
            let Some(ReservedSequences {
                identity,
                generation,
                ranges,
            }) = reserve_identity_and_sequences(&shared, &sequences, &counts, transactional)
            else {
                // Identity not ready (concurrent reset): restore chunks and
                // retry after the next completion/tick re-initializes it.
                for (key, task) in popped.into_iter().rev() {
                    if let Some(queue) = self.backlog.get_mut(&key) {
                        queue.push_front(task);
                    }
                    self.mark_ready(key);
                }
                drop(permit);
                continue;
            };

            let mut tasks = Vec::with_capacity(popped.len());
            for ((key, mut task), (base_sequence, sequence_reserved)) in
                popped.into_iter().zip(ranges)
            {
                task.base_sequence = base_sequence;
                task.generation = generation;
                task.sequence_reserved = sequence_reserved;
                task.transactional = transactional;
                task.maybe_accepted = false;
                self.busy.insert(key.clone());
                let empty = self
                    .backlog
                    .get(&key)
                    .map(|queue| queue.is_empty())
                    .unwrap_or(true);
                if empty {
                    self.backlog.remove(&key);
                }
                tasks.push(task);
            }

            let topic_ids = self.topic_ids_for(&tasks).await;
            let transactional_id = if identity.transactional {
                self.txn.txn_id().map(str::to_string)
            } else {
                None
            };
            let payloads: Vec<PartitionPayload> = tasks
                .iter()
                .map(|task| PartitionPayload::from_chunk(&task.chunk, task.base_sequence))
                .collect();
            let request = broker::build_produce_request(
                &self.config,
                &identity,
                transactional_id.as_deref(),
                &topic_ids,
                &payloads,
            );

            match request {
                Ok(request) => {
                    self.pending_permits.entry(broker).or_default().push(permit);
                    tokio::spawn(broker::run_broker_batch(
                        Arc::clone(&self.cluster),
                        self.config.clone(),
                        shared,
                        sequences,
                        transactional_id,
                        broker,
                        topic_ids,
                        request,
                        tasks,
                        self.completion_tx.clone(),
                    ));
                }
                Err(error) => {
                    // Local encoding failure: nothing was sent, so the
                    // reserved sequences may be rolled back.
                    for task in tasks {
                        let key = task.key();
                        let max_seq = task.chunk.max_enqueue_seq();
                        let count = task.chunk.len();
                        apply_failure(
                            &shared,
                            &sequences,
                            &key,
                            task.base_sequence,
                            task.generation,
                            task.sequence_reserved,
                            task.transactional,
                            &error,
                            FailureClass::NotAccepted,
                        );
                        task.chunk.fail(&error);
                        self.resolved_total += count as u64;
                        self.note_failure(max_seq, &error);
                        self.busy.remove(&key);
                    }
                    drop(permit);
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error
    }

    /// Resolve topic ids for a group of chunks (one metadata lookup per topic).
    async fn topic_ids_for(&self, tasks: &[ChunkTask]) -> HashMap<String, uuid::Uuid> {
        let mut ids = HashMap::new();
        for task in tasks {
            let topic = &task.chunk.topic;
            if ids.contains_key(topic) {
                continue;
            }
            if let Some(metadata) = self.cluster.metadata().get_topic(topic).await {
                ids.insert(topic.clone(), metadata.topic_id);
            }
        }
        ids
    }

    /// Fail every buffered chunk of the given partitions (transaction
    /// registration failure and unroutable partitions).
    fn fail_partition_backlog(&mut self, keys: &[PartitionKey], error: &KafkaError) {
        for key in keys {
            if let Some(queue) = self.backlog.remove(key) {
                for task in queue {
                    let count = task.chunk.len();
                    let max_seq = task.chunk.max_enqueue_seq();
                    task.chunk.fail(error);
                    self.resolved_total += count as u64;
                    self.note_failure(max_seq, error);
                }
            }
            self.ready_partitions.retain(|ready| ready != key);
        }
    }

    /// Fail every chunk still waiting in the dispatch backlog (transaction
    /// aborts / fatal errors). Chunks already in flight are owned by their
    /// broker tasks and are resolved there.
    fn fail_all_backlog(&mut self, error: &KafkaError) {
        self.ready_partitions.clear();
        let keys: Vec<PartitionKey> = self.backlog.keys().cloned().collect();
        for key in keys {
            if let Some(queue) = self.backlog.remove(&key) {
                for task in queue {
                    let count = task.chunk.len();
                    let max_seq = task.chunk.max_enqueue_seq();
                    task.chunk.fail(error);
                    self.resolved_total += count as u64;
                    self.note_failure(max_seq, error);
                }
            }
        }
    }

    fn fail_queued_direct(&mut self, error: &KafkaError) {
        let jobs = std::mem::take(&mut self.direct_backlog);
        for job in jobs {
            let enqueue_seq = job.enqueue_seq;
            let _ = job.reply.send(Err(error.clone()));
            self.resolved_total += 1;
            self.note_failure(enqueue_seq, error);
        }
    }

    // ------------------------------------------------------------------
    // Metadata retry
    // ------------------------------------------------------------------

    async fn ensure_metadata_refresh(&mut self) {
        if !self.leader_missing {
            self.metadata_attempts = 0;
            return;
        }
        if self.metadata_refresh.is_some() {
            return;
        }
        if self.metadata_attempts >= MAX_LEADER_LOOKUP_ATTEMPTS {
            self.fail_unroutable_partitions().await;
            self.metadata_attempts = 0;
            self.leader_missing = false;
            return;
        }
        let attempt = self.metadata_attempts;
        // Bound the refresh wait by the earliest deadline among chunks that
        // are waiting for a leader.
        let timeout = self.config.delivery_timeout_ms;
        let deadline = self
            .ready_partitions
            .iter()
            .filter_map(|key| self.backlog.get(key))
            .filter_map(|queue| queue.front())
            .map(|task| task.chunk.deadline(timeout))
            .min()
            .unwrap_or_else(|| Instant::now() + Duration::from_millis(timeout));
        self.metadata_refresh = Some(attempt);
        broker::spawn_metadata_refresh(
            Arc::clone(&self.cluster),
            attempt,
            deadline,
            self.completion_tx.clone(),
        );
    }

    async fn fail_unroutable_partitions(&mut self) {
        let keys: Vec<PartitionKey> = std::mem::take(&mut self.ready_partitions).into();
        for key in keys {
            let leader = self
                .cluster
                .metadata()
                .get_partition_leader(&key.0, key.1)
                .await;
            if leader.is_some() {
                self.mark_ready(key);
                continue;
            }
            let error = KafkaError::PartitionNotFound(key.0.clone(), key.1);
            self.fail_partition_backlog(std::slice::from_ref(&key), &error);
        }
    }

    async fn select_partition(&self, record: &ProducerRecord) -> Result<i32> {
        if let Some(partition) = record.partition {
            return Ok(partition);
        }
        let partition_count = self
            .cluster
            .metadata()
            .get_partition_count(&record.topic)
            .await
            .ok_or_else(|| KafkaError::TopicNotFound(record.topic.clone()))?;
        let key = record.key.as_deref();
        Ok(self.router.select_partition(key, partition_count))
    }
}

// ===========================================================================
// Producer — public facade
// ===========================================================================

/// High-level Kafka Producer.
///
/// All buffered messages go through an internal bounded accumulator.
/// Automatic flush is triggered by `batch_size` bytes, by every send when the
/// buffer is already at the trigger, or by the `linger_ms` timer. Use
/// [`flush`](Self::flush) to force-send all buffered messages and
/// [`close`](Self::close) to clean up.
///
/// Use [`send`](Self::send) for a single record whose metadata you want
/// directly, [`send_batch`](Self::send_batch) for a batch of records plus one
/// [`RecordDelivery`] handle per record so per-record failures stay
/// observable, or [`send_direct`](Self::send_direct) for a single request that
/// bypasses buffering.
///
/// # Concurrency and transaction semantics
///
/// * `send`/`send_batch`/`send_direct` are safe to call from many tasks; the
///   actor serializes them in command order and applies backpressure through
///   the bounded command channel and the bounded record buffer.
/// * `flush` returns the first delivery failure among records submitted before
///   the call (including failures that happened earlier, e.g. via linger) and
///   waits for every such record to resolve. A failure is reported to the
///   first barrier that covers it and is not reported again by later barriers.
/// * From the moment `commit_transaction`/`abort_transaction` is processed
///   until `EndTxn` returns, new sends, `begin_transaction`, a second
///   commit/abort and `close` are rejected with
///   [`KafkaError::InvalidTransactionState`]. The barrier covers all records
///   accepted before the command (including sends still waiting for buffer
///   budget); `abort` also discards pending admissions, buffered records, the
///   dispatch backlog and unsent direct requests.
/// * A failed record inside a transaction makes the transaction fatal:
///   `commit_transaction` returns that error and the caller must
///   [`abort_transaction`](Self::abort_transaction). Ambiguous failures and
///   identity errors additionally force a fresh producer id/epoch before the
///   next send or transaction.
pub struct Producer {
    command_tx: mpsc::Sender<ProducerCommand>,
}

impl Producer {
    /// Create the Producer and start the background actor.
    ///
    /// Validates `config` first (see [`ProducerConfig::validate`]); an invalid
    /// configuration returns [`KafkaError::InvalidConfiguration`] before any
    /// broker RPC is issued or the background task is spawned.
    pub(crate) async fn new(cluster: Arc<ClusterClient>, config: ProducerConfig) -> Result<Self> {
        config.validate()?;
        let mut config = config.normalized();
        // Dynamically discover the broker's max.message.bytes to bound
        // per-partition batches. The reactive MESSAGE_TOO_LARGE split path
        // handles cases where the query fails or a topic overrides the value.
        if let Some(server_max) = cluster.query_broker_config("max.message.bytes").await
            && server_max > 0
            && server_max < config.max_batch_bytes
        {
            debug!(
                "Using broker max.message.bytes={} for max_batch_bytes (was {})",
                server_max, config.max_batch_bytes
            );
            config.max_batch_bytes = server_max;
        }

        let (completion_tx, mut completion_rx) = mpsc::unbounded_channel();
        let (command_tx, mut command_rx) = mpsc::channel(config.command_queue_capacity);
        let mut state = ProducerState::new(cluster, config.clone(), completion_tx);
        let linger = Duration::from_millis(config.linger_ms.max(1));

        tokio::spawn(async move {
            // First tick after one full linger period: an immediate first tick
            // would flush a record the moment it is buffered when the select!
            // command branch won before the interval branch was ever polled.
            let mut interval = tokio::time::interval_at(Instant::now() + linger, linger);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut commands_open = true;
            loop {
                if state.should_exit {
                    break;
                }
                // Wake up for the earliest delivery deadline even when the
                // linger interval is much longer.
                let timer = state
                    .next_deadline()
                    .unwrap_or_else(|| Instant::now() + Duration::from_secs(3600));
                tokio::select! {
                    biased;

                    command = command_rx.recv(), if commands_open && state.pending_admissions.len() < MAX_PENDING_ADMISSIONS => {
                        match command {
                            Some(command) => state.handle_command(command).await,
                            None => {
                                // All Producer handles were dropped: flush
                                // best-effort and wait for outstanding I/O.
                                commands_open = false;
                                state.begin_implicit_shutdown().await;
                            }
                        }
                    }
                    Some(completion) = completion_rx.recv() => {
                        state.handle_completion(completion).await;
                    }
                    _ = interval.tick() => {
                        state.handle_tick().await;
                    }
                    _ = sleep_until(timer) => {
                        state.handle_tick().await;
                    }
                }
                state.maybe_finish_shutdown().await;
            }
            debug!("Producer background task exited");
        });

        Ok(Self { command_tx })
    }

    /// Send a single message and return its metadata.
    ///
    /// The message is **buffered** internally and flushed when the buffer
    /// reaches `batch_size`, when `linger_ms` elapses, or on an explicit
    /// [`flush`](Self::flush). The returned `Future` resolves when the record
    /// is actually delivered, with that record's metadata or the error that
    /// prevented delivery.
    ///
    /// `send` waits if the buffer is full (`buffer_memory` /
    /// `buffer_records`), providing backpressure instead of unbounded memory
    /// growth. The delivery timeout starts when the call reaches the producer
    /// (before waiting for buffer space).
    pub async fn send(&self, record: ProducerRecord) -> Result<RecordMetadata> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::Send {
                record,
                result_tx: tx,
            })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Send a single record directly to the broker and wait for ack.
    ///
    /// This bypasses the accumulator: exactly **one** ProduceRequest is sent,
    /// with **no retries** and no batching with other records. The call still
    /// respects ordering:
    ///
    /// * already-buffered records are flushed first, so submission order on a
    ///   partition is preserved;
    /// * the request waits for the partition's in-flight batch and for one of
    ///   the target broker's [`max_in_flight_requests`](ProducerConfig::max_in_flight_requests)
    ///   permits.
    ///
    /// With idempotence enabled the request carries the partition's next
    /// sequence number; a definite rejection rolls it back, while an
    /// ambiguous failure (timeout/connection loss) or an identity error
    /// forces a fresh producer id/epoch before the next send. With a
    /// transactional id the call may only be made inside an open transaction
    /// and the batch carries the transactional marker. If the single attempt
    /// fails with a leader error (e.g. `NOT_LEADER_OR_FOLLOWER`), metadata is
    /// refreshed for the next call, but this call still returns the error.
    ///
    /// For buffered sends, use [`send`](Self::send) or
    /// [`send_batch`](Self::send_batch).
    pub async fn send_direct(&self, record: ProducerRecord) -> Result<RecordMetadata> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::SendDirect {
                record,
                result_tx: tx,
            })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Buffer a batch of records and return one [`RecordDelivery`] handle per
    /// record.
    ///
    /// Records are buffered by `(topic, partition)` and sent together the next
    /// time the producer flushes: on an explicit [`flush`](Self::flush) or
    /// [`close`](Self::close), when the buffered bytes reach `batch_size`
    /// (checked by `send_batch` itself as well), or on the next `linger_ms`
    /// tick.
    ///
    /// Each handle resolves to that record's [`RecordMetadata`] once the batch
    /// is delivered, or to an error if it cannot be delivered (no partition
    /// leader, broker error, delivery-timeout expiry, transaction abort,
    /// producer shutdown, ...). Failure of one record never hides the outcome
    /// of the others: every handle always resolves. See [`RecordDelivery`] for
    /// details.
    ///
    /// Buffering is atomic — if this method returns `Err`, nothing was
    /// buffered. Handles are returned in the same order as `records`.
    ///
    /// The whole batch reserves buffer budget at once: a batch larger than
    /// `buffer_memory` or with more than `buffer_records` records fails with
    /// [`KafkaError::BufferLimitExceeded`]; otherwise the call waits for space
    /// (backpressure) but does not wait for delivery. The delivery timeout
    /// starts at submission (before buffer-space waiting).
    ///
    /// # Example
    /// ```ignore
    /// let deliveries = producer
    ///     .send_batch(vec![
    ///         ProducerRecord::new("events", b"a".to_vec().into()),
    ///         ProducerRecord::new("events", b"b".to_vec().into()),
    ///     ])
    ///     .await?;
    /// producer.flush().await?;
    /// for delivery in deliveries {
    ///     let metadata = delivery.await?;
    ///     println!("{}[{}]@{}", metadata.topic, metadata.partition, metadata.offset);
    /// }
    /// ```
    pub async fn send_batch(&self, records: Vec<ProducerRecord>) -> Result<Vec<RecordDelivery>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::SendBatch { records, reply: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Force-flush the buffer and wait for every record submitted so far.
    ///
    /// Returns the first delivery error among records with an enqueue
    /// sequence below the call's target — including failures that already
    /// happened (for example a linger-triggered flush that failed before this
    /// call), so a failed record cannot be missed by a later flush. Every
    /// affected record's [`RecordDelivery`] (or `send()` future) is resolved
    /// with its own error. Failures are reported once: a barrier that covers a
    /// failure consumes it, so a later flush/close does not re-report errors
    /// already reported earlier. Records submitted by other tasks after the
    /// flush began do not delay this call.
    ///
    /// While a transaction commit/abort is in progress, `flush` still waits for
    /// records submitted before it.
    pub async fn flush(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::Flush { barrier: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Initialize the transactional producer.
    ///
    /// Finds the transaction coordinator and obtains a producer id/epoch for
    /// the configured `transactional_id`. Automatically invoked by
    /// [`begin_transaction`](Self::begin_transaction) when needed; calling it
    /// explicitly surfaces coordinator/authentication errors early.
    pub async fn init_transactions(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::InitTransactions { reply: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Begin a new transaction (Kafka EOS).
    ///
    /// All messages sent after this call and before
    /// [`commit_transaction`](Self::commit_transaction) /
    /// [`abort_transaction`](Self::abort_transaction) belong to the
    /// transaction and are only visible to consumers with
    /// `isolation.level=read_committed` once it commits.
    ///
    /// Requires the producer to be configured with
    /// [`ProducerConfig::with_transactional_id`]. Rejected with
    /// [`KafkaError::InvalidTransactionState`] while a commit/abort is in
    /// progress.
    pub async fn begin_transaction(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::BeginTransaction { reply: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Commit the current transaction, making its messages visible to
    /// read-committed consumers atomically.
    ///
    /// Flushes the buffer first; if any record of the transaction failed (or
    /// is still failing during the flush), commit returns that error without
    /// sending `EndTxn(commit)` and the transaction stays open so the caller
    /// can [`abort_transaction`](Self::abort_transaction). From the moment
    /// this call is processed until it returns, new sends and other
    /// transaction operations are rejected with
    /// [`KafkaError::InvalidTransactionState`].
    pub async fn commit_transaction(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::CommitTransaction { reply: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Abort the current transaction; its messages are discarded (marked
    /// aborted) by the broker.
    ///
    /// Pending admissions, buffered records, dispatch-backlog chunks and
    /// unsent direct requests are failed locally and never sent; in-flight
    /// requests are completed before `EndTxn(abort)` is issued. Allowed even
    /// after a fatal record/identity failure: the identity is then
    /// re-initialized before the next transaction. While the abort is in
    /// progress, new sends are rejected with
    /// [`KafkaError::InvalidTransactionState`].
    pub async fn abort_transaction(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::AbortTransaction { reply: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Commit consumer offsets as part of the current transaction
    /// (`TxnOffsetCommit`) — the consume-process-produce EOS bridge.
    ///
    /// The offsets are committed atomically with the transaction: they only
    /// become visible when [`commit_transaction`](Self::commit_transaction)
    /// succeeds. Pass the consumer group's generation and member id when
    /// using a real consumer (`-1` / `""` for simple commits).
    pub async fn send_offsets_to_transaction(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        offsets: HashMap<String, HashMap<i32, i64>>,
    ) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::SendOffsetsToTransaction {
                group_id: group_id.to_string(),
                generation_id,
                member_id: member_id.to_string(),
                offsets,
                reply: tx,
            })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Close the producer.
    ///
    /// Flushes all remaining buffered messages, waits for all in-flight sends
    /// to complete, and shuts down the background task. Returns the first
    /// unreported delivery failure among records submitted before the close.
    /// Rejected with [`KafkaError::InvalidTransactionState`] while a
    /// transaction commit/abort is in progress (an implicit shutdown on drop
    /// waits for it to finish instead).
    pub async fn close(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.command_tx
            .send(ProducerCommand::ShutdownWithAck { done: tx })
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        // Best effort: if the bounded channel is full the actor will still see
        // the channel close once this sender is dropped and flush then.
        let _ = self.command_tx.try_send(ProducerCommand::Shutdown);
    }
}

// ===========================================================================
// Internal unit tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn record_delivery_resolves_metadata() {
        let (tx, rx) = oneshot::channel::<DeliveryResult>();
        tx.send(Ok(RecordMetadata {
            topic: "t".into(),
            partition: 2,
            offset: 42,
            timestamp: 7,
        }))
        .unwrap();
        let delivery = RecordDelivery { receiver: rx };
        let meta = futures::executor::block_on(delivery.await_metadata()).unwrap();
        assert_eq!(meta.topic, "t");
        assert_eq!(meta.partition, 2);
        assert_eq!(meta.offset, 42);
        assert_eq!(meta.timestamp, 7);
    }

    #[test]
    fn record_delivery_maps_failure_and_dropped_sender_to_errors() {
        let (tx, rx) = oneshot::channel::<DeliveryResult>();
        tx.send(Err(KafkaError::PartitionNotFound("t".into(), 0)))
            .unwrap();
        let failure = futures::executor::block_on(RecordDelivery { receiver: rx });
        assert!(matches!(
            failure,
            Err(KafkaError::PartitionNotFound(ref t, 0)) if t == "t"
        ));

        // No explicit outcome (sender dropped, e.g. background task died):
        // the handle still resolves to an error instead of hanging or panicking.
        let (tx, rx) = oneshot::channel::<DeliveryResult>();
        drop(tx);
        let failed = futures::executor::block_on(RecordDelivery { receiver: rx });
        assert!(matches!(failed, Err(KafkaError::ConnectionClosed)));
    }

    #[test]
    fn record_wire_size_counts_value_key_and_headers() {
        let base = ProducerRecord::new("t", Bytes::from_static(b"value"));
        let with_key = base.clone().with_key(Bytes::from_static(b"key"));
        let with_headers = with_key.clone().with_headers(vec![Header {
            key: "h".into(),
            value: Bytes::from_static(b"hv"),
        }]);
        assert!(record_wire_size(&with_key) > record_wire_size(&base));
        assert!(record_wire_size(&with_headers) > record_wire_size(&with_key));
    }

    #[test]
    fn producer_record_builders_are_chainable() {
        let record = ProducerRecord::new("topic", Bytes::from_static(b"v"))
            .with_partition(3)
            .with_timestamp(99)
            .with_key(Bytes::from_static(b"k"))
            .with_headers(vec![Header {
                key: "h".into(),
                value: Bytes::from_static(b"hv"),
            }]);
        assert_eq!(record.topic, "topic");
        assert_eq!(record.partition, Some(3));
        assert_eq!(record.timestamp, Some(99));
        assert_eq!(record.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(record.value.as_deref(), Some(&b"v"[..]));
        assert!(!record.is_tombstone());
        assert_eq!(record.headers.len(), 1);
    }

    #[test]
    fn tombstone_and_value_builders_keep_null_versus_empty_distinct() {
        // `tombstone` produces a null value ...
        let tombstone = ProducerRecord::tombstone("topic").with_key("k");
        assert!(tombstone.is_tombstone());
        assert_eq!(tombstone.value, None);
        assert_eq!(tombstone.key.as_deref(), Some(&b"k"[..]));

        // ... while `new(topic, Bytes::new())` is an explicit empty value.
        let empty = ProducerRecord::new("topic", Bytes::new());
        assert!(!empty.is_tombstone());
        assert_eq!(empty.value, Some(Bytes::new()));
        assert_ne!(tombstone.value, empty.value);

        // `with_value` sets (or replaces) the value; `without_value` clears it.
        let set = ProducerRecord::tombstone("topic").with_value("v");
        assert_eq!(set.value.as_deref(), Some(&b"v"[..]));
        assert!(!set.is_tombstone());
        let cleared = set.without_value();
        assert_eq!(cleared.value, None);
        assert!(cleared.is_tombstone());
    }

    #[test]
    fn record_wire_size_treats_tombstone_value_as_zero_bytes() {
        let tombstone = ProducerRecord::tombstone("t").with_key(Bytes::from_static(b"key"));
        let empty = ProducerRecord::new("t", Bytes::new()).with_key(Bytes::from_static(b"key"));
        assert_eq!(
            record_wire_size(&tombstone),
            record_wire_size(&empty),
            "a null value has the same wire size as a zero-length value"
        );
        let with_value = tombstone.clone().with_value(Bytes::from_static(b"value"));
        assert_eq!(
            record_wire_size(&with_value),
            record_wire_size(&tombstone) + b"value".len()
        );
    }
}
