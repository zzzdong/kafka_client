//! Transaction state machine (Kafka EOS, KIP-98), producer identity and
//! idempotent sequence accounting.
//!
//! # Shared identity state
//!
//! Producer id/epoch, initialization status, a `generation` counter and the
//! transaction fatal marker live in [`ProducerShared`], shared with broker I/O
//! tasks. A chunk reserves its sequence range together with the current
//! `generation`; if the identity is reset (ambiguous failure, fatal broker
//! error, epoch bump) the generation increments and the sequence map is
//! cleared, so in-flight chunks from the old identity can never reuse or
//! corrupt the new identity's sequence numbers.
//!
//! # Failure policy
//!
//! * **Definitely not accepted** (local build failure, explicit broker
//!   rejection such as `MESSAGE_TOO_LARGE`/`INVALID_RECORD`): the chunk may
//!   roll its sequence back to its own base sequence.
//! * **Ambiguous** (timeout, connection loss, retry exhaustion, unknown
//!   server error): the batch may have been accepted, so its sequence must
//!   not be reused. The identity is marked for re-initialization (a new
//!   PID/epoch is obtained before the next send); for transactional producers
//!   the transaction becomes fatal and must be aborted.
//! * **Identity broken** (`UNKNOWN_PRODUCER_ID`, `PRODUCER_FENCED`,
//!   `INVALID_PRODUCER_EPOCH`, `OUT_OF_ORDER_SEQUENCE_NUMBER`, or a
//!   `DUPLICATE_SEQUENCE_NUMBER` that is not the acknowledgement of a retried
//!   in-flight chunk): same re-initialization/fatal treatment; the old PID is
//!   never used again.
//!
//! Control-plane RPCs (`InitProducerId`, coordinator lookup,
//! `AddPartitionsToTxn`, `TxnOffsetCommit`, `EndTxn`) still execute on the
//! actor thread (see the producer module docs for the limitation); every wait
//! is bounded by the configured delivery timeout.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::time::{Instant, timeout_at};
use tracing::{debug, warn};

use crate::cluster::{ClusterClient, CoordinatorKind, CoordinatorLookup};
use crate::error::{KafkaError, Result};
use crate::protocol::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, AddPartitionsToTxnRequest,
    AddPartitionsToTxnResponse, EndTxnRequest, EndTxnResponse, InitProducerIdRequest,
    InitProducerIdResponse, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};
use kafka_client_protocol::KafkaErrorCode;
use kafka_client_protocol::add_partitions_to_txn_request::{
    AddPartitionsToTxnTopic, AddPartitionsToTxnTransaction,
};
use kafka_client_protocol::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};

use super::accumulator::PartitionKey;
use super::config::ProducerConfig;
use super::retry::{remaining_until, retry_delay};

/// Per-partition idempotent sequence numbers, shared with broker tasks.
pub(crate) type SequenceNumbers = Arc<Mutex<HashMap<PartitionKey, i32>>>;

/// Shared producer identity/fatal state, shared with broker tasks.
pub(crate) type SharedProducer = Arc<Mutex<ProducerShared>>;

/// Lock the shared sequence map, recovering from a poisoned mutex instead of
/// panicking inside the producer (Q-04).
pub(crate) fn lock_sequences(
    sequences: &SequenceNumbers,
) -> MutexGuard<'_, HashMap<PartitionKey, i32>> {
    sequences
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Lock the shared identity state, recovering from a poisoned mutex.
pub(crate) fn lock_shared(shared: &SharedProducer) -> MutexGuard<'_, ProducerShared> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Identity/fatal state shared between the actor and broker I/O tasks.
#[derive(Debug)]
pub(crate) struct ProducerShared {
    /// Whether the producer is configured as idempotent.
    pub(crate) idempotent: bool,
    /// Whether the producer is configured as transactional.
    pub(crate) transactional: bool,
    pub(crate) producer_id: i64,
    pub(crate) producer_epoch: i16,
    /// Whether `InitProducerId` has completed for the current generation.
    pub(crate) initialized: bool,
    /// Incremented whenever the identity/sequence state is reset. Chunks
    /// reserve a sequence range under a generation and fail without touching
    /// the sequence map if the generation has moved on.
    pub(crate) generation: u64,
    /// Set after an ambiguous/identity failure: the next send must obtain a
    /// fresh PID/epoch before any sequence can be used.
    pub(crate) needs_reinit: bool,
    /// Fatal error of the currently open transaction, if any. Any delivery
    /// failure of a transactional record sets this; commit must fail and the
    /// caller must abort.
    pub(crate) txn_fatal: Option<KafkaError>,
}

impl ProducerShared {
    pub(crate) fn new(idempotent: bool, transactional: bool) -> Self {
        Self {
            idempotent,
            transactional,
            producer_id: -1,
            producer_epoch: -1,
            initialized: false,
            generation: 0,
            needs_reinit: false,
            txn_fatal: None,
        }
    }
}

/// Identity fields a record batch must carry.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProducerIdentity {
    pub(crate) idempotent: bool,
    pub(crate) producer_id: i64,
    pub(crate) producer_epoch: i16,
    /// Whether the batch belongs to an open transaction.
    pub(crate) transactional: bool,
}

/// Result of reserving sequence ranges for one request under an identity
/// snapshot.
pub(crate) struct ReservedSequences {
    /// Identity snapshot the reservation belongs to.
    pub(crate) identity: ProducerIdentity,
    /// Generation snapshot the reservation belongs to.
    pub(crate) generation: u64,
    /// `(base_sequence, sequence_reserved)` per requested partition, in order.
    pub(crate) ranges: Vec<(i32, bool)>,
}

/// Reserve sequence ranges for a batch of partitions under one identity
/// snapshot.
///
/// Holds the shared lock while allocating from the sequence map so a
/// concurrent identity reset (generation bump + map clear) cannot interleave
/// with the reservation. Returns `None` when the idempotent identity is not
/// ready (uninitialized or awaiting re-initialization); the actor then runs
/// `ensure_producer_id` before dispatching.
///
/// The returned `bool` per partition says whether the base sequence was
/// actually reserved (false for non-idempotent producers).
pub(crate) fn reserve_identity_and_sequences(
    shared: &SharedProducer,
    sequences: &SequenceNumbers,
    keys: &[(PartitionKey, usize)],
    transactional: bool,
) -> Option<ReservedSequences> {
    let sh = lock_shared(shared);
    if sh.idempotent && (!sh.initialized || sh.needs_reinit) {
        return None;
    }
    let identity = ProducerIdentity {
        idempotent: sh.idempotent,
        producer_id: sh.producer_id,
        producer_epoch: sh.producer_epoch,
        transactional,
    };
    let generation = sh.generation;
    let mut ranges = Vec::with_capacity(keys.len());
    if sh.idempotent {
        let mut map = lock_sequences(sequences);
        for (key, count) in keys {
            let entry = map.entry(key.clone()).or_insert(0);
            let base = *entry;
            *entry += *count as i32;
            ranges.push((base, true));
        }
    } else {
        for _ in keys {
            ranges.push((0, false));
        }
    }
    Some(ReservedSequences {
        identity,
        generation,
        ranges,
    })
}

/// Roll a partition's sequence back to `base_sequence`, but only if the
/// identity generation is still the one the chunk reserved under.
///
/// Only call this when the broker definitely did not accept the batch.
pub(crate) fn rollback_sequence_if_generation(
    shared: &SharedProducer,
    sequences: &SequenceNumbers,
    key: &PartitionKey,
    base_sequence: i32,
    expected_generation: u64,
) {
    let sh = lock_shared(shared);
    if !sh.idempotent {
        return;
    }
    if sh.generation != expected_generation || !sh.initialized || sh.needs_reinit {
        return;
    }
    lock_sequences(sequences).insert(key.clone(), base_sequence);
}

/// Mark the identity as unusable after an ambiguous or identity-broken
/// failure: bump the generation, invalidate the sequence map, and mark the
/// transaction fatal when transactional.
pub(crate) fn record_identity_failure(
    shared: &SharedProducer,
    sequences: &SequenceNumbers,
    expected_generation: u64,
    error: &KafkaError,
) {
    let mut sh = lock_shared(shared);
    if sh.transactional {
        sh.txn_fatal.get_or_insert_with(|| error.clone());
    }
    if !sh.idempotent {
        return;
    }
    if sh.generation != expected_generation {
        // Another failure (or the actor) already reset the identity; do not
        // bump the generation again and invalidate the new identity.
        return;
    }
    sh.needs_reinit = true;
    sh.initialized = false;
    sh.generation = sh.generation.wrapping_add(1);
    lock_sequences(sequences).clear();
}

/// Record a transaction-fatal delivery failure without resetting identity.
///
/// A transactional producer must never commit a partially failed
/// transaction; once any record fails, `commit` returns this error and the
/// caller must abort.
pub(crate) fn mark_txn_failed(shared: &SharedProducer, error: &KafkaError) {
    let mut sh = lock_shared(shared);
    if sh.transactional {
        sh.txn_fatal.get_or_insert_with(|| error.clone());
    }
}

/// Transaction state machine (Kafka EOS, KIP-98).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnState {
    /// No transaction in progress; the producer can begin one.
    Ready,
    /// A transaction is open; sends are part of it until commit/abort.
    InTransaction,
}

/// Transaction / idempotence state owned by the producer actor.
pub(crate) struct TxnManager {
    cluster: Arc<ClusterClient>,
    config: ProducerConfig,
    shared: SharedProducer,
    sequences: SequenceNumbers,
    state: TxnState,
    /// Transaction coordinator address (lazily resolved).
    coordinator: Option<SocketAddr>,
    /// Partitions already added to the current transaction.
    txn_partitions: HashSet<PartitionKey>,
    /// Whether the coordinator has moved the current transaction out of the
    /// `Empty` state (an `AddPartitionsToTxn` or `AddOffsetsToTxn` succeeded
    /// or its outcome is uncertain). `EndTxn` is only valid once the broker
    /// started the transaction; sending it for an empty transaction fails
    /// with `INVALID_TXN_STATE`.
    txn_broker_started: bool,
    /// Per-partition sequence numbers at transaction start. The broker rolls
    /// back the sequence state of an *aborted* transaction, so the local
    /// counters are restored to this snapshot on abort to stay in sync (only
    /// when the identity has not been reset in the meantime).
    txn_start_sequences: HashMap<PartitionKey, i32>,
}

impl TxnManager {
    pub(crate) fn new(cluster: Arc<ClusterClient>, config: ProducerConfig) -> Self {
        let shared = Arc::new(Mutex::new(ProducerShared::new(
            config.enable_idempotence,
            config.transactional_id.is_some(),
        )));
        Self {
            cluster,
            config,
            shared,
            sequences: Arc::new(Mutex::new(HashMap::new())),
            state: TxnState::Ready,
            coordinator: None,
            txn_partitions: HashSet::new(),
            txn_broker_started: false,
            txn_start_sequences: HashMap::new(),
        }
    }

    pub(crate) fn shared(&self) -> SharedProducer {
        Arc::clone(&self.shared)
    }

    pub(crate) fn sequences(&self) -> SequenceNumbers {
        Arc::clone(&self.sequences)
    }

    pub(crate) fn is_transactional(&self) -> bool {
        self.config.transactional_id.is_some()
    }

    pub(crate) fn txn_id(&self) -> Option<&str> {
        self.config.transactional_id.as_deref()
    }

    pub(crate) fn in_transaction(&self) -> bool {
        self.state == TxnState::InTransaction
    }

    /// Whether the idempotent identity is ready for a new reservation.
    pub(crate) fn identity_ready(&self) -> bool {
        let sh = lock_shared(&self.shared);
        !sh.idempotent || (sh.initialized && !sh.needs_reinit)
    }

    /// Fatal error of the open transaction, if any.
    pub(crate) fn fatal_error(&self) -> Option<KafkaError> {
        lock_shared(&self.shared).txn_fatal.clone()
    }

    /// Record a transaction-fatal delivery failure without re-initializing.
    pub(crate) fn mark_txn_failed(&mut self, error: KafkaError) {
        mark_txn_failed(&self.shared, &error);
        self.txn_partitions.clear();
    }

    /// Reset identity state after a fatal transaction/idempotence error.
    ///
    /// The transaction is over locally (`Ready`), the sequence state is
    /// cleared and `needs_reinit` forces a fresh PID/epoch before the next
    /// send/transaction. The caller has already received the error.
    pub(crate) fn handle_fatal_txn_error(&mut self, code: KafkaErrorCode) {
        self.handle_fatal_error(
            &KafkaError::TransactionError(code),
            format!("Fatal transaction error {code}"),
        );
    }

    fn handle_fatal_error(&mut self, error: &KafkaError, context: impl std::fmt::Display) {
        warn!("{context}, producer id will be re-initialized");
        {
            let mut sh = lock_shared(&self.shared);
            sh.needs_reinit = true;
            sh.initialized = false;
            sh.generation = sh.generation.wrapping_add(1);
            sh.txn_fatal = None;
            lock_sequences(&self.sequences).clear();
        }
        self.state = TxnState::Ready;
        self.txn_partitions.clear();
        self.txn_broker_started = false;
        self.txn_start_sequences.clear();
        self.coordinator = None;
        let _ = error;
    }

    fn clear_txn_fatal(&mut self) {
        lock_shared(&self.shared).txn_fatal = None;
    }

    /// Mark the identity broken while keeping the transaction open so the
    /// caller can abort it. Bumps the generation and clears sequences.
    fn fail_identity(&mut self, error: &KafkaError) {
        let generation = lock_shared(&self.shared).generation;
        record_identity_failure(&self.shared, &self.sequences, generation, error);
        self.txn_partitions.clear();
    }

    /// Obtain (or refresh) a producer id + epoch.
    ///
    /// For transactional producers the `InitProducerId` request goes through
    /// the transaction coordinator and carries the transactional id. Every
    /// attempt and the coordinator lookup are bounded by the delivery
    /// timeout. A fresh PID/epoch invalidates all per-partition sequence
    /// numbers and bumps the shared generation.
    pub(crate) async fn ensure_producer_id(&mut self) -> Result<()> {
        {
            let sh = lock_shared(&self.shared);
            if sh.initialized && !sh.needs_reinit {
                return Ok(());
            }
        }
        let deadline = Instant::now() + Duration::from_millis(self.config.delivery_timeout_ms);
        let txn_id = self.config.transactional_id.clone();
        let coordinator = if let Some(ref txn_id) = txn_id {
            Some(
                find_coordinator(
                    &self.cluster,
                    txn_id,
                    CoordinatorKind::Transaction,
                    deadline,
                )
                .await?,
            )
        } else {
            None
        };

        let mut last_error = None;
        for attempt in 0..self.config.retries.max(1) {
            if remaining_until(deadline).is_none() {
                last_error = Some(KafkaError::RequestTimeout);
                break;
            }

            let request = InitProducerIdRequest {
                transactional_id: txn_id.clone(),
                transaction_timeout_ms: self.config.transaction_timeout_ms,
                producer_id: -1,
                producer_epoch: -1,
                enable2_pc: false,
                keep_prepared_txn: false,
            };
            let response: Result<InitProducerIdResponse> = match coordinator {
                Some(addr) => timeout_at(deadline, self.cluster.send_to_broker(addr, &request))
                    .await
                    .unwrap_or(Err(KafkaError::RequestTimeout)),
                None => timeout_at(deadline, self.cluster.send_to_any_broker(&request))
                    .await
                    .unwrap_or(Err(KafkaError::RequestTimeout)),
            };

            match response {
                Ok(resp) if resp.error_code == 0 => {
                    {
                        let mut sh = lock_shared(&self.shared);
                        sh.producer_id = resp.producer_id;
                        sh.producer_epoch = resp.producer_epoch;
                        sh.initialized = true;
                        sh.needs_reinit = false;
                        sh.generation = sh.generation.wrapping_add(1);
                        lock_sequences(&self.sequences).clear();
                    }
                    self.coordinator = coordinator;
                    debug!(
                        "Obtained producer_id={}, epoch={} (attempt {})",
                        resp.producer_id,
                        resp.producer_epoch,
                        attempt + 1
                    );
                    return Ok(());
                }
                Ok(resp) => {
                    let code = KafkaErrorCode::from_i16(resp.error_code);
                    let err = KafkaError::ProduceError(code);
                    warn!(
                        "InitProducerId failed with {} (attempt {})",
                        err,
                        attempt + 1
                    );
                    last_error = Some(err);
                    if !KafkaError::broker_code_is_retryable(code)
                        || attempt + 1 >= self.config.retries.max(1)
                    {
                        break;
                    }
                }
                Err(e) => {
                    warn!(
                        "Failed to init producer id (attempt {}): {}",
                        attempt + 1,
                        e
                    );
                    let retryable = e.is_retryable();
                    last_error = Some(e);
                    if !retryable || attempt + 1 >= self.config.retries.max(1) {
                        break;
                    }
                }
            }

            if let Some(remaining) = remaining_until(deadline) {
                tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
            }
        }
        Err(last_error.unwrap_or(KafkaError::RequestTimeout))
    }

    /// Begin a new transaction. Automatically initializes the producer id if
    /// needed (equivalent to calling [`init_transactions`] first).
    pub(crate) async fn begin(&mut self) -> Result<()> {
        if !self.is_transactional() {
            return Err(KafkaError::InvalidConfiguration(
                "Producer is not configured with a transactional_id".into(),
            ));
        }
        if self.state != TxnState::Ready {
            return Err(KafkaError::InvalidTransactionState(
                "a transaction is already in progress".into(),
            ));
        }
        self.ensure_producer_id().await?;
        self.txn_partitions.clear();
        self.txn_broker_started = false;
        self.txn_start_sequences = lock_sequences(&self.sequences).clone();
        self.clear_txn_fatal();
        self.state = TxnState::InTransaction;
        debug!("Transaction begun");
        Ok(())
    }

    /// Commit the current transaction (`EndTxn(commit=true)`).
    ///
    /// The caller must have flushed every record belonging to the transaction
    /// first. A fatal record failure in the transaction makes commit return
    /// that error without sending `EndTxn`; the caller must abort.
    pub(crate) async fn commit(&mut self) -> Result<()> {
        if self.state != TxnState::InTransaction {
            return Err(KafkaError::InvalidTransactionState(
                "no transaction in progress".into(),
            ));
        }
        if let Some(fatal) = self.fatal_error() {
            return Err(fatal);
        }
        let deadline = Instant::now() + Duration::from_millis(self.config.delivery_timeout_ms);
        self.end_transaction(true, deadline).await
    }

    /// Abort the current transaction (`EndTxn(commit=false)`).
    ///
    /// The caller must have discarded buffered records and waited for
    /// in-flight requests before calling this. Works even after a fatal
    /// failure: the identity is then re-initialized before the next
    /// transaction.
    pub(crate) async fn abort(&mut self) -> Result<()> {
        if self.state != TxnState::InTransaction {
            return Err(KafkaError::InvalidTransactionState(
                "no transaction in progress".into(),
            ));
        }
        let deadline = Instant::now() + Duration::from_millis(self.config.delivery_timeout_ms);
        let result = self.end_transaction(false, deadline).await;
        if result.is_ok() {
            self.clear_txn_fatal();
        }
        result
    }

    async fn end_transaction(&mut self, committed: bool, deadline: Instant) -> Result<()> {
        let txn_id = self
            .config
            .transactional_id
            .clone()
            .expect("end_transaction requires a transactional_id");
        if !self.txn_broker_started {
            // Nothing was registered with the coordinator, so the transaction
            // is still in Kafka's Empty state and an EndTxn request would be
            // rejected with INVALID_TXN_STATE. Finish locally instead.
            if !committed {
                let restore = {
                    let sh = lock_shared(&self.shared);
                    !sh.needs_reinit && sh.generation > 0
                };
                if restore {
                    *lock_sequences(&self.sequences) =
                        std::mem::take(&mut self.txn_start_sequences);
                }
            }
            self.txn_start_sequences.clear();
            self.txn_partitions.clear();
            self.clear_txn_fatal();
            self.state = TxnState::Ready;
            debug!(
                "Transaction {} locally (no broker-side transaction state)",
                if committed { "committed" } else { "aborted" }
            );
            return Ok(());
        }
        let producer_id = lock_shared(&self.shared).producer_id;
        let producer_epoch = lock_shared(&self.shared).producer_epoch;
        let mut coordinator = match self.coordinator {
            Some(addr) => addr,
            None => {
                let addr = find_coordinator(
                    &self.cluster,
                    &txn_id,
                    CoordinatorKind::Transaction,
                    deadline,
                )
                .await?;
                self.coordinator = Some(addr);
                addr
            }
        };

        let mut last_error = None;
        for attempt in 0..self.config.retries.max(1) {
            if remaining_until(deadline).is_none() {
                last_error = Some(KafkaError::RequestTimeout);
                break;
            }

            let request = EndTxnRequest {
                transactional_id: txn_id.clone(),
                producer_id,
                producer_epoch,
                committed,
            };
            let response: Result<EndTxnResponse> =
                timeout_at(deadline, self.cluster.send_to_broker(coordinator, &request))
                    .await
                    .unwrap_or(Err(KafkaError::RequestTimeout));

            match response {
                Ok(resp) => {
                    let code = KafkaErrorCode::from_i16(resp.error_code);
                    if code.is_ok() {
                        // KIP-890 (EndTxn v5+): the broker may return the
                        // current producer id/epoch — adopt it so a fenced or
                        // recovered producer keeps working.
                        let previous_epoch = lock_shared(&self.shared).producer_epoch;
                        let mut epoch_changed = false;
                        {
                            let mut sh = lock_shared(&self.shared);
                            if resp.producer_id != -1 && resp.producer_epoch != -1 {
                                epoch_changed = resp.producer_epoch != previous_epoch;
                                sh.producer_id = resp.producer_id;
                                sh.producer_epoch = resp.producer_epoch;
                            }
                        }
                        if epoch_changed {
                            let mut sh = lock_shared(&self.shared);
                            sh.initialized = true;
                            sh.needs_reinit = false;
                            sh.generation = sh.generation.wrapping_add(1);
                            lock_sequences(&self.sequences).clear();
                            self.txn_start_sequences.clear();
                        } else if !committed {
                            let restore = {
                                let sh = lock_shared(&self.shared);
                                !sh.needs_reinit && sh.generation > 0
                            };
                            if restore {
                                // The broker reverts per-partition sequence
                                // numbers for aborted transactions; mirror that
                                // locally so the next transaction restarts from
                                // the same sequence the broker expects.
                                *lock_sequences(&self.sequences) =
                                    std::mem::take(&mut self.txn_start_sequences);
                            }
                        }
                        self.txn_start_sequences.clear();
                        self.state = TxnState::Ready;
                        self.txn_partitions.clear();
                        self.txn_broker_started = false;
                        if committed {
                            self.clear_txn_fatal();
                        }
                        debug!(
                            "Transaction {}",
                            if committed { "committed" } else { "aborted" }
                        );
                        return Ok(());
                    }
                    let err = KafkaError::TransactionError(code);
                    if KafkaError::broker_code_is_retryable(code) {
                        if code == KafkaErrorCode::NOT_COORDINATOR
                            && remaining_until(deadline).is_some()
                            && let Ok(addr) = find_coordinator(
                                &self.cluster,
                                &txn_id,
                                CoordinatorKind::Transaction,
                                deadline,
                            )
                            .await
                        {
                            self.coordinator = Some(addr);
                            coordinator = addr;
                        }
                        warn!(
                            "EndTxn(committed={}) retriable error {} (attempt {})",
                            committed,
                            code,
                            attempt + 1
                        );
                        last_error = Some(err);
                        if let Some(remaining) = remaining_until(deadline) {
                            tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                        }
                        continue;
                    }
                    self.handle_fatal_txn_error(code);
                    return Err(err);
                }
                Err(e) => {
                    let retryable = e.is_retryable();
                    last_error = Some(e.clone());
                    if !retryable {
                        self.handle_fatal_error(
                            &e,
                            format!("EndTxn(committed={committed}) failed with {e}"),
                        );
                        return Err(e);
                    }
                    if let Some(remaining) = remaining_until(deadline) {
                        tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                    }
                }
            }
        }
        // EndTxn outcome is unknown: reset identity and leave the transaction
        // so the next transaction re-initializes the producer id.
        let error = last_error.unwrap_or(KafkaError::RequestTimeout);
        self.handle_fatal_error(&error, format!("EndTxn(committed={committed}) failed"));
        Err(error)
    }

    /// Lazily register partitions with the transaction coordinator before
    /// producing to them (once per partition per transaction).
    ///
    /// Identity/fatal errors are no longer treated as recoverable: the
    /// producer id is invalidated and the transaction must be aborted.
    pub(crate) async fn add_partitions_to_txn(
        &mut self,
        partitions: &[PartitionKey],
    ) -> Result<()> {
        let pending: Vec<PartitionKey> = partitions
            .iter()
            .filter(|key| !self.txn_partitions.contains(*key))
            .cloned()
            .collect();
        if pending.is_empty() {
            return Ok(());
        }

        let txn_id = self
            .config
            .transactional_id
            .clone()
            .expect("add_partitions_to_txn requires a transactional_id");
        let mut coordinator = self.coordinator.ok_or(KafkaError::NoCoordinator)?;
        let deadline = Instant::now() + Duration::from_millis(self.config.delivery_timeout_ms);

        let mut by_topic: HashMap<String, Vec<i32>> = HashMap::new();
        for (topic, partition) in &pending {
            by_topic.entry(topic.clone()).or_default().push(*partition);
        }

        let mut last_error: Option<KafkaError> = None;
        for attempt in 0..self.config.retries.max(1) {
            if remaining_until(deadline).is_none() {
                last_error = Some(KafkaError::RequestTimeout);
                break;
            }
            let (producer_id, producer_epoch) = {
                let sh = lock_shared(&self.shared);
                (sh.producer_id, sh.producer_epoch)
            };

            let topics: Vec<AddPartitionsToTxnTopic> = by_topic
                .iter()
                .map(|(name, partitions)| AddPartitionsToTxnTopic {
                    name: name.clone(),
                    partitions: partitions.clone(),
                })
                .collect();
            let request = AddPartitionsToTxnRequest {
                transactions: vec![AddPartitionsToTxnTransaction {
                    transactional_id: txn_id.clone(),
                    producer_id,
                    producer_epoch,
                    verify_only: false,
                    topics: topics.clone(),
                }],
                v3_and_below_transactional_id: txn_id.clone(),
                v3_and_below_producer_id: producer_id,
                v3_and_below_producer_epoch: producer_epoch,
                v3_and_below_topics: topics,
            };
            let response: Result<AddPartitionsToTxnResponse> =
                timeout_at(deadline, self.cluster.send_to_broker(coordinator, &request))
                    .await
                    .unwrap_or(Err(KafkaError::RequestTimeout));

            match response {
                Ok(resp) => {
                    let mut first_error = None;
                    if !resp.results_by_transaction.is_empty() {
                        if resp.error_code != 0 {
                            first_error = Some(KafkaErrorCode::from_i16(resp.error_code));
                        }
                        for tr in &resp.results_by_transaction {
                            for t in &tr.topic_results {
                                for p in &t.results_by_partition {
                                    if p.partition_error_code != 0 {
                                        first_error =
                                            Some(KafkaErrorCode::from_i16(p.partition_error_code));
                                    }
                                }
                            }
                        }
                    } else {
                        for t in &resp.results_by_topic_v3_and_below {
                            for p in &t.results_by_partition {
                                if p.partition_error_code != 0 {
                                    first_error =
                                        Some(KafkaErrorCode::from_i16(p.partition_error_code));
                                }
                            }
                        }
                    }

                    match first_error {
                        None => {
                            for key in &pending {
                                self.txn_partitions.insert(key.clone());
                            }
                            self.txn_broker_started = true;
                            debug!("Added {} partitions to transaction", pending.len());
                            return Ok(());
                        }
                        Some(code) => {
                            let err = KafkaError::TransactionError(code);
                            if KafkaError::broker_code_is_retryable(code) {
                                if code == KafkaErrorCode::NOT_COORDINATOR
                                    && remaining_until(deadline).is_some()
                                    && let Ok(addr) = find_coordinator(
                                        &self.cluster,
                                        &txn_id,
                                        CoordinatorKind::Transaction,
                                        deadline,
                                    )
                                    .await
                                {
                                    self.coordinator = Some(addr);
                                    coordinator = addr;
                                }
                                warn!(
                                    "AddPartitionsToTxn retriable error {} (attempt {})",
                                    code,
                                    attempt + 1
                                );
                                last_error = Some(err);
                                if let Some(remaining) = remaining_until(deadline) {
                                    tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                                }
                                continue;
                            }
                            if is_identity_error_code(code) {
                                // Fenced/unknown producer id: the transaction
                                // cannot continue with this identity.
                                self.fail_identity(&err);
                            } else {
                                self.mark_txn_failed(err.clone());
                            }
                            return Err(err);
                        }
                    }
                }
                Err(e) => {
                    let retryable = e.is_retryable();
                    last_error = Some(e.clone());
                    if !retryable {
                        self.txn_broker_started = true;
                        self.mark_txn_failed(e.clone());
                        return Err(e);
                    }
                    if let Some(remaining) = remaining_until(deadline) {
                        tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                    }
                }
            }
        }
        let error = last_error.unwrap_or(KafkaError::RequestTimeout);
        // Retry exhaustion is ambiguous: the partitions may or may not be
        // registered. Invalidate the identity and require an abort.
        self.txn_broker_started = true;
        self.fail_identity(&error);
        Err(error)
    }

    /// Prepare the transaction for a group's offsets (`AddOffsetsToTxn`).
    ///
    /// Kafka requires this request to the *transaction* coordinator before
    /// `TxnOffsetCommit` may be sent to the *group* coordinator.
    async fn add_offsets_to_txn(&mut self, group_id: &str, deadline: Instant) -> Result<()> {
        let txn_id = self
            .config
            .transactional_id
            .clone()
            .expect("add_offsets_to_txn requires a transactional_id");
        let mut coordinator = match self.coordinator {
            Some(addr) => addr,
            None => {
                let addr = find_coordinator(
                    &self.cluster,
                    &txn_id,
                    CoordinatorKind::Transaction,
                    deadline,
                )
                .await?;
                self.coordinator = Some(addr);
                addr
            }
        };

        let mut last_error = None;
        for attempt in 0..self.config.retries.max(1) {
            if remaining_until(deadline).is_none() {
                last_error = Some(KafkaError::RequestTimeout);
                break;
            }
            let (producer_id, producer_epoch) = {
                let sh = lock_shared(&self.shared);
                (sh.producer_id, sh.producer_epoch)
            };
            let request = AddOffsetsToTxnRequest {
                transactional_id: txn_id.clone(),
                producer_id,
                producer_epoch,
                group_id: group_id.to_string(),
            };
            let response: Result<AddOffsetsToTxnResponse> = timeout_at(
                deadline,
                self.cluster
                    .send_to_broker::<_, AddOffsetsToTxnResponse>(coordinator, &request),
            )
            .await
            .unwrap_or(Err(KafkaError::RequestTimeout));
            match response {
                Ok(resp) => {
                    let code = KafkaErrorCode::from_i16(resp.error_code);
                    if code.is_ok() {
                        self.txn_broker_started = true;
                        debug!("AddOffsetsToTxn succeeded for group {}", group_id);
                        return Ok(());
                    }
                    let err = KafkaError::TransactionError(code);
                    if KafkaError::broker_code_is_retryable(code) {
                        if code == KafkaErrorCode::NOT_COORDINATOR
                            && remaining_until(deadline).is_some()
                            && let Ok(addr) = find_coordinator(
                                &self.cluster,
                                &txn_id,
                                CoordinatorKind::Transaction,
                                deadline,
                            )
                            .await
                        {
                            self.coordinator = Some(addr);
                            coordinator = addr;
                        }
                        last_error = Some(err);
                        if let Some(remaining) = remaining_until(deadline) {
                            tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                        }
                        continue;
                    }
                    if is_identity_error_code(code) {
                        self.fail_identity(&err);
                    } else {
                        self.mark_txn_failed(err.clone());
                    }
                    return Err(err);
                }
                Err(e) => {
                    last_error = Some(e.clone());
                    if !e.is_retryable() {
                        self.txn_broker_started = true;
                        self.mark_txn_failed(e.clone());
                        return Err(e);
                    }
                    if let Some(remaining) = remaining_until(deadline) {
                        tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                    }
                }
            }
        }
        let error = last_error.unwrap_or(KafkaError::RequestTimeout);
        self.txn_broker_started = true;
        self.fail_identity(&error);
        Err(error)
    }

    /// Commit consumer offsets as part of the current transaction
    /// (`TxnOffsetCommit`), the consume-process-produce EOS bridge.
    pub(crate) async fn send_offsets_to_transaction(
        &mut self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        offsets: HashMap<String, HashMap<i32, i64>>,
    ) -> Result<()> {
        if self.state != TxnState::InTransaction {
            return Err(KafkaError::InvalidTransactionState(
                "offsets can only be committed inside a transaction".into(),
            ));
        }
        if let Some(fatal) = self.fatal_error() {
            return Err(fatal);
        }
        let txn_id = self
            .config
            .transactional_id
            .clone()
            .expect("send_offsets_to_transaction requires a transactional_id");
        let deadline = Instant::now() + Duration::from_millis(self.config.delivery_timeout_ms);
        // The transaction coordinator must first prepare the group for offsets
        // (AddOffsetsToTxn); only then may TxnOffsetCommit be sent to the
        // group coordinator.
        self.add_offsets_to_txn(group_id, deadline).await?;
        // TxnOffsetCommit is handled by the *group* coordinator.
        let mut group_coordinator =
            find_coordinator(&self.cluster, group_id, CoordinatorKind::Group, deadline).await?;

        let topics: Vec<TxnOffsetCommitRequestTopic> = offsets
            .into_iter()
            .map(|(name, partitions)| TxnOffsetCommitRequestTopic {
                name,
                partitions: partitions
                    .into_iter()
                    .map(
                        |(partition_index, committed_offset)| TxnOffsetCommitRequestPartition {
                            partition_index,
                            committed_offset,
                            committed_leader_epoch: -1,
                            committed_metadata: None,
                        },
                    )
                    .collect(),
            })
            .collect();

        let mut last_error = None;
        for attempt in 0..self.config.retries.max(1) {
            if remaining_until(deadline).is_none() {
                last_error = Some(KafkaError::RequestTimeout);
                break;
            }
            let (producer_id, producer_epoch) = {
                let sh = lock_shared(&self.shared);
                (sh.producer_id, sh.producer_epoch)
            };
            let request = TxnOffsetCommitRequest {
                transactional_id: txn_id.clone(),
                group_id: group_id.to_string(),
                producer_id,
                producer_epoch,
                generation_id,
                member_id: member_id.to_string(),
                group_instance_id: None,
                topics: topics.clone(),
            };
            let response: Result<TxnOffsetCommitResponse> = timeout_at(
                deadline,
                self.cluster.send_to_broker(group_coordinator, &request),
            )
            .await
            .unwrap_or(Err(KafkaError::RequestTimeout));
            match response {
                Ok(resp) => {
                    let mut first_error = None;
                    for t in &resp.topics {
                        for p in &t.partitions {
                            if p.error_code != 0 {
                                first_error = Some(KafkaErrorCode::from_i16(p.error_code));
                            }
                        }
                    }
                    match first_error {
                        None => {
                            debug!("Committed offsets in transaction for group {}", group_id);
                            return Ok(());
                        }
                        Some(code) => {
                            let err = KafkaError::OffsetCommitError(code);
                            if KafkaError::broker_code_is_retryable(code) {
                                if code == KafkaErrorCode::NOT_COORDINATOR
                                    && remaining_until(deadline).is_some()
                                    && let Ok(addr) = find_coordinator(
                                        &self.cluster,
                                        group_id,
                                        CoordinatorKind::Group,
                                        deadline,
                                    )
                                    .await
                                {
                                    group_coordinator = addr;
                                }
                                last_error = Some(err);
                                if let Some(remaining) = remaining_until(deadline) {
                                    tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                                }
                                continue;
                            }
                            self.mark_txn_failed(err.clone());
                            return Err(err);
                        }
                    }
                }
                Err(e) => {
                    let retryable = e.is_retryable();
                    last_error = Some(e.clone());
                    if !retryable {
                        self.mark_txn_failed(e.clone());
                        return Err(e);
                    }
                    if let Some(remaining) = remaining_until(deadline) {
                        tokio::time::sleep(retry_delay(attempt).min(remaining)).await;
                    }
                }
            }
        }
        let error = last_error.unwrap_or(KafkaError::RequestTimeout);
        self.fail_identity(&error);
        Err(error)
    }
}

/// Broker error codes that mean the idempotent producer identity is unusable.
pub(crate) fn is_identity_error_code(code: KafkaErrorCode) -> bool {
    code == KafkaErrorCode::UNKNOWN_PRODUCER_ID
        || code == KafkaErrorCode::PRODUCER_FENCED
        || code == KafkaErrorCode::INVALID_PRODUCER_EPOCH
        || code == KafkaErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER
}

/// Resolve the socket address of a group or transaction coordinator.
///
/// Thin adapter over the shared `cluster::find_coordinator` lookup with the
/// transactional producer's policy: `CoordinatorLookup::transaction(deadline)`
/// retries retryable broker codes (500 ms) and transport/DNS failures (200 ms)
/// for up to 10 attempts, with every wait and RPC bounded by `deadline`.
///
/// Contract:
/// * a deadline that has elapsed (or an RPC still waiting at the deadline)
///   returns [`KafkaError::RequestTimeout`];
/// * a response with no usable coordinator host/port returns
///   [`KafkaError::NoCoordinator`];
/// * broker errors return a structured [`KafkaError::BrokerError`] with
///   `operation = "find_coordinator({key})"`, the original code and the
///   broker's message (fallback: "broker rejected the coordinator lookup").
///   When a retryable code exhausts the attempt budget before the deadline this
///   structured error is returned instead of a generic timeout, so the last
///   broker-reported cause stays visible;
/// * transport and DNS errors returned after retries keep their structured I/O
///   kind/source.
pub(crate) async fn find_coordinator(
    cluster: &Arc<ClusterClient>,
    key: &str,
    kind: CoordinatorKind,
    deadline: Instant,
) -> Result<SocketAddr> {
    crate::cluster::find_coordinator(cluster, key, kind, CoordinatorLookup::transaction(deadline))
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str, partition: i32) -> PartitionKey {
        (name.to_string(), partition)
    }

    fn state(idempotent: bool, transactional: bool) -> (SharedProducer, SequenceNumbers) {
        (
            Arc::new(Mutex::new(ProducerShared::new(idempotent, transactional))),
            Arc::new(Mutex::new(HashMap::new())),
        )
    }

    fn install_identity(
        shared: &SharedProducer,
        sequences: &SequenceNumbers,
        pid: i64,
        epoch: i16,
    ) -> u64 {
        let mut sh = lock_shared(shared);
        sh.producer_id = pid;
        sh.producer_epoch = epoch;
        sh.initialized = true;
        sh.needs_reinit = false;
        sh.generation = sh.generation.wrapping_add(1);
        lock_sequences(sequences).clear();
        sh.generation
    }

    #[test]
    fn reservation_requires_ready_identity_for_idempotent_producers() {
        let (shared, sequences) = state(true, false);
        let k = key("t", 0);
        assert!(
            reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 1)], false).is_none(),
            "uninitialized idempotent producer must not reserve sequences"
        );

        install_identity(&shared, &sequences, 7, 1);
        let reserved =
            reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 3)], false)
                .expect("initialized identity");
        assert_eq!(reserved.identity.producer_id, 7);
        assert_eq!(reserved.identity.producer_epoch, 1);
        assert_eq!(reserved.ranges, vec![(0, true)]);
        let reserved2 =
            reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 2)], false).unwrap();
        assert_eq!(reserved.generation, reserved2.generation);
        assert_eq!(reserved2.ranges, vec![(3, true)]);
    }

    #[test]
    fn non_idempotent_producer_never_reserves_sequences() {
        let (shared, sequences) = state(false, false);
        let k = key("t", 0);
        let reserved =
            reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 4)], false)
                .expect("non-idempotent producer needs no identity");
        assert!(!reserved.identity.idempotent);
        assert_eq!(reserved.ranges, vec![(0, false)]);
        assert!(lock_sequences(&sequences).is_empty());
    }

    #[test]
    fn not_accepted_failure_rolls_back_within_the_same_generation() {
        let (shared, sequences) = state(true, false);
        let k = key("t", 0);
        let generation = install_identity(&shared, &sequences, 7, 1);
        reserve_identity_and_sequences(
            &shared,
            &sequences,
            &[(k.clone(), 4), (key("t", 1), 2)],
            false,
        )
        .unwrap();
        assert_eq!(lock_sequences(&sequences).get(&k), Some(&4));

        rollback_sequence_if_generation(&shared, &sequences, &k, 0, generation);
        assert_eq!(lock_sequences(&sequences).get(&k), Some(&0));
        // Other partitions are untouched.
        assert_eq!(lock_sequences(&sequences).get(&key("t", 1)), Some(&2));
    }

    #[test]
    fn rollback_is_ignored_after_identity_generation_changed() {
        let (shared, sequences) = state(true, false);
        let k = key("t", 0);
        let old_generation = install_identity(&shared, &sequences, 7, 1);
        reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 4)], false).unwrap();

        // Ambiguous failure resets the identity (generation bump, map clear).
        let error = KafkaError::RequestTimeout;
        record_identity_failure(&shared, &sequences, old_generation, &error);
        let new_generation = lock_shared(&shared).generation;
        assert_ne!(old_generation, new_generation);

        // A stale "not accepted" report from the old generation must not
        // inject the old base into the new sequence map.
        install_identity(&shared, &sequences, 8, 2);
        reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 1)], false).unwrap();
        assert_eq!(lock_sequences(&sequences).get(&k), Some(&1));
        rollback_sequence_if_generation(&shared, &sequences, &k, 0, old_generation);
        assert_eq!(
            lock_sequences(&sequences).get(&k),
            Some(&1),
            "stale generation rollback must be ignored"
        );
    }

    #[test]
    fn ambiguous_failure_marks_reinit_and_does_not_rollback() {
        let (shared, sequences) = state(true, false);
        let k = key("t", 0);
        let generation = install_identity(&shared, &sequences, 7, 1);
        reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 4)], false).unwrap();

        record_identity_failure(&shared, &sequences, generation, &KafkaError::RequestTimeout);
        let sh = lock_shared(&shared);
        assert!(sh.needs_reinit);
        assert!(!sh.initialized);
        assert!(sh.generation > generation);
        assert!(sh.txn_fatal.is_none());
        drop(sh);
        assert!(
            lock_sequences(&sequences).is_empty(),
            "ambiguous failure clears, never reuses, the sequence state"
        );
        // No new reservation is possible until the identity is re-initialized.
        assert!(reserve_identity_and_sequences(&shared, &sequences, &[(k, 1)], false).is_none());
    }

    #[test]
    fn ambiguous_failure_in_transaction_marks_fatal() {
        let (shared, sequences) = state(true, true);
        let generation = install_identity(&shared, &sequences, 7, 1);
        let error = KafkaError::io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection reset",
        ));
        record_identity_failure(&shared, &sequences, generation, &error);
        let sh = lock_shared(&shared);
        assert!(sh.needs_reinit);
        assert!(matches!(sh.txn_fatal, Some(KafkaError::Io { .. })));
    }

    #[test]
    fn stale_identity_failure_does_not_reset_new_generation() {
        let (shared, sequences) = state(true, true);
        let old_generation = install_identity(&shared, &sequences, 7, 1);
        let new_generation = install_identity(&shared, &sequences, 8, 2);
        let error = KafkaError::ProduceError(KafkaErrorCode::PRODUCER_FENCED);
        record_identity_failure(&shared, &sequences, old_generation, &error);
        let sh = lock_shared(&shared);
        assert_eq!(sh.generation, new_generation, "new identity kept");
        assert!(sh.initialized);
        assert!(!sh.needs_reinit);
        // The transaction is still marked fatal for the stale failure.
        assert!(sh.txn_fatal.is_some());
    }

    #[test]
    fn definite_failure_marks_transaction_fatal_without_reinit() {
        let (shared, sequences) = state(true, true);
        let generation = install_identity(&shared, &sequences, 7, 1);
        let error = KafkaError::ProduceError(KafkaErrorCode::MESSAGE_TOO_LARGE);
        mark_txn_failed(&shared, &error);
        {
            let sh = lock_shared(&shared);
            assert!(sh.txn_fatal.is_some());
            assert!(
                sh.initialized,
                "definite rejection does not invalidate identity"
            );
            assert_eq!(sh.generation, generation);
        }
        // A definite rejection's rollback still works.
        let k = key("t", 0);
        reserve_identity_and_sequences(&shared, &sequences, &[(k.clone(), 2)], true).unwrap();
        rollback_sequence_if_generation(&shared, &sequences, &k, 0, generation);
        assert_eq!(lock_sequences(&sequences).get(&k), Some(&0));
    }

    #[test]
    fn poisoned_sequence_mutex_still_works() {
        let sequences: SequenceNumbers = Arc::new(Mutex::new(HashMap::new()));
        let clone = Arc::clone(&sequences);
        let _ = std::thread::spawn(move || {
            let _guard = clone.lock().unwrap();
            panic!("poison the sequence mutex");
        })
        .join();
        let (shared, _) = state(true, false);
        let k = key("t", 0);
        install_identity(&shared, &sequences, 1, 1);
        let reserved =
            reserve_identity_and_sequences(&shared, &sequences, &[(k, 1)], false).unwrap();
        assert_eq!(reserved.ranges, vec![(0, true)]);
    }

    #[test]
    fn identity_error_codes_are_classified() {
        assert!(is_identity_error_code(KafkaErrorCode::UNKNOWN_PRODUCER_ID));
        assert!(is_identity_error_code(KafkaErrorCode::PRODUCER_FENCED));
        assert!(is_identity_error_code(
            KafkaErrorCode::INVALID_PRODUCER_EPOCH
        ));
        assert!(is_identity_error_code(
            KafkaErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER
        ));
        assert!(!is_identity_error_code(
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER
        ));
        assert!(!is_identity_error_code(KafkaErrorCode::MESSAGE_TOO_LARGE));
        assert!(!is_identity_error_code(
            KafkaErrorCode::DUPLICATE_SEQUENCE_NUMBER
        ));
    }
}
