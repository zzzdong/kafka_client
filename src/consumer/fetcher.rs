//! Fetch pipeline: incremental fetch sessions, request scheduling, response
//! processing and read-committed filtering.
//!
//! Responsibilities:
//!
//! * keep the broker-side fetch session in step with the consumer's assignment
//!   (KIP-227, one in-flight request per broker per assignment generation);
//! * decide which brokers need a fetch request and build it from the complete
//!   desired partition set (so buffered partitions are never forgotten);
//! * validate responses against the assignment generation and per-partition
//!   request epochs (seek invalidation), reconciling stale-generation responses
//!   with the session bookkeeping instead of silently dropping them;
//! * classify batches through the [`TransactionFilter`] and buffer visible ones
//!   per partition (bounded queue, empty/control/aborted batches advance the
//!   position);
//! * schedule retries with exponential backoff, report terminal fetch errors to
//!   the next poll, and surface `auto.offset.reset = none` positions as
//!   `NoOffsetStored`.
//!
//! The orchestrator owns positions and delivery; this module never talks to the
//! caller directly.

use futures::future::join_all;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::consumer::backoff::Backoff;
use crate::consumer::config::ConsumerConfig;
use crate::consumer::delivery::ErrorQueue;
use crate::consumer::fetch_session::{
    FetchSessionTracker, PartitionFetch, ResponseAction, SessionRequest, StaleAction,
};
use crate::consumer::fetch_state::{BatchPlan, FetchState, plan_batch};
use crate::consumer::positions::{Positions, resolve_reset_offset};
use crate::consumer::read_committed::BatchDisposition;
use crate::consumer::types::{FetchOutcome, FetchParams, FetchRequestTask};
use crate::error::{KafkaError, Result};
use crate::protocol::api::fetch_request::{ForgottenTopic, ReplicaState};
use crate::protocol::{
    FetchPartition, FetchRequest, FetchResponse, FetchTopic, FetchableTopicResponse, PartitionData,
};
use kafka_client_protocol::KafkaErrorCode;

/// Base delay for fetch error backoff (doubles per consecutive failure).
const FETCH_RETRY_BASE: Duration = Duration::from_millis(100);
/// Cap for fetch error backoff.
const FETCH_RETRY_MAX: Duration = Duration::from_secs(3);
/// Delay before retrying partitions that cannot be fetched yet (missing leader,
/// position not initialised, metadata being refreshed).
const UNAVAILABLE_RETRY: Duration = Duration::from_millis(500);
/// Minimum interval between metadata refreshes triggered by fetch errors.
const METADATA_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// Timeout for one best-effort final-epoch session close (run in parallel).
const SESSION_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
/// Timeout for waiting on the fetch manager task to stop at shutdown.
const MANAGER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// State of one request that has been sent to a broker and not yet answered.
struct InFlight {
    broker: SocketAddr,
    /// Assignment generation when the request was sent.
    generation: u64,
    /// Partitions in the request with the per-partition epoch at send time.
    partitions: Vec<((String, i32), u64)>,
    /// Session fields used for the request (needed to reconcile the response).
    session: SessionRequest,
}

/// What a per-partition fetch error asks the orchestrator to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionErrorAction {
    /// Transient condition: retry after the backoff/unavailable delay.
    Retry,
    /// The partition cannot be fetched until the position is changed (e.g.
    /// `auto.offset.reset = none`); the error was queued for the next poll.
    Stalled,
    /// A terminal broker error (authorization, invalid topic, unsupported
    /// version, ...): do not retry in a loop; the error is queued for the next
    /// poll.
    Terminal,
}

/// The fetch pipeline state machine (owned by the orchestrator).
pub(crate) struct Fetcher {
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,
    params: FetchParams,
    /// Pure buffered/epoch/filter state (unit tested separately).
    state: FetchState,
    sessions: FetchSessionTracker,
    in_flight: HashMap<u64, InFlight>,
    next_request_id: u64,
    /// Sender to the background fetch manager.
    task_tx: mpsc::UnboundedSender<FetchRequestTask>,
    manager: Option<JoinHandle<()>>,
    backoff: Backoff,
    /// Deadline for retrying fetches (also used for partitions that are not
    /// fetchable yet); this is the only wake-up source the orchestrator needs.
    retry_at: Option<tokio::time::Instant>,
    last_metadata_refresh: Option<Instant>,
    /// Cache of topic-id → name (Fetch v13+ responses omit the name).
    topic_names: HashMap<uuid::Uuid, String>,
    /// Errors that must be surfaced to the caller by the next poll.
    errors: ErrorQueue,
    shutting_down: bool,
}

impl Fetcher {
    /// Spawn the background fetch manager and return the pipeline plus the
    /// response receiver (owned by the orchestrator's event loop).
    pub(crate) fn spawn(
        cluster: Arc<ClusterClient>,
        config: &ConsumerConfig,
        params: FetchParams,
    ) -> (Self, mpsc::UnboundedReceiver<FetchOutcome>) {
        let (task_tx, task_rx) = mpsc::unbounded_channel();
        let (result_tx, result_rx) = mpsc::unbounded_channel();
        let manager = spawn_fetch_manager(cluster.clone(), task_rx, result_tx);

        let fetcher = Self {
            cluster,
            config: config.clone(),
            params,
            state: FetchState::new(config.isolation_level),
            sessions: FetchSessionTracker::new(config.enable_fetch_sessions),
            in_flight: HashMap::new(),
            next_request_id: 0,
            task_tx,
            manager: Some(manager),
            backoff: Backoff::new(FETCH_RETRY_BASE, FETCH_RETRY_MAX),
            retry_at: None,
            last_metadata_refresh: None,
            topic_names: HashMap::new(),
            errors: ErrorQueue::new(),
            shutting_down: false,
        };
        (fetcher, result_rx)
    }

    // ==================================================================
    // State access (delivery / positions are owned by the orchestrator)
    // ==================================================================

    pub(crate) fn state(&self) -> &FetchState {
        &self.state
    }

    pub(crate) fn state_mut(&mut self) -> &mut FetchState {
        &mut self.state
    }

    // ==================================================================
    // Assignment / epoch management
    // ==================================================================

    /// Start a new assignment generation: close the established fetch sessions
    /// (best-effort final epoch), drop buffered records and bump the generation
    /// so every in-flight response from the previous assignment is discarded.
    ///
    /// In-flight requests are *not* removed here: their responses are still
    /// reconciled with the session bookkeeping (`on_stale`) and any broker-side
    /// session created by an old full request is released. Incremental `assign()`
    /// does not call this method (it keeps the session and the buffered records
    /// of retained partitions).
    pub(crate) async fn begin_new_assignment(&mut self) {
        self.close_sessions().await;
        self.state.begin_new_assignment();
        self.retry_at = None;
        self.errors.clear();
    }

    /// Drop state that belongs to partitions no longer in the assignment.
    pub(crate) fn retain_assignment(&mut self, assigned: &HashMap<String, Vec<i32>>) {
        self.state.retain_assignment(assigned);
    }

    /// Invalidate the buffered and in-flight results of a single partition.
    ///
    /// Called by `seek()` / offset resets: the partition epoch is bumped so a
    /// response sent before the position change is dropped on arrival, and the
    /// buffered (or redelivery) records of the partition are removed.
    pub(crate) fn invalidate_partition(&mut self, topic: &str, partition: i32) {
        self.state.invalidate_partition(topic, partition);
    }

    /// Mark partitions that have no position because `auto.offset.reset = none`.
    pub(crate) fn mark_stalled(&mut self, partitions: &[(String, i32)]) {
        self.state.mark_stalled(partitions);
    }

    /// Clear the stalled markers (all positions are initialized).
    pub(crate) fn clear_stalled(&mut self) {
        self.state.clear_stalled();
    }

    // ==================================================================
    // Error reporting (surfaced by the next poll)
    // ==================================================================

    /// Queue an error that must be returned by the next poll.
    ///
    /// Duplicate messages are suppressed and the queue is capped, so a
    /// permanently failing partition cannot grow it while the application is
    /// not polling.
    pub(crate) fn report_error(&mut self, error: KafkaError) {
        self.errors.push(error);
    }

    /// Pop the oldest queued error for the next poll.
    pub(crate) fn take_error(&mut self) -> Option<KafkaError> {
        self.errors.pop()
    }

    // ==================================================================
    // Scheduling
    // ==================================================================

    /// Deadline of the next retry, if the pipeline is waiting for one.
    pub(crate) fn next_wake(&self) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        self.retry_at.filter(|at| *at > now)
    }

    /// Ask the orchestrator to wake up after `delay` to retry fetches.
    ///
    /// The effective wake-up respects an active error backoff window; a stale
    /// deadline in the past is never kept (it would leave the pipeline without
    /// a timer).
    pub(crate) fn request_retry(&mut self, delay: Duration) {
        let now = tokio::time::Instant::now();
        let mut at = now + delay;
        if let Some(backoff_deadline) = self.backoff.deadline() {
            let backoff_at = tokio::time::Instant::from_std(backoff_deadline);
            at = at.max(backoff_at);
        }
        self.retry_at = match self.retry_at {
            Some(existing) if existing > now => Some(existing.min(at)),
            _ => Some(at),
        };
    }

    /// Whether any fetch request is in flight for the current generation.
    pub(crate) fn has_active_in_flight(&self) -> bool {
        let generation = self.state.epochs().generation();
        self.in_flight
            .values()
            .any(|request| request.generation == generation)
    }

    /// Schedule fetch requests for every broker that has data to fetch.
    ///
    /// * every assigned partition with a known position is part of its broker's
    ///   `desired` set — including partitions that are temporarily buffered —
    ///   so an incremental request never forgets a still-assigned partition;
    /// * a request is only sent to a broker when at least one of its partitions
    ///   actually needs data (no buffered batch, no in-flight request);
    /// * at most one request per broker and assignment generation is in flight,
    ///   which is required for KIP-227 epoch ordering.
    pub(crate) async fn schedule(
        &mut self,
        assigned: &HashMap<String, Vec<i32>>,
        positions: &Positions,
    ) -> bool {
        if self.shutting_down || assigned.is_empty() {
            return false;
        }
        if !self.backoff.ready(Instant::now()) {
            return false;
        }
        if self
            .retry_at
            .is_some_and(|at| tokio::time::Instant::now() < at)
        {
            return false;
        }
        if self.cluster.metadata().is_expired().await {
            let _ = self.refresh_metadata_debounced().await;
        }

        let generation = self.state.epochs().generation();
        let busy_brokers: HashSet<SocketAddr> = self
            .in_flight
            .values()
            .filter(|request| request.generation == generation)
            .map(|request| request.broker)
            .collect();

        // Full desired set per broker; `needs_fetch` marks partitions that
        // actually need new data.
        let mut desired_by_broker: HashMap<SocketAddr, Vec<PartitionFetch>> = HashMap::new();
        let mut needs_fetch: HashSet<(String, i32)> = HashSet::new();
        let mut unavailable = false;
        for (topic, partitions) in assigned {
            for partition in partitions {
                let key = (topic.clone(), *partition);
                if self.state.is_stalled(topic, *partition) {
                    continue;
                }
                let Some(offset) = positions.next_offset(topic, *partition) else {
                    unavailable = true;
                    continue;
                };
                if offset < 0 {
                    unavailable = true;
                    continue;
                }
                let Some(leader) = self
                    .cluster
                    .metadata()
                    .get_partition_leader(topic, *partition)
                    .await
                else {
                    unavailable = true;
                    continue;
                };
                desired_by_broker
                    .entry(leader)
                    .or_default()
                    .push(PartitionFetch {
                        topic: topic.clone(),
                        partition: *partition,
                        offset,
                    });
                if !self.state.partition_has_buffered(topic, *partition) {
                    needs_fetch.insert(key);
                }
            }
        }

        let mut sent_any = false;
        for (broker, mut desired) in desired_by_broker {
            if busy_brokers.contains(&broker) {
                continue;
            }
            if !desired
                .iter()
                .any(|p| needs_fetch.contains(&(p.topic.clone(), p.partition)))
            {
                // Everything on this broker is already buffered: keep the
                // session untouched and wait for the application to drain.
                continue;
            }
            desired.sort_by(|a, b| {
                (a.topic.as_str(), a.partition).cmp(&(b.topic.as_str(), b.partition))
            });
            let session = self.sessions.prepare(broker, &desired);
            debug!(
                broker = %broker,
                kind = ?session.kind,
                session_id = session.session_id,
                epoch = session.epoch,
                partitions = session.partitions.len(),
                forgotten = session.forgotten.len(),
                "sending fetch request"
            );
            let request = self.build_request(&session).await;
            let partitions = desired
                .iter()
                .map(|p| {
                    (
                        (p.topic.clone(), p.partition),
                        self.state
                            .epochs()
                            .current_partition_epoch(&p.topic, p.partition),
                    )
                })
                .collect();
            let id = self.next_request_id;
            self.next_request_id = self.next_request_id.wrapping_add(1);
            let task = FetchRequestTask {
                id,
                broker,
                request,
            };
            if self.task_tx.send(task).is_ok() {
                self.in_flight.insert(
                    id,
                    InFlight {
                        broker,
                        generation,
                        partitions,
                        session,
                    },
                );
                sent_any = true;
            } else {
                self.sessions.abort(broker);
                warn!("Fetch manager is gone; dropping fetch request to {broker}");
            }
        }

        if sent_any {
            self.retry_at = None;
        } else if unavailable {
            self.request_retry(UNAVAILABLE_RETRY);
        }
        sent_any
    }

    /// Build the wire request for the session decision produced by
    /// [`FetchSessionTracker::prepare`].
    async fn build_request(&self, session: &SessionRequest) -> FetchRequest {
        let mut topic_parts: HashMap<String, Vec<FetchPartition>> = HashMap::new();
        for p in &session.partitions {
            topic_parts
                .entry(p.topic.clone())
                .or_default()
                .push(fetch_partition(
                    p.partition,
                    p.offset,
                    self.params.partition_max_bytes,
                ));
        }

        let mut topics = Vec::with_capacity(topic_parts.len());
        for (topic_name, partitions) in topic_parts {
            let topic_id = self
                .cluster
                .metadata()
                .get_topic(&topic_name)
                .await
                .map(|t| t.topic_id)
                .unwrap_or_else(uuid::Uuid::nil);
            topics.push(FetchTopic {
                topic: topic_name,
                topic_id,
                partitions,
            });
        }

        let mut forgotten_by_topic: HashMap<String, Vec<i32>> = HashMap::new();
        for (topic, partition) in &session.forgotten {
            forgotten_by_topic
                .entry(topic.clone())
                .or_default()
                .push(*partition);
        }
        let mut forgotten_topics_data = Vec::with_capacity(forgotten_by_topic.len());
        for (topic, mut partitions) in forgotten_by_topic {
            partitions.sort_unstable();
            let topic_id = self
                .cluster
                .metadata()
                .get_topic(&topic)
                .await
                .map(|t| t.topic_id)
                .unwrap_or_else(uuid::Uuid::nil);
            forgotten_topics_data.push(ForgottenTopic {
                topic,
                topic_id,
                partitions,
            });
        }

        FetchRequest {
            cluster_id: None,
            replica_id: -1,
            replica_state: consumer_replica_state(),
            max_wait_ms: self.params.timeout_ms,
            min_bytes: self.params.min_bytes,
            max_bytes: self.params.max_bytes,
            isolation_level: self.params.isolation_level,
            session_id: session.session_id,
            session_epoch: session.epoch,
            topics,
            forgotten_topics_data,
            rack_id: String::new(),
        }
    }

    // ==================================================================
    // Response processing
    // ==================================================================

    /// Process a fetch response.
    pub(crate) async fn on_outcome(
        &mut self,
        outcome: FetchOutcome,
        positions: &mut Positions,
        assigned: &HashMap<String, Vec<i32>>,
    ) {
        let Some(in_flight) = self.in_flight.remove(&outcome.id) else {
            debug!(
                "Ignoring fetch response for unknown request {} (broker {})",
                outcome.id, outcome.broker
            );
            return;
        };
        let current_generation = self
            .state
            .epochs()
            .is_current_generation(in_flight.generation);

        let response = match outcome.result {
            Ok(response) => response,
            Err(e) => {
                if current_generation {
                    // We cannot know whether the broker applied the request, so
                    // the session is abandoned and recreated on the next attempt.
                    self.sessions.abort(in_flight.broker);
                    if e.is_retryable() {
                        debug!(
                            "Fetch request to {} failed: {}; retrying with backoff",
                            in_flight.broker, e
                        );
                        self.backoff.fail(Instant::now());
                        self.request_retry(UNAVAILABLE_RETRY);
                    } else {
                        // Terminal transport/protocol failure (for example a TLS
                        // or authentication failure, invalid configuration or a
                        // protocol decode error): retrying the same request
                        // cannot succeed, so surface it to the next poll instead
                        // of looping forever.
                        warn!(
                            "Terminal fetch request failure to {}: {}; reporting to poll",
                            in_flight.broker, e
                        );
                        self.report_error(e);
                    }
                } else {
                    debug!(
                        "Ignoring stale fetch failure from {} (generation {}); reconciling session",
                        in_flight.broker, in_flight.generation
                    );
                    self.sessions
                        .on_stale_transport_error(in_flight.broker, &in_flight.session);
                }
                return;
            }
        };

        let top_code = KafkaErrorCode::from_i16(response.error_code);

        if !current_generation {
            // The data belongs to an old assignment and is discarded, but the
            // session bookkeeping must still be reconciled: either the local
            // state tracks the same session (apply epoch/known), or the broker
            // holds a session we no longer track (release it with a final-epoch
            // close).
            let action = self.sessions.on_stale(
                in_flight.broker,
                &in_flight.session,
                response.session_id,
                top_code,
            );
            if let StaleAction::CloseSession(session_id) = action {
                self.close_session_by_id(in_flight.broker, session_id).await;
            }
            debug!(
                "Discarding stale fetch response from {} (generation {} != {})",
                in_flight.broker,
                in_flight.generation,
                self.state.epochs().generation()
            );
            return;
        }

        let action = self.sessions.complete(
            in_flight.broker,
            &in_flight.session,
            response.session_id,
            top_code,
        );

        if top_code != KafkaErrorCode::NONE {
            // Central broker-code policy decides terminal vs retryable
            // (REBALANCE_IN_PROGRESS is retryable under that policy: the group
            // coordinator drives the rejoin, so the fetch pipeline waits).
            if !KafkaError::broker_code_is_retryable(top_code) {
                // Authorization/version/topic errors will not fix themselves:
                // surface them to the next poll instead of retrying forever.
                warn!(
                    "Terminal fetch error from {}: {}",
                    in_flight.broker, top_code
                );
                self.report_error(top_level_fetch_error(top_code));
            } else {
                debug!(
                    "Fetch request to {} failed with top-level error {}; retrying after backoff",
                    in_flight.broker, top_code
                );
                let _ = self.refresh_metadata_debounced().await;
                self.backoff.fail(Instant::now());
                self.request_retry(UNAVAILABLE_RETRY);
            }
            return;
        }

        if action == ResponseAction::Retry {
            // Session mismatch or epoch exhaustion: retry with a fresh full
            // request after the backoff.
            debug!(
                "Fetch session with {} needs a fresh full request; retrying",
                in_flight.broker
            );
            self.backoff.fail(Instant::now());
            self.request_retry(Duration::from_millis(50));
            return;
        }

        let mut had_error = false;
        let mut retry_needed = false;
        let mut responses = response.responses;
        for topic_response in responses.drain(..) {
            let Some(topic) = self.resolve_topic_name(&topic_response).await else {
                continue;
            };
            for partition_data in topic_response.partitions {
                let partition = partition_data.partition_index;
                let key = (topic.clone(), partition);

                // A partition that was reassigned away must not be processed.
                if !assigned
                    .get(&topic)
                    .is_some_and(|partitions| partitions.contains(&partition))
                {
                    debug!("Ignoring fetch result for unassigned {topic}/{partition}");
                    continue;
                }

                // Per-partition request epoch: a seek or offset reset after the
                // request was sent invalidates only that partition's result.
                let sent_epoch = in_flight
                    .partitions
                    .iter()
                    .find(|(tp, _)| *tp == key)
                    .map(|(_, epoch)| *epoch);
                let epoch_is_current = sent_epoch.is_some_and(|epoch| {
                    self.state
                        .epochs()
                        .is_current_partition_epoch(&topic, partition, epoch)
                });
                if !epoch_is_current {
                    debug!(
                        "Discarding stale fetch result for {topic}/{partition}: position changed after request was sent"
                    );
                    continue;
                }

                if partition_data.error_code == 0 {
                    self.handle_partition_data(&topic, partition_data, positions);
                } else {
                    had_error = true;
                    let action = self
                        .handle_partition_error(&topic, &partition_data, positions)
                        .await;
                    if action == PartitionErrorAction::Retry {
                        retry_needed = true;
                    }
                }
            }
        }

        if had_error {
            self.backoff.fail(Instant::now());
            if retry_needed {
                self.request_retry(UNAVAILABLE_RETRY);
            }
        } else {
            self.backoff.succeed();
        }
    }

    /// Apply a successful partition payload: aborted-transaction metadata,
    /// control/aborted/empty batch handling and bounded cursor buffering.
    fn handle_partition_data(
        &mut self,
        topic: &str,
        partition_data: PartitionData,
        positions: &mut Positions,
    ) {
        let partition = partition_data.partition_index;
        self.state.filter_mut().observe_aborted(
            topic,
            partition,
            partition_data.aborted_transactions.as_deref(),
        );

        let Some(batch) = partition_data.records else {
            // Empty fetch (long poll returned after max_wait).
            return;
        };

        let Some(fetch_offset) = positions.next_offset(topic, partition) else {
            debug!("Ignoring fetch batch for {topic}/{partition}: no fetch position");
            return;
        };

        // Control/aborted/empty batches, invalid headers and a full buffer are
        // decided by the pure `plan_batch` helper (unit tested in fetch_state).
        let disposition = self.state.filter_mut().classify(topic, partition, &batch);
        let queue_full = self.state.batch_queue_full(topic, partition);
        match plan_batch(&batch, fetch_offset, disposition, queue_full) {
            BatchPlan::InvalidHeader { next_offset } => {
                warn!(
                    "Ignoring fetch batch for {topic}/{partition} with invalid header (base_offset={}, last_offset_delta={}); advancing to {next_offset}",
                    batch.base_offset, batch.last_offset_delta
                );
                positions.set_next(topic, partition, next_offset);
            }
            BatchPlan::Advance { next_offset } => {
                match disposition {
                    BatchDisposition::Control => debug!(
                        "Skipping transaction control batch for {topic}/{partition} at offset {}",
                        batch.base_offset
                    ),
                    BatchDisposition::Aborted => debug!(
                        "Filtering aborted transaction batch for {topic}/{partition} at offset {}..{}",
                        batch.base_offset, next_offset
                    ),
                    BatchDisposition::Deliver => debug!(
                        "Skipping empty record batch for {topic}/{partition} at offset {}..{}",
                        batch.base_offset, next_offset
                    ),
                }
                positions.set_next(topic, partition, next_offset);
            }
            BatchPlan::Buffer {
                min_offset,
                next_offset,
            } => {
                if !self.state.push_batch(topic, partition, batch, min_offset) {
                    // `plan_batch` checked `batch_queue_full`, so this should
                    // only be reachable on a logic error; keep the position so
                    // the batch is re-fetched rather than lost.
                    warn!(
                        "Buffered batch queue unexpectedly full for {topic}/{partition}; keeping fetch offset {fetch_offset}"
                    );
                    return;
                }
                self.state.clear_stalled_partition(topic, partition);
                positions.set_next(topic, partition, next_offset);
            }
            BatchPlan::Defer => {
                // The per-partition buffer already holds two batches. Do not
                // advance the fetch position: it stays at the batch's start
                // (which is also what the broker session knows), so the broker
                // re-sends the batch after the application drains a slot.
                debug!(
                    "Buffered batch queue full for {topic}/{partition}; keeping fetch offset {fetch_offset} so the batch is refetched"
                );
            }
            BatchPlan::Ignore => {
                debug!(
                    "Ignoring fetch batch for {topic}/{partition} at offset {} (outside fetch offset {fetch_offset})",
                    batch.base_offset
                );
            }
        }
    }

    /// Apply Kafka's per-partition fetch error semantics.
    async fn handle_partition_error(
        &mut self,
        topic: &str,
        partition_data: &PartitionData,
        positions: &mut Positions,
    ) -> PartitionErrorAction {
        let partition = partition_data.partition_index;
        let code = KafkaErrorCode::from_i16(partition_data.error_code);

        // Two consumer-context cases are handled explicitly before the generic
        // central-policy branch:
        // * OFFSET_OUT_OF_RANGE is *not* retryable under the central policy; it
        //   follows auto.offset.reset (or stalls the partition when no reset
        //   policy applies);
        // * REBALANCE_IN_PROGRESS is retryable centrally (the group coordinator
        //   drives the rejoin); handling it here keeps the rejoin-wait
        //   semantics and logging explicit.
        match code {
            KafkaErrorCode::OFFSET_OUT_OF_RANGE => {
                warn!("OFFSET_OUT_OF_RANGE for {topic}/{partition}; applying auto.offset.reset");
                // Buffered records and aborted-range state belong to the old
                // position; drop them and invalidate in-flight requests.
                self.state.invalidate_partition(topic, partition);
                match resolve_reset_offset(&self.cluster, &self.config, topic, partition).await {
                    Ok(new_offset) => {
                        debug!("Reset offset for {topic}/{partition} to {new_offset}");
                        positions.set_position(topic, partition, new_offset);
                        PartitionErrorAction::Retry
                    }
                    Err(e) => {
                        // auto.offset.reset=none (or ListOffsets failed):
                        // surface the error to the caller and stop fetching
                        // this partition until a seek/commit gives it a
                        // position (avoids a hot loop on the same offset).
                        warn!("Failed to reset offset for {topic}/{partition}: {e}");
                        self.state.mark_stalled(&[(topic.to_string(), partition)]);
                        self.report_error(e);
                        PartitionErrorAction::Stalled
                    }
                }
            }
            KafkaErrorCode::REBALANCE_IN_PROGRESS => {
                debug!("REBALANCE_IN_PROGRESS from fetch for {topic}/{partition}");
                // The group coordinator drives the rejoin; retry later.
                PartitionErrorAction::Retry
            }
            _ if !KafkaError::broker_code_is_retryable(code) => {
                // Authorization, invalid/unsupported requests and other
                // terminal broker codes: surface the structured broker error
                // to the next poll instead of retrying forever.
                warn!("Terminal fetch error {code} for {topic}/{partition}; reporting to poll");
                self.report_error(fetch_error(topic, partition, code));
                PartitionErrorAction::Terminal
            }
            _ => {
                // The code is retryable under the central policy. A metadata
                // refresh is a context-specific supplement for stale-leader
                // codes only.
                if KafkaError::broker_code_needs_metadata_refresh(code) {
                    debug!(
                        "Recoverable fetch error {code} for {topic}/{partition}; refreshing metadata"
                    );
                    let _ = self.refresh_metadata_debounced().await;
                } else {
                    warn!("Fetch error for {topic}/{partition}: {code}; retrying after backoff");
                }
                PartitionErrorAction::Retry
            }
        }
    }

    /// Resolve the topic name of a response entry (Fetch v13+ uses topic ids).
    async fn resolve_topic_name(
        &mut self,
        topic_response: &FetchableTopicResponse,
    ) -> Option<String> {
        if !topic_response.topic.is_empty() {
            return Some(topic_response.topic.clone());
        }
        let topic_id = topic_response.topic_id;
        if topic_id.is_nil() {
            warn!("Fetch response entry has neither a topic name nor a topic id");
            return None;
        }
        if let Some(name) = self.topic_names.get(&topic_id) {
            return Some(name.clone());
        }
        if let Some(name) = self.cluster.metadata().get_topic_name_by_id(topic_id).await {
            self.topic_names.insert(topic_id, name.clone());
            return Some(name);
        }
        // Metadata may be stale after a topic was created.
        let _ = self.refresh_metadata_debounced().await;
        match self.cluster.metadata().get_topic_name_by_id(topic_id).await {
            Some(name) => {
                self.topic_names.insert(topic_id, name.clone());
                Some(name)
            }
            None => {
                debug!("Fetch response referenced unknown topic id {topic_id}");
                None
            }
        }
    }

    pub(crate) async fn refresh_metadata_debounced(&mut self) -> Result<()> {
        let now = Instant::now();
        if let Some(last) = self.last_metadata_refresh
            && now.duration_since(last) < METADATA_REFRESH_INTERVAL
        {
            return Ok(());
        }
        self.last_metadata_refresh = Some(now);
        self.cluster.refresh_metadata().await
    }

    // ==================================================================
    // Session lifecycle / shutdown
    // ==================================================================

    /// Close every established fetch session with a final-epoch request
    /// (best effort, in parallel) and forget the local session state.
    ///
    /// Called on rebalance and on close. The final epoch (`-1`) with the session
    /// id set tells the broker to release the session immediately instead of
    /// waiting for `fetch.session.timeout.ms`.
    pub(crate) async fn close_sessions(&mut self) {
        let closes = self.sessions.close_and_reset();
        if closes.is_empty() {
            return;
        }
        let mut requests = Vec::with_capacity(closes.len());
        for (broker, session) in closes {
            requests.push((broker, self.build_request(&session).await));
        }
        let cluster = self.cluster.clone();
        let sends = requests.into_iter().map(|(broker, request)| {
            let cluster = cluster.clone();
            async move {
                let result = tokio::time::timeout(
                    SESSION_CLOSE_TIMEOUT,
                    cluster.send_to_broker::<FetchRequest, FetchResponse>(broker, &request),
                )
                .await;
                match result {
                    Ok(Ok(_)) => debug!("Closed fetch session with {broker}"),
                    Ok(Err(e)) => debug!("Failed to close fetch session with {broker}: {e}"),
                    Err(_) => debug!("Timed out closing fetch session with {broker}"),
                }
            }
        });
        join_all(sends).await;
    }

    /// Best-effort final-epoch close of a specific broker-side session that is
    /// no longer tracked locally (e.g. created by a stale-generation full
    /// request).
    async fn close_session_by_id(&mut self, broker: SocketAddr, session_id: i32) {
        if session_id == 0 {
            return;
        }
        let request = self
            .build_request(&SessionRequest::final_epoch(session_id))
            .await;
        let result = tokio::time::timeout(
            SESSION_CLOSE_TIMEOUT,
            self.cluster
                .send_to_broker::<FetchRequest, FetchResponse>(broker, &request),
        )
        .await;
        match result {
            Ok(Ok(_)) => debug!("Closed untracked fetch session {session_id} on {broker}"),
            Ok(Err(e)) => {
                debug!("Failed to close untracked fetch session {session_id} on {broker}: {e}")
            }
            Err(_) => debug!("Timed out closing untracked fetch session {session_id} on {broker}"),
        }
    }

    /// Stop the fetch manager and wait (bounded) for its tasks to finish.
    ///
    /// Sessions are closed first so the broker can release them right away.
    pub(crate) async fn shutdown(&mut self) {
        if self.shutting_down {
            return;
        }
        self.shutting_down = true;
        self.close_sessions().await;

        // Dropping the sender stops the manager's dispatch loop; the manager
        // aborts its per-broker tasks before exiting, so awaiting its handle
        // means the background fetch tasks are gone as well.
        let (dummy_tx, _dummy_rx) = mpsc::unbounded_channel();
        let old_tx = std::mem::replace(&mut self.task_tx, dummy_tx);
        drop(old_tx);
        if let Some(handle) = self.manager.take() {
            match tokio::time::timeout(MANAGER_SHUTDOWN_TIMEOUT, handle).await {
                Ok(Ok(())) => debug!("Fetch manager stopped"),
                Ok(Err(e)) => warn!("Fetch manager task failed: {e}"),
                Err(_) => warn!("Fetch manager did not stop within the shutdown timeout"),
            }
        }
    }
}

// ===========================================================================
// Request-building helpers (wire defaults)
// ===========================================================================

/// `replica_state` for a consumer fetch.
///
/// A consumer is not a follower: Kafka's default (and therefore "omit this
/// tagged field") value is `replica_id = -1, replica_epoch = -1`. Rust's
/// `Default` for the generated struct is `0/0`, which brokers that honour
/// tagged fields (Fetch v15+) would interpret as a follower fetch and reject
/// with NOT_LEADER_OR_FOLLOWER.
fn consumer_replica_state() -> ReplicaState {
    ReplicaState {
        replica_id: -1,
        replica_epoch: -1,
    }
}

/// Build one `FetchPartition` with Kafka's consumer defaults for the tagged
/// fields (`replica_directory_id = zero uuid`, `high_watermark = i64::MAX`).
///
/// `high_watermark` is only meaningful for follower fetches; a consumer must
/// send the schema default (i64::MAX) so the broker does not treat it as a
/// replica's high watermark.
fn fetch_partition(partition: i32, offset: i64, partition_max_bytes: i32) -> FetchPartition {
    FetchPartition {
        partition,
        current_leader_epoch: -1,
        fetch_offset: offset,
        last_fetched_epoch: -1,
        log_start_offset: -1,
        partition_max_bytes,
        replica_directory_id: uuid::Uuid::nil(),
        high_watermark: i64::MAX,
    }
}

// ===========================================================================
// Fetch error classification
// ===========================================================================

// Fetch error classification lives in the central policy
// [`KafkaError::broker_code_is_retryable`]: a fetch error code is retryable iff
// that policy says so (protocol-retriable codes, UNKNOWN_SERVER_ERROR, and the
// consumer-context REBALANCE_IN_PROGRESS exception handled in
// `handle_partition_error`). Terminal codes are therefore not listed here.

/// Build the structured broker error surfaced to `poll()` for a terminal
/// partition-level fetch error.
fn fetch_error(topic: &str, partition: i32, code: KafkaErrorCode) -> KafkaError {
    KafkaError::broker(
        format!("fetch({topic}/{partition})"),
        code,
        "terminal fetch error; not retried",
    )
}

/// Build the structured broker error surfaced to `poll()` for a terminal
/// top-level fetch error.
fn top_level_fetch_error(code: KafkaErrorCode) -> KafkaError {
    KafkaError::broker(
        "fetch",
        code,
        "terminal broker-level fetch error; not retried",
    )
}

// ===========================================================================
// Background fetch manager
// ===========================================================================

/// Dispatch fetch tasks to one sequential worker per broker so a slow broker
/// cannot delay requests to other brokers.
fn spawn_fetch_manager(
    cluster: Arc<ClusterClient>,
    mut task_rx: mpsc::UnboundedReceiver<FetchRequestTask>,
    result_tx: mpsc::UnboundedSender<FetchOutcome>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut broker_tasks: HashMap<SocketAddr, mpsc::UnboundedSender<FetchRequestTask>> =
            HashMap::new();
        let mut workers: Vec<JoinHandle<()>> = Vec::new();

        while let Some(task) = task_rx.recv().await {
            let addr = task.broker;
            let needs_new_worker = broker_tasks.get(&addr).is_none_or(|tx| tx.is_closed());
            if needs_new_worker {
                let (tx, rx) = mpsc::unbounded_channel();
                workers.push(spawn_broker_fetch_task(
                    cluster.clone(),
                    addr,
                    rx,
                    result_tx.clone(),
                ));
                broker_tasks.insert(addr, tx);
            }
            let Some(forward_tx) = broker_tasks.get(&addr) else {
                continue;
            };
            if forward_tx.send(task).is_err() {
                warn!("Broker fetch task for {addr} died; dropping request");
                broker_tasks.remove(&addr);
            }
        }

        // The orchestrator is gone: abort the per-broker workers so no fetch
        // tasks outlive the consumer.
        for worker in workers {
            worker.abort();
        }
        debug!("Fetch manager stopped");
    })
}

fn spawn_broker_fetch_task(
    cluster: Arc<ClusterClient>,
    broker_addr: SocketAddr,
    mut task_rx: mpsc::UnboundedReceiver<FetchRequestTask>,
    result_tx: mpsc::UnboundedSender<FetchOutcome>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(task) = task_rx.recv().await {
            let result = cluster.send_to_broker(broker_addr, &task.request).await;
            if result_tx
                .send(FetchOutcome {
                    id: task.id,
                    broker: broker_addr,
                    result,
                })
                .is_err()
            {
                break;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Buf;

    #[test]
    fn fetch_request_uses_kafka_consumer_defaults_for_tagged_fields() {
        // These values matter on the wire since FetchRequest v15+/v17+/v18+
        // encode tagged fields: a Rust `Default` (0) would be sent as a
        // non-default replica identity / high watermark and the broker would
        // treat the consumer as a follower replica.
        let state = consumer_replica_state();
        assert_eq!(
            state.replica_id, -1,
            "consumer fetch is not a follower fetch"
        );
        assert_eq!(state.replica_epoch, -1);

        let part = fetch_partition(3, 42, 1024);
        assert_eq!(part.partition, 3);
        assert_eq!(part.fetch_offset, 42);
        assert_eq!(part.partition_max_bytes, 1024);
        assert_eq!(part.current_leader_epoch, -1);
        assert_eq!(part.last_fetched_epoch, -1);
        assert_eq!(part.log_start_offset, -1);
        assert_eq!(
            part.high_watermark,
            i64::MAX,
            "consumer must send the schema default high watermark"
        );
        assert!(part.replica_directory_id.is_nil());
    }

    #[test]
    fn encoded_fetch_request_roundtrips_at_the_latest_version() {
        use crate::protocol::{FetchTopic, Request};
        let request = FetchRequest {
            cluster_id: None,
            replica_id: -1,
            replica_state: consumer_replica_state(),
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1024,
            isolation_level: 1,
            session_id: 7,
            session_epoch: 9,
            topics: vec![FetchTopic {
                topic: "t".to_string(),
                topic_id: uuid::Uuid::nil(),
                partitions: vec![fetch_partition(0, 0, 512)],
            }],
            forgotten_topics_data: vec![],
            rack_id: String::new(),
        };
        let version = 18;
        let frame = request
            .encode_frame(version, 1, Some("cid".to_string()))
            .expect("encode v18 fetch request");
        assert!(!frame.is_empty());
        // The consumer fields survive an encode round-trip through the
        // protocol codec (a regression here breaks every fetch on v18 brokers).
        let mut body = frame.clone();
        // Skip the flexible request header: api key(2) + version(2) +
        // correlation(4) + nullable client id (2 + 3) + header tags(1) = 14.
        body.advance(14);
        let decoded =
            <FetchRequest as kafka_client_protocol::Message>::flexible_decode(&mut body, version)
                .expect("decode v18 fetch request");
        assert_eq!(decoded.replica_state.replica_id, -1);
        assert_eq!(decoded.replica_state.replica_epoch, -1);
        assert_eq!(decoded.topics.len(), 1);
        assert_eq!(decoded.topics[0].partitions[0].partition, 0);
        assert_eq!(decoded.topics[0].partitions[0].high_watermark, i64::MAX);
        assert_eq!(decoded.isolation_level, 1);
        assert_eq!(decoded.session_id, 7);
        assert_eq!(decoded.session_epoch, 9);
    }

    #[test]
    fn terminal_fetch_errors_follow_the_central_policy() {
        // Authorization, malformed/unsupported requests and invalid
        // topics/versions are terminal under the central broker-code policy
        // and are surfaced to the next poll as structured broker errors.
        for code in [
            KafkaErrorCode::INVALID_FETCH_SIZE,
            KafkaErrorCode::INVALID_TOPIC_EXCEPTION,
            KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
            KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
            KafkaErrorCode::CLUSTER_AUTHORIZATION_FAILED,
            KafkaErrorCode::UNSUPPORTED_VERSION,
            KafkaErrorCode::INVALID_REQUEST,
            KafkaErrorCode::UNSUPPORTED_FOR_MESSAGE_FORMAT,
            KafkaErrorCode::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
            KafkaErrorCode::SECURITY_DISABLED,
            KafkaErrorCode::SASL_AUTHENTICATION_FAILED,
            KafkaErrorCode::DELEGATION_TOKEN_AUTHORIZATION_FAILED,
            KafkaErrorCode::UNSUPPORTED_COMPRESSION_TYPE,
        ] {
            assert!(
                !KafkaError::broker_code_is_retryable(code),
                "{code} must be terminal under the central policy"
            );
            let error = fetch_error("t", 3, code);
            assert_eq!(error.broker_code(), Some(code));
            assert!(error.is_terminal(), "{error:?}");
            assert_eq!(error.layer(), crate::error::ErrorLayer::Broker);
        }
    }

    #[test]
    fn transient_fetch_errors_use_the_central_policy() {
        for code in [
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            KafkaErrorCode::LEADER_NOT_AVAILABLE,
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER,
            KafkaErrorCode::REPLICA_NOT_AVAILABLE,
            KafkaErrorCode::REQUEST_TIMED_OUT,
            KafkaErrorCode::NETWORK_EXCEPTION,
            KafkaErrorCode::KAFKA_STORAGE_ERROR,
            KafkaErrorCode::UNKNOWN_TOPIC_ID,
            KafkaErrorCode::INCONSISTENT_TOPIC_ID,
            KafkaErrorCode::FETCH_SESSION_ID_NOT_FOUND,
            KafkaErrorCode::INVALID_FETCH_SESSION_EPOCH,
            KafkaErrorCode::CORRUPT_MESSAGE,
            KafkaErrorCode::from_i16(-1),
        ] {
            assert!(
                KafkaError::broker_code_is_retryable(code),
                "{code} should be retried, not reported as terminal"
            );
        }
    }

    #[test]
    fn fetch_consumer_context_cases_are_explicit() {
        // OFFSET_OUT_OF_RANGE is not retryable under the central policy: the
        // fetch pipeline performs the auto.offset.reset handling instead of
        // surfacing a terminal error.
        assert!(!KafkaError::broker_code_is_retryable(
            KafkaErrorCode::OFFSET_OUT_OF_RANGE
        ));
        // REBALANCE_IN_PROGRESS is retryable under the central policy (the
        // client must rejoin, after which polling can make progress); the
        // explicit fetcher arm keeps the rejoin-wait semantics visible.
        assert!(KafkaError::broker_code_is_retryable(
            KafkaErrorCode::REBALANCE_IN_PROGRESS
        ));
    }

    #[test]
    fn terminal_errors_become_readable_poll_errors() {
        let error = fetch_error("t", 3, KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED);
        let text = error.to_string();
        assert!(text.contains("t/3"), "topic/partition in error: {text}");
        assert!(text.contains("TOPIC_AUTHORIZATION_FAILED"), "{text}");
        assert!(text.contains("fetch(t/3)"), "{text}");
        let error = top_level_fetch_error(KafkaErrorCode::UNSUPPORTED_VERSION);
        assert!(error.to_string().contains("UNSUPPORTED_VERSION"));
        assert!(error.to_string().contains("'fetch'"));
    }
}
