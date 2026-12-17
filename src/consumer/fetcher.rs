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
use crate::error::{KafkaError, ProtocolFailureKind, Result};
use crate::protocol::api::fetch_request::{ForgottenTopic, ReplicaState};
use crate::protocol::api::fetch_response::AbortedTransaction;
use crate::protocol::{
    FetchPartition, FetchRequest, FetchResponse, FetchTopic, FetchableTopicResponse, PartitionData,
};
use kafka_client_protocol::{KafkaErrorCode, RecordBatch};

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
/// Consecutive responses from one broker containing an unresolvable fetch
/// response entry (unknown/nil topic id with partitions) that may discard the
/// fetch session and force a metadata refresh. After that the entry is reported
/// as a structured error and the pipeline falls back to normal backoff instead
/// of looping on forced refreshes.
const MAX_UNRESOLVED_TOPIC_RECOVERIES: u32 = 2;

/// State of one request that has been sent to a broker and not yet answered.
struct InFlight {
    broker: SocketAddr,
    /// Assignment generation when the request was sent.
    generation: u64,
    /// Partitions in the request with the per-partition epoch at send time.
    partitions: Vec<((String, i32), u64)>,
    /// Session fields used for the request (needed to reconcile the response).
    session: SessionRequest,
    /// Topic ids the request was built with (the desired set's topics resolved
    /// from metadata at send time). Used by the `UNKNOWN_TOPIC_OR_PARTITION`
    /// handler to detect a changed topic id (recreated topic) or moved leader
    /// after a metadata refresh.
    topic_ids: HashMap<String, uuid::Uuid>,
}

/// What a per-partition fetch error asks the orchestrator to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionErrorAction {
    /// Transient condition: retry after the backoff/unavailable delay.
    Retry,
    /// Stale topic id (topic deleted and recreated) or a route change after a
    /// metadata refresh: the broker-side fetch session still remembers the old
    /// topic id/route. The response handler discards the session and
    /// force-refreshes metadata before the next full request.
    RetryAfterStaleTopic,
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
    /// Per-broker count of consecutive responses with an unresolvable topic
    /// entry carrying partitions (bounds the forced-refresh recovery loop).
    unresolved_topics: UnresolvedTopicCounter,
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
            unresolved_topics: UnresolvedTopicCounter::default(),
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
        self.unresolved_topics.clear();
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
            // Snapshot the topic ids this request is being built with for the
            // desired set (including partitions that are unchanged in an
            // incremental request). The `UNKNOWN_TOPIC_OR_PARTITION` handler
            // compares these against the metadata after a refresh to detect a
            // recreated topic or moved leader.
            let mut request_topic_ids: HashMap<String, uuid::Uuid> = HashMap::new();
            for p in &desired {
                self.remember_request_topic_id(&p.topic, &mut request_topic_ids)
                    .await;
            }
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
                        topic_ids: request_topic_ids,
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
    ///
    /// Topic ids are resolved from the current metadata cache on every request
    /// (never cached across requests), so a full request sent after a metadata
    /// refresh carries a recreated topic's new id. Every resolved id is also
    /// remembered in `topic_names` for the fetcher's lifetime: a response that
    /// still references an old id (for example a broker fetch session created
    /// before the topic was deleted and recreated) can then still be mapped
    /// back to the local topic name and its stale-topic error handled.
    async fn build_request(&mut self, session: &SessionRequest) -> FetchRequest {
        let mut topic_ids: HashMap<String, uuid::Uuid> = HashMap::new();
        for p in &session.partitions {
            self.remember_request_topic_id(&p.topic, &mut topic_ids)
                .await;
        }
        for (topic, _) in &session.forgotten {
            self.remember_request_topic_id(topic, &mut topic_ids).await;
        }
        build_fetch_request(&self.params, session, &topic_ids)
    }

    /// Resolve `topic`'s current topic id and cache the `id → name` mapping used
    /// to interpret responses (which omit the name on Fetch v13+).
    async fn remember_request_topic_id(
        &mut self,
        topic: &str,
        topic_ids: &mut HashMap<String, uuid::Uuid>,
    ) {
        if topic_ids.contains_key(topic) {
            return;
        }
        let topic_id = self
            .cluster
            .metadata()
            .get_topic(topic)
            .await
            .map(|t| t.topic_id)
            .unwrap_or_else(uuid::Uuid::nil);
        if !topic_id.is_nil() {
            // Keep old ids mapped too: they belong to the same topic name and
            // are needed to resolve stale-session error responses.
            self.topic_names.insert(topic_id, topic.to_string());
        }
        topic_ids.insert(topic.to_string(), topic_id);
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

        let prior_session_id = self.sessions.active_session_id(in_flight.broker);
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
            } else if is_stale_topic_id_error(top_code) {
                // A top-level stale-topic error: `complete()` already forgot the
                // local session (any non-NONE top-level code clears it), so the
                // next request is a full one. Force the metadata refresh (not
                // debounced), so that full request resolves the recreated
                // topic's new id, and release the broker-side session that was
                // in use if there was one.
                warn!(
                    "Stale-topic top-level fetch error {top_code} from {}; forcing metadata refresh and resetting the fetch session",
                    in_flight.broker
                );
                if let Err(error) = self.refresh_metadata_forced().await {
                    warn!(
                        "Metadata refresh after stale-topic fetch error from {} failed: {error}",
                        in_flight.broker
                    );
                }
                let mut stale_session_ids = Vec::new();
                if response.session_id != 0 {
                    stale_session_ids.push(response.session_id);
                }
                if let Some(prior) = prior_session_id
                    && prior != response.session_id
                {
                    stale_session_ids.push(prior);
                }
                for session_id in stale_session_ids {
                    self.close_session_by_id(in_flight.broker, session_id).await;
                }
                self.backoff.fail(Instant::now());
                self.request_retry(UNAVAILABLE_RETRY);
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
        let mut stale_topic_recovery = false;
        let mut unresolved_entries: Vec<(uuid::Uuid, usize)> = Vec::new();
        let mut responses = response.responses;
        for topic_response in responses.drain(..) {
            let Some(topic) = self.resolve_topic_name(&topic_response).await else {
                // A response entry we cannot map to a topic name. If it carries
                // partitions, dropping it silently would swallow the partition
                // error (and the retry/refresh it must trigger) and could keep a
                // poisoned fetch session alive forever. Resolve it as a
                // stale-topic case with a bounded recovery budget: a few
                // session resets + forced refreshes, then a structured error
                // instead of an endless forced-refresh loop.
                if !topic_response.partitions.is_empty() {
                    unresolved_entries
                        .push((topic_response.topic_id, topic_response.partitions.len()));
                }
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
                        .handle_partition_error(
                            in_flight.broker,
                            &in_flight.topic_ids,
                            &topic,
                            &partition_data,
                            positions,
                        )
                        .await;
                    match action {
                        PartitionErrorAction::Retry => retry_needed = true,
                        PartitionErrorAction::RetryAfterStaleTopic => {
                            retry_needed = true;
                            stale_topic_recovery = true;
                        }
                        PartitionErrorAction::Stalled | PartitionErrorAction::Terminal => {}
                    }
                }
            }
        }

        // A response from this broker that resolved all its topic entries
        // clears its consecutive-unresolvable counter; a normal empty response
        // never records or reports anything.
        if unresolved_entries.is_empty() {
            self.unresolved_topics.record_resolved(in_flight.broker);
        } else {
            match self.unresolved_topics.record_unresolved(in_flight.broker) {
                UnresolvedTopicAction::Recover => {
                    // Still within the recovery budget: discard the session and
                    // force a metadata refresh so the next full request can
                    // resolve the topic ids.
                    warn!(
                        "Fetch response from {} contained {} unresolvable topic entry(ies) with partitions; discarding the fetch session and forcing metadata refresh",
                        in_flight.broker,
                        unresolved_entries.len()
                    );
                    had_error = true;
                    retry_needed = true;
                    stale_topic_recovery = true;
                }
                UnresolvedTopicAction::Report => {
                    // Recovery budget exhausted: surface structured errors and
                    // fall back to normal backoff instead of forcing another
                    // refresh/session reset on every response.
                    for (topic_id, partition_count) in unresolved_entries {
                        warn!(
                            "Fetch response from {} referenced unresolvable topic id {} for {} partition(s) after {} recovery attempt(s); reporting to poll",
                            in_flight.broker,
                            topic_id,
                            partition_count,
                            MAX_UNRESOLVED_TOPIC_RECOVERIES
                        );
                        self.report_error(unresolved_topic_response_error(
                            in_flight.broker,
                            topic_id,
                            partition_count,
                        ));
                    }
                    had_error = true;
                    retry_needed = true;
                }
            }
        }

        if stale_topic_recovery {
            self.recover_stale_topic_session(in_flight.broker).await;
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

    /// Recover from a stale topic id or a stale route: discard the broker's
    /// incremental fetch session (releasing it with a best-effort final-epoch
    /// close), force a metadata refresh (not debounced) and leave the pipeline
    /// ready to send a fresh full request that lists every desired partition
    /// again.
    ///
    /// The full request is what makes recovery work: the stale session only
    /// remembered the old topic id, so an incremental request with zero changed
    /// partitions would not send any topic id and the broker would keep failing
    /// against the old id. Aborting the session makes the next request full, so
    /// [`Self::build_request`] re-resolves every topic's current id from the
    /// refreshed metadata and re-adds the partitions to a new session.
    async fn recover_stale_topic_session(&mut self, broker: SocketAddr) {
        let session_id = self.sessions.abort_and_take_session_id(broker);
        if let Err(error) = self.refresh_metadata_forced().await {
            warn!("Metadata refresh during stale-topic recovery on {broker} failed: {error}");
        }
        if let Some(session_id) = session_id {
            self.close_session_by_id(broker, session_id).await;
        }
    }

    /// Apply a successful partition payload: aborted-transaction metadata,
    /// control/aborted/empty batch handling and bounded cursor buffering for
    /// every record batch in wire order.
    fn handle_partition_data(
        &mut self,
        topic: &str,
        partition_data: PartitionData,
        positions: &mut Positions,
    ) {
        let PartitionData {
            partition_index,
            aborted_transactions,
            records,
            ..
        } = partition_data;
        apply_partition_records(
            &mut self.state,
            topic,
            partition_index,
            aborted_transactions.as_deref(),
            records,
            positions,
        );
    }

    /// Apply Kafka's per-partition fetch error semantics.
    async fn handle_partition_error(
        &mut self,
        broker: SocketAddr,
        request_topic_ids: &HashMap<String, uuid::Uuid>,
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
            _ if is_stale_topic_id_error(code) => {
                // Stale topic id: the broker-side fetch session still remembers
                // the old topic id. A debounced metadata refresh alone is not
                // enough (an incremental request with zero changed partitions
                // never sends the new id); the response handler discards the
                // session and force-refreshes metadata before retrying with a
                // full request.
                warn!(
                    "Stale-topic fetch error {code} for {topic}/{partition}; discarding the fetch session and forcing metadata refresh"
                );
                PartitionErrorAction::RetryAfterStaleTopic
            }
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION => {
                // Unlike an explicit stale topic id, UNKNOWN_TOPIC_OR_PARTITION
                // does not by itself prove that the fetch session is poisoned
                // (it also covers transient partition/leader conditions). Do
                // the normal debounced metadata refresh and retry first; only
                // when the refreshed metadata shows a stale route — the topic
                // id changed since the request was sent (topic recreated) or
                // the leader moved away from the broker the request went to —
                // discard the session and force-refresh before the full retry.
                let sent_topic_id = request_topic_ids.get(topic).copied();
                let _ = self.refresh_metadata_debounced().await;
                let current_topic_id = self
                    .cluster
                    .metadata()
                    .get_topic(topic)
                    .await
                    .map(|t| t.topic_id);
                let current_leader = self
                    .cluster
                    .metadata()
                    .get_partition_leader(topic, partition)
                    .await;
                if unknown_topic_or_partition_is_stale_route(
                    sent_topic_id,
                    current_topic_id,
                    current_leader,
                    broker,
                ) {
                    warn!(
                        "UNKNOWN_TOPIC_OR_PARTITION for {topic}/{partition} after metadata refresh changed the route (topic id {sent_topic_id:?} -> {current_topic_id:?}, leader {current_leader:?} vs broker {broker}); resetting the fetch session"
                    );
                    PartitionErrorAction::RetryAfterStaleTopic
                } else {
                    debug!(
                        "UNKNOWN_TOPIC_OR_PARTITION for {topic}/{partition}; metadata refreshed, retrying with backoff"
                    );
                    PartitionErrorAction::Retry
                }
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
                // Unresolvable even after a refresh: the caller handles a
                // response entry with partitions through the bounded
                // stale-topic recovery counter (a few session resets + forced
                // refreshes, then a structured error) instead of silently
                // dropping the partitions/errors or looping forever.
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

    /// Force a metadata refresh, bypassing the fetch-error debounce interval.
    ///
    /// Stale-topic-id recovery uses this: a recent (now useless) refresh must
    /// not suppress the refresh that makes the next full request resolve the
    /// recreated topic's new id.
    async fn refresh_metadata_forced(&mut self) -> Result<()> {
        self.last_metadata_refresh = Some(Instant::now());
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

/// Apply a successful partition payload: aborted-transaction metadata, then
/// every record batch in wire order.
///
/// A Kafka fetch response may pack several record batches into one partition's
/// `records` payload; all of them must be processed so none is silently
/// dropped. Batches are handled in order and each advances the fetch position
/// as it is consumed:
///
/// * control/aborted/empty batches, invalid headers and stale batches follow
///   the same [`plan_batch`] rules as a single-batch response (the transaction
///   filter is classified in fetch order, so abort/commit markers across
///   batches take effect in the right order);
/// * a batch that is [`BatchPlan::Buffer`]ed advances the fetch position to its
///   end and is buffered for delivery;
/// * if the per-partition buffer is full ([`BatchPlan::Defer`]), processing
///   stops immediately: the fetch position is left at that batch's start (the
///   broker session sees the same offset) so the next fetch re-sends that
///   batch *and every batch after it*. Later batches in the same response are
///   not consumed, so nothing is dropped and their control/aborted markers are
///   applied when they are re-fetched.
///
/// The partition's aborted-transaction list from the response is observed
/// before any batch is classified (unchanged from the single-batch path).
fn apply_partition_records(
    state: &mut FetchState,
    topic: &str,
    partition: i32,
    aborted_transactions: Option<&[AbortedTransaction]>,
    records: Option<Vec<RecordBatch>>,
    positions: &mut Positions,
) {
    state
        .filter_mut()
        .observe_aborted(topic, partition, aborted_transactions);

    let Some(batches) = records else {
        // Empty fetch (long poll returned after max_wait).
        return;
    };
    if batches.is_empty() {
        return;
    }

    if positions.next_offset(topic, partition).is_none() {
        debug!("Ignoring fetch batches for {topic}/{partition}: no fetch position");
        return;
    }

    for batch in batches {
        // Re-read the position: earlier batches in this response advance it.
        let Some(fetch_offset) = positions.next_offset(topic, partition) else {
            debug!("Ignoring remaining fetch batches for {topic}/{partition}: no fetch position");
            return;
        };

        // Control/aborted/empty batches, invalid headers and a full buffer are
        // decided by the pure `plan_batch` helper (unit tested in fetch_state).
        let disposition = state.filter_mut().classify(topic, partition, &batch);
        let queue_full = state.batch_queue_full(topic, partition);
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
                if !state.push_batch(topic, partition, batch, min_offset) {
                    // `plan_batch` checked `batch_queue_full`, so this should
                    // only be reachable on a logic error; keep the position so
                    // the batch is re-fetched rather than lost.
                    warn!(
                        "Buffered batch queue unexpectedly full for {topic}/{partition}; keeping fetch offset {fetch_offset}"
                    );
                    return;
                }
                state.clear_stalled_partition(topic, partition);
                positions.set_next(topic, partition, next_offset);
            }
            BatchPlan::Defer => {
                // The per-partition buffer already holds two batches. Do not
                // advance the fetch position: it stays at this batch's start
                // (which is also what the broker session knows), so the next
                // fetch re-sends this batch and every batch after it.
                debug!(
                    "Buffered batch queue full for {topic}/{partition}; keeping fetch offset {fetch_offset} so the batch and all following batches are refetched"
                );
                return;
            }
            BatchPlan::Ignore => {
                debug!(
                    "Ignoring fetch batch for {topic}/{partition} at offset {} (outside fetch offset {fetch_offset})",
                    batch.base_offset
                );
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

/// Build a [`FetchRequest`] from a session decision and a `topic name → topic id`
/// map.
///
/// Kept free of metadata/network access so request construction can be unit
/// tested; [`Fetcher::build_request`] resolves the ids from the metadata cache
/// and passes them in.
fn build_fetch_request(
    params: &FetchParams,
    session: &SessionRequest,
    topic_ids: &HashMap<String, uuid::Uuid>,
) -> FetchRequest {
    let mut topic_parts: HashMap<String, Vec<FetchPartition>> = HashMap::new();
    for p in &session.partitions {
        topic_parts
            .entry(p.topic.clone())
            .or_default()
            .push(fetch_partition(
                p.partition,
                p.offset,
                params.partition_max_bytes,
            ));
    }

    let mut topics = Vec::with_capacity(topic_parts.len());
    for (topic_name, partitions) in topic_parts {
        let topic_id = topic_ids
            .get(&topic_name)
            .copied()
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
        let topic_id = topic_ids
            .get(&topic)
            .copied()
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
        max_wait_ms: params.timeout_ms,
        min_bytes: params.min_bytes,
        max_bytes: params.max_bytes,
        isolation_level: params.isolation_level,
        session_id: session.session_id,
        session_epoch: session.epoch,
        topics,
        forgotten_topics_data,
        rack_id: String::new(),
    }
}

// ===========================================================================
// Fetch error classification
// ===========================================================================

/// Whether a fetch error code is an explicit stale-topic-id rejection: the
/// broker rejected the topic id carried by the request or remembered by the
/// fetch session (the topic was deleted and recreated under the same name, so
/// its topic id changed).
///
/// These errors always invalidate the broker-side incremental fetch session: the
/// session still remembers the old topic id, so an incremental retry (often
/// with zero changed partitions) would keep failing with the same error even
/// after the local metadata was refreshed. The caller discards the session and
/// retries with a fresh full request that lists every desired partition again.
///
/// `UNKNOWN_TOPIC_OR_PARTITION` is deliberately NOT in this set: it also covers
/// transient partition/leader conditions, so it first goes through the normal
/// debounced metadata refresh and retry, and only resets the session when the
/// refreshed metadata shows a stale route (see
/// [`unknown_topic_or_partition_is_stale_route`]).
fn is_stale_topic_id_error(code: KafkaErrorCode) -> bool {
    matches!(
        code,
        KafkaErrorCode::UNKNOWN_TOPIC_ID | KafkaErrorCode::INCONSISTENT_TOPIC_ID
    )
}

/// Whether an `UNKNOWN_TOPIC_OR_PARTITION` fetch error became a stale-route case
/// after the debounced metadata refresh.
///
/// The route is stale when either:
/// * the topic's current id differs from the id the request was built with
///   (`Some(old)` -> `Some(new)` means the topic was recreated; `Some(old)` ->
///   `None` means it disappeared; `None` -> `Some(...)` means it appeared after
///   the request was sent with a nil/unknown id), or
/// * the refreshed partition leader is known and is not the broker the request
///   was sent to (the leader moved while the session still points at the old
///   broker).
///
/// A plain transient condition (same topic id, leader unknown or unchanged)
/// returns `false`, so the caller keeps the session and uses the ordinary
/// retry/backoff path.
fn unknown_topic_or_partition_is_stale_route(
    sent_topic_id: Option<uuid::Uuid>,
    current_topic_id: Option<uuid::Uuid>,
    current_leader: Option<SocketAddr>,
    sent_broker: SocketAddr,
) -> bool {
    sent_topic_id != current_topic_id || current_leader.is_some_and(|leader| leader != sent_broker)
}

/// What to do with a fetch response entry whose topic id could not be resolved
/// while it carried partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnresolvedTopicAction {
    /// Within the bounded recovery budget: discard the session and force a
    /// metadata refresh before retrying.
    Recover,
    /// Budget exhausted: report a structured error and use normal backoff.
    Report,
}

/// Per-broker counter of consecutive fetch responses containing an unresolvable
/// topic entry with partitions.
///
/// The counter bounds the forced-refresh/session-reset loop: the first
/// [`MAX_UNRESOLVED_TOPIC_RECOVERIES`] responses trigger recovery, after which
/// the entry is surfaced as a structured error. A response from the same broker
/// that resolves all its entries clears the counter; normal empty responses
/// never touch it.
#[derive(Debug, Default)]
struct UnresolvedTopicCounter {
    by_broker: HashMap<SocketAddr, u32>,
}

impl UnresolvedTopicCounter {
    fn record_unresolved(&mut self, broker: SocketAddr) -> UnresolvedTopicAction {
        let attempts = self.by_broker.entry(broker).or_insert(0);
        *attempts = attempts.saturating_add(1);
        if *attempts <= MAX_UNRESOLVED_TOPIC_RECOVERIES {
            UnresolvedTopicAction::Recover
        } else {
            UnresolvedTopicAction::Report
        }
    }

    fn record_resolved(&mut self, broker: SocketAddr) {
        self.by_broker.remove(&broker);
    }

    fn clear(&mut self) {
        self.by_broker.clear();
    }

    #[cfg(test)]
    fn attempts(&self, broker: SocketAddr) -> u32 {
        self.by_broker.get(&broker).copied().unwrap_or(0)
    }
}

/// Structured error for a fetch response entry (nil or unknown topic id, empty
/// name) that still carried partitions after the bounded recovery attempts.
fn unresolved_topic_response_error(
    broker: SocketAddr,
    topic_id: uuid::Uuid,
    partitions: usize,
) -> KafkaError {
    if topic_id.is_nil() {
        KafkaError::protocol_kind(
            ProtocolFailureKind::InvalidData,
            format!(
                "fetch response from {broker} carried {partitions} partition(s) for a nil topic id; the topic name and id could not be resolved after metadata refresh"
            ),
        )
    } else {
        KafkaError::broker(
            "fetch",
            KafkaErrorCode::UNKNOWN_TOPIC_ID,
            format!(
                "fetch response from {broker} referenced unresolvable topic id {topic_id} for {partitions} partition(s) after metadata refresh"
            ),
        )
    }
}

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
    use crate::consumer::config::IsolationLevel;
    use crate::consumer::fetch_session::{INITIAL_EPOCH, NO_SESSION_ID, SessionKind};
    use crate::protocol_core::record_batch::attributes::{CONTROL_BATCH, TRANSACTIONAL};
    use bytes::Buf;
    use bytes::Bytes;
    use kafka_client_protocol::Record;

    fn test_params() -> FetchParams {
        FetchParams {
            timeout_ms: 500,
            min_bytes: 1,
            max_bytes: 1024,
            partition_max_bytes: 512,
            isolation_level: 0,
        }
    }

    fn part(topic: &str, partition: i32, offset: i64) -> PartitionFetch {
        PartitionFetch {
            topic: topic.to_string(),
            partition,
            offset,
        }
    }

    #[test]
    fn explicit_stale_topic_id_errors_reset_the_session_but_unknown_topic_or_partition_does_not() {
        for code in [
            KafkaErrorCode::UNKNOWN_TOPIC_ID,
            KafkaErrorCode::INCONSISTENT_TOPIC_ID,
        ] {
            assert!(
                is_stale_topic_id_error(code),
                "{code} must trigger stale-topic session recovery"
            );
            assert!(
                KafkaError::broker_code_is_retryable(code),
                "{code} stays retryable under the central policy"
            );
        }
        for code in [
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            KafkaErrorCode::NONE,
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER,
            KafkaErrorCode::LEADER_NOT_AVAILABLE,
            KafkaErrorCode::REQUEST_TIMED_OUT,
            KafkaErrorCode::OFFSET_OUT_OF_RANGE,
            KafkaErrorCode::REBALANCE_IN_PROGRESS,
            KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
            KafkaErrorCode::INVALID_TOPIC_EXCEPTION,
            KafkaErrorCode::FETCH_SESSION_ID_NOT_FOUND,
            KafkaErrorCode::INVALID_FETCH_SESSION_EPOCH,
        ] {
            assert!(
                !is_stale_topic_id_error(code),
                "{code} must not unconditionally discard a healthy fetch session"
            );
        }
        // UNKNOWN_TOPIC_OR_PARTITION is still retried; it just goes through the
        // debounced-refresh + route-change policy instead of an unconditional
        // session reset.
        assert!(KafkaError::broker_code_is_retryable(
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
        ));
    }

    #[test]
    fn unknown_topic_or_partition_only_resets_the_session_on_a_changed_route() {
        let broker_a: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        let broker_b: SocketAddr = "127.0.0.1:9093".parse().unwrap();
        let id = uuid::Uuid::from_u128(0x01);
        let new_id = uuid::Uuid::from_u128(0x02);

        // Same topic id, same leader: ordinary transient condition -> retry only.
        assert!(!unknown_topic_or_partition_is_stale_route(
            Some(id),
            Some(id),
            Some(broker_a),
            broker_a
        ));
        // Same topic id, leader unknown: ordinary retry (metadata not there yet).
        assert!(!unknown_topic_or_partition_is_stale_route(
            Some(id),
            Some(id),
            None,
            broker_a
        ));
        // Leader moved away from the broker the request went to -> stale route.
        assert!(unknown_topic_or_partition_is_stale_route(
            Some(id),
            Some(id),
            Some(broker_b),
            broker_a
        ));
        // Topic recreated: old id -> new id -> stale route.
        assert!(unknown_topic_or_partition_is_stale_route(
            Some(id),
            Some(new_id),
            Some(broker_a),
            broker_a
        ));
        // Topic disappeared after the request was sent -> stale route.
        assert!(unknown_topic_or_partition_is_stale_route(
            Some(id),
            None,
            None,
            broker_a
        ));
        // Request had a nil/unknown id and the topic appeared after refresh ->
        // stale route.
        assert!(unknown_topic_or_partition_is_stale_route(
            None,
            Some(new_id),
            Some(broker_a),
            broker_a
        ));
        // Both unknown and no leader -> ordinary retry, not a reset.
        assert!(!unknown_topic_or_partition_is_stale_route(
            None, None, None, broker_a
        ));
    }

    #[test]
    fn unresolved_topic_entries_are_bounded_before_reporting_an_error() {
        let broker_a: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        let broker_b: SocketAddr = "127.0.0.1:9093".parse().unwrap();
        let mut counter = UnresolvedTopicCounter::default();

        // First two consecutive unresolvable responses trigger session reset +
        // forced refresh.
        assert_eq!(
            counter.record_unresolved(broker_a),
            UnresolvedTopicAction::Recover
        );
        assert_eq!(counter.attempts(broker_a), 1);
        assert_eq!(
            counter.record_unresolved(broker_a),
            UnresolvedTopicAction::Recover
        );
        assert_eq!(counter.attempts(broker_a), 2);
        // Third and later: report a structured error instead of forcing another
        // refresh/session reset.
        assert_eq!(
            counter.record_unresolved(broker_a),
            UnresolvedTopicAction::Report
        );
        assert_eq!(counter.attempts(broker_a), 3);
        assert_eq!(
            counter.record_unresolved(broker_a),
            UnresolvedTopicAction::Report
        );

        // The budget is per broker.
        assert_eq!(counter.attempts(broker_b), 0);
        assert_eq!(
            counter.record_unresolved(broker_b),
            UnresolvedTopicAction::Recover
        );

        // A resolved response from a broker clears only that broker's budget.
        counter.record_resolved(broker_a);
        assert_eq!(counter.attempts(broker_a), 0);
        assert_eq!(
            counter.record_unresolved(broker_a),
            UnresolvedTopicAction::Recover
        );
        assert_eq!(counter.attempts(broker_b), 1);

        // A new assignment clears all budgets.
        counter.clear();
        assert_eq!(counter.attempts(broker_a), 0);
        assert_eq!(counter.attempts(broker_b), 0);
    }

    #[test]
    fn unresolved_topic_response_errors_are_structured() {
        let broker: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        // A known-but-unresolvable topic id is a structured broker error carrying
        // UNKNOWN_TOPIC_ID (retryable), not a protocol decode error.
        let error = unresolved_topic_response_error(broker, uuid::Uuid::from_u128(0x01), 2);
        assert_eq!(error.broker_code(), Some(KafkaErrorCode::UNKNOWN_TOPIC_ID));
        assert!(error.is_retryable());
        let text = error.to_string();
        assert!(text.contains("unresolvable topic id"), "{text}");
        assert!(text.contains("2 partition"), "{text}");

        // A nil topic id (neither name nor id resolved) is a structured protocol
        // error.
        let error = unresolved_topic_response_error(broker, uuid::Uuid::nil(), 1);
        let text = error.to_string();
        assert!(text.contains("nil topic id"), "{text}");
        assert!(text.contains("1 partition"), "{text}");
        assert!(error.broker_code().is_none());
    }

    #[test]
    fn stale_topic_recovery_rebuilds_a_full_request_with_the_new_topic_id() {
        let broker: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        let old_id = uuid::Uuid::from_u128(0x01);
        let new_id = uuid::Uuid::from_u128(0x02);
        let mut tracker = FetchSessionTracker::new(true);
        let desired = vec![part("orders", 0, 10), part("orders", 1, 4)];

        // 1. The initial full request creates the broker session with the OLD
        //    topic id (stale metadata).
        let full = tracker.prepare(broker, &desired);
        assert_eq!(full.kind, SessionKind::Full);
        let old_ids = HashMap::from([("orders".to_string(), old_id)]);
        let old_request = build_fetch_request(&test_params(), &full, &old_ids);
        assert_eq!(old_request.topics.len(), 1);
        assert_eq!(old_request.topics[0].topic_id, old_id);
        assert_eq!(
            tracker.complete(broker, &full, 77, KafkaErrorCode::NONE),
            ResponseAction::Applied
        );

        // 2. With no offset change the next request is the normal KIP-227
        //    incremental long poll (zero partitions) on session 77; the broker
        //    answers it with a stale-topic error because the session remembers
        //    the old topic id. Recovery discards the session and returns the
        //    broker-side id to release.
        let incremental = tracker.prepare(broker, &desired);
        assert_eq!(incremental.kind, SessionKind::Incremental);
        assert_eq!(incremental.session_id, 77);
        assert!(incremental.partitions.is_empty());
        assert_eq!(tracker.abort_and_take_session_id(broker), Some(77));
        assert_eq!(tracker.active_session_id(broker), None);

        // 3. After the forced metadata refresh the next prepare is a full
        //    request that lists every desired partition again, so the request
        //    built from the refreshed topic id carries the NEW id.
        let retry = tracker.prepare(broker, &desired);
        assert_eq!(retry.kind, SessionKind::Full);
        assert_eq!(retry.session_id, NO_SESSION_ID);
        assert_eq!(retry.epoch, INITIAL_EPOCH);
        assert_eq!(retry.partitions, desired);
        assert!(retry.forgotten.is_empty());
        let new_ids = HashMap::from([("orders".to_string(), new_id)]);
        let new_request = build_fetch_request(&test_params(), &retry, &new_ids);
        assert_eq!(new_request.topics.len(), 1);
        assert_eq!(new_request.topics[0].topic, "orders");
        assert_eq!(
            new_request.topics[0].topic_id, new_id,
            "the full retry must carry the recreated topic's new id"
        );
        assert_ne!(new_request.topics[0].topic_id, old_id);
        assert_eq!(new_request.topics[0].partitions.len(), 2);
        assert_eq!(new_request.session_id, NO_SESSION_ID);
        assert_eq!(new_request.session_epoch, INITIAL_EPOCH);
    }

    #[test]
    fn normal_incremental_fetches_keep_the_session_and_only_send_changed_partitions() {
        let broker: SocketAddr = "127.0.0.1:9093".parse().unwrap();
        let topic_id = uuid::Uuid::from_u128(9);
        let ids = HashMap::from([("orders".to_string(), topic_id)]);
        let mut tracker = FetchSessionTracker::new(true);
        let initial = vec![part("orders", 0, 0), part("orders", 1, 0)];
        let full = tracker.prepare(broker, &initial);
        assert_eq!(full.kind, SessionKind::Full);
        assert_eq!(
            tracker.complete(broker, &full, 11, KafkaErrorCode::NONE),
            ResponseAction::Applied
        );

        // No offset changed: a zero-partition incremental long poll, session kept.
        let idle = tracker.prepare(broker, &initial);
        assert_eq!(idle.kind, SessionKind::Incremental);
        assert_eq!(idle.session_id, 11);
        assert!(idle.partitions.is_empty());
        assert!(idle.forgotten.is_empty());
        assert_eq!(
            tracker.complete(broker, &idle, 11, KafkaErrorCode::NONE),
            ResponseAction::Applied
        );
        assert_eq!(tracker.active_session_id(broker), Some(11));

        // One partition advanced: the incremental request carries only that
        // partition and the current topic id; the session is not reset.
        let advanced = vec![part("orders", 0, 5), part("orders", 1, 0)];
        let incremental = tracker.prepare(broker, &advanced);
        assert_eq!(incremental.kind, SessionKind::Incremental);
        assert_eq!(incremental.session_id, 11);
        assert_eq!(incremental.epoch, 2);
        assert_eq!(incremental.partitions, vec![part("orders", 0, 5)]);
        assert!(incremental.forgotten.is_empty());
        let request = build_fetch_request(&test_params(), &incremental, &ids);
        assert_eq!(request.session_id, 11, "session must be reused");
        assert_eq!(request.session_epoch, 2);
        assert_eq!(request.topics.len(), 1);
        assert_eq!(request.topics[0].topic_id, topic_id);
        assert_eq!(request.topics[0].partitions.len(), 1);
        assert_eq!(request.topics[0].partitions[0].partition, 0);
        assert_eq!(request.topics[0].partitions[0].fetch_offset, 5);
        assert_eq!(tracker.active_session_id(broker), Some(11));
    }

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

    // ==================================================================
    // H2: multi-batch partition payloads in `handle_partition_data`
    // ==================================================================

    fn record_batch(base_offset: i64, values: &[&str]) -> RecordBatch {
        let mut batch = RecordBatch::new(base_offset);
        for (index, value) in values.iter().enumerate() {
            batch.add_record(
                Record::new(index as i32, 0).with_value(Bytes::from(value.to_string())),
            );
        }
        batch
    }

    fn txn_batch(base_offset: i64, producer_id: i64, values: &[&str]) -> RecordBatch {
        let mut batch = record_batch(base_offset, values);
        batch.producer_id = producer_id;
        batch.producer_epoch = 0;
        batch.attributes |= TRANSACTIONAL;
        batch
    }

    fn control_batch(base_offset: i64, producer_id: i64, record_type: i16) -> RecordBatch {
        let mut key = Vec::with_capacity(4);
        key.extend_from_slice(&0i16.to_be_bytes()); // control record version
        key.extend_from_slice(&record_type.to_be_bytes());
        let mut batch = RecordBatch::new(base_offset);
        batch.producer_id = producer_id;
        batch.producer_epoch = 0;
        batch.attributes |= TRANSACTIONAL | CONTROL_BATCH;
        batch.add_record(
            Record::new(0, 0)
                .with_key(Bytes::from(key))
                .with_value(Bytes::from(vec![0u8; 6])),
        );
        batch
    }

    /// Drain the buffered records as `(offset, value)` pairs.
    fn delivered(state: &mut FetchState, max_records: usize) -> Vec<(i64, String)> {
        state
            .take(max_records)
            .into_iter()
            .map(|record| {
                (
                    record.offset,
                    record
                        .value
                        .map(|value| String::from_utf8_lossy(&value).into_owned())
                        .unwrap_or_default(),
                )
            })
            .collect()
    }

    #[test]
    fn multi_batch_partition_payload_delivers_every_batch_in_order() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        let mut positions = Positions::new();
        positions.set_position("t", 0, 0);

        // A missing records payload and an empty batch list are no-ops.
        apply_partition_records(&mut state, "t", 0, None, None, &mut positions);
        apply_partition_records(&mut state, "t", 0, None, Some(vec![]), &mut positions);
        assert_eq!(positions.next_offset("t", 0), Some(0));
        assert!(!state.has_buffered());

        // One response carrying two contiguous batches for one partition (the
        // per-partition buffer holds at most two batches; see the queue-full
        // test for larger responses).
        let batches = vec![record_batch(0, &["a", "b"]), record_batch(2, &["c"])];
        apply_partition_records(&mut state, "t", 0, None, Some(batches), &mut positions);

        assert_eq!(
            positions.next_offset("t", 0),
            Some(3),
            "the fetch position must advance past the last batch, not just the first"
        );
        assert_eq!(
            delivered(&mut state, 10),
            vec![
                (0, "a".to_string()),
                (1, "b".to_string()),
                (2, "c".to_string()),
            ],
            "every batch must be delivered in wire/offset order"
        );
        assert!(!state.has_buffered());

        // The next response continues seamlessly with two more batches.
        let batches = vec![record_batch(3, &["d", "e"]), record_batch(5, &["f"])];
        apply_partition_records(&mut state, "t", 0, None, Some(batches), &mut positions);
        assert_eq!(positions.next_offset("t", 0), Some(6));
        assert_eq!(
            delivered(&mut state, 10),
            vec![
                (3, "d".to_string()),
                (4, "e".to_string()),
                (5, "f".to_string()),
            ]
        );
    }

    #[test]
    fn multi_batch_control_aborted_and_empty_batches_advance_in_order() {
        let mut state = FetchState::new(IsolationLevel::ReadCommitted);
        let mut positions = Positions::new();
        positions.set_position("t", 0, 0);

        let aborted = [AbortedTransaction {
            producer_id: 7,
            first_offset: 2,
        }];
        // Empty batch occupying offsets 6..=7.
        let mut empty = RecordBatch::new(6);
        empty.last_offset_delta = 1;
        let batches = vec![
            record_batch(0, &["a", "b"]), // 0..=1 deliver
            txn_batch(2, 7, &["x", "y"]), // 2..=3 aborted by the reported range
            control_batch(4, 7, 0),       // abort marker at 4 ends the range
            txn_batch(5, 7, &["d"]),      // 5 deliver (new transaction after marker)
            empty,                        // 6..=7 empty batch: advance only
        ];
        apply_partition_records(
            &mut state,
            "t",
            0,
            Some(&aborted),
            Some(batches),
            &mut positions,
        );

        assert_eq!(
            positions.next_offset("t", 0),
            Some(8),
            "control/aborted/empty batches across the response must all advance the position"
        );
        assert_eq!(
            delivered(&mut state, 10),
            vec![
                (0, "a".to_string()),
                (1, "b".to_string()),
                (5, "d".to_string()),
            ],
            "only visible batches are delivered; control/aborted/empty ones are skipped"
        );
    }

    #[test]
    fn queue_full_defers_remaining_batches_without_dropping_or_advancing() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        let mut positions = Positions::new();
        positions.set_position("t", 0, 0);

        // Four batches in one response; only the first two fit in the
        // per-partition buffer (MAX_BUFFERED_BATCHES_PER_PARTITION == 2).
        let first_response = Some(vec![
            record_batch(0, &["a", "b"]),
            record_batch(2, &["c", "d"]),
            record_batch(4, &["e", "f"]),
            record_batch(6, &["g"]),
        ]);
        apply_partition_records(&mut state, "t", 0, None, first_response, &mut positions);

        assert_eq!(
            positions.next_offset("t", 0),
            Some(4),
            "when the third batch is deferred the fetch offset must stay at its start \
             so it and every later batch are re-fetched"
        );
        assert!(state.batch_queue_full("t", 0));
        assert_eq!(
            delivered(&mut state, 10),
            vec![
                (0, "a".to_string()),
                (1, "b".to_string()),
                (2, "c".to_string()),
                (3, "d".to_string()),
            ],
            "only the batches that fit are buffered"
        );
        assert_eq!(
            positions.next_offset("t", 0),
            Some(4),
            "draining the buffer must not move the fetch position"
        );
        assert!(!state.has_buffered());

        // The next fetch from offset 4 re-sends the deferred batch and the one
        // after it; both are delivered, so nothing was dropped.
        let second_response = Some(vec![record_batch(4, &["e", "f"]), record_batch(6, &["g"])]);
        apply_partition_records(&mut state, "t", 0, None, second_response, &mut positions);
        assert_eq!(positions.next_offset("t", 0), Some(7));
        assert_eq!(
            delivered(&mut state, 10),
            vec![
                (4, "e".to_string()),
                (5, "f".to_string()),
                (6, "g".to_string()),
            ],
            "the deferred and following batches must be delivered after the refetch"
        );
    }

    #[test]
    fn multi_batch_respects_fetch_offset_and_invalid_headers() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        let mut positions = Positions::new();

        // Fetch position in the middle of the first batch: records below the
        // position are skipped while the rest of that batch and the later
        // batches are delivered in order.
        positions.set_position("t", 0, 1);
        let batches = vec![
            record_batch(0, &["a", "b"]), // offsets 0,1 -> only 1 is delivered
            record_batch(2, &["c"]),
        ];
        apply_partition_records(&mut state, "t", 0, None, Some(batches), &mut positions);
        assert_eq!(positions.next_offset("t", 0), Some(3));
        assert_eq!(
            delivered(&mut state, 10),
            vec![(1, "b".to_string()), (2, "c".to_string()),]
        );

        // A stale batch entirely before the position is ignored; an invalid
        // header advances by one and later batches still get through.
        positions.set_position("t", 0, 10);
        let mut invalid = record_batch(10, &["bad"]);
        invalid.last_offset_delta = -1;
        let batches = vec![
            record_batch(0, &["stale"]), // stale: ignored
            invalid,                     // invalid header: 10 -> 11
            record_batch(11, &["ok"]),   // delivered at 11
        ];
        apply_partition_records(&mut state, "t", 0, None, Some(batches), &mut positions);
        assert_eq!(positions.next_offset("t", 0), Some(12));
        assert_eq!(delivered(&mut state, 10), vec![(11, "ok".to_string())]);
    }
}
