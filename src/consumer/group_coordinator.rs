//! GroupCoordinator — independent actor for consumer group coordination
//!
//! Responsibilities:
//! - Join/Sync group protocol
//! - Background heartbeat loop
//! - Sends GroupEvent to the orchestrator on assignment/lifecycle changes

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::consumer::assignor::NO_GENERATION;
use crate::consumer::config::{ConsumerConfig, PartitionAssignmentStrategy};
use crate::consumer::util::{
    build_protocol_metadata, compute_all_assignments, decode_assignment, encode_assignment,
    find_coordinator_raw, map_heartbeat_error,
};
use crate::error::{KafkaError, Result};
use crate::protocol::{
    HeartbeatRequest, JoinGroupRequest, JoinGroupRequestProtocol, JoinGroupResponse,
    SyncGroupRequest, SyncGroupRequestAssignment, SyncGroupResponse,
};
use kafka_client_protocol::KafkaErrorCode;

// ===========================================================================
// Communication types
// ===========================================================================

pub(crate) enum GroupCommand {
    /// Join the group with the given topics (starts join+sync protocol).
    Join {
        topics: Vec<String>,
        /// The member's current assignment, carried to the leader so sticky
        /// balancing can minimize partition movement.
        previous_assignment: HashMap<String, Vec<i32>>,
    },
    /// Leave the group (stop heartbeat, orchestrator handles the Leave RPC).
    ///
    /// The optional reply is resolved once the coordinator has reset its
    /// membership state, so the orchestrator can order a subsequent `Join`
    /// after it.
    Leave { reply: Option<oneshot::Sender<()>> },
    /// The orchestrator's commit path re-discovered the group coordinator
    /// (NOT_COORDINATOR / retryable transport failure). Keep the actor's cached
    /// address in sync so the background heartbeat does not keep talking to a
    /// stale broker (H1).
    CoordinatorChanged(SocketAddr),
    /// Shut down the coordinator task.
    Shutdown,
}

#[derive(Debug)]
pub(crate) enum GroupEvent {
    /// Join+Sync completed; the consumer has been assigned partitions.
    AssignmentChanged {
        partitions: HashMap<String, Vec<i32>>,
        coordinator: SocketAddr,
        member_id: String,
        generation_id: i32,
    },
    /// Heartbeat returned REBALANCE_IN_PROGRESS — need to rejoin.
    RebalanceRequired,
    /// The coordinator actor re-discovered the group coordinator while keeping
    /// the membership stable (after a transient transport failure); the
    /// orchestrator should refresh its cached address for commits/offset
    /// fetches (H1).
    CoordinatorChanged(SocketAddr),
    /// Non-recoverable heartbeat error.
    FatalError(KafkaError),
}

/// How long `shutdown` waits for the coordinator task to stop.
const COORDINATOR_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// Consecutive transient heartbeat failures before the orchestrator is asked
/// to rejoin (H1). A single transport blip is retried on the next heartbeat
/// tick without forcing a rebalance; a coordinator that stays unreachable is
/// reported instead of being silently ignored forever.
const HEARTBEAT_FAILURE_THRESHOLD: u32 = 2;

/// JoinGroup attempts for the `MEMBER_ID_REQUIRED` handshake (the broker may
/// issue a fresh proposed member id).
const MAX_JOIN_GROUP_ATTEMPTS: usize = 10;

pub(crate) struct GroupCoordinatorHandle {
    pub cmd_tx: mpsc::UnboundedSender<GroupCommand>,
    pub join_handle: tokio::task::JoinHandle<()>,
}

impl GroupCoordinatorHandle {
    /// Ask the coordinator to stop heartbeating and reset its membership state.
    ///
    /// Waits (bounded) until the command was processed, so a `Join` sent
    /// afterwards is guaranteed to see the reset state.
    pub async fn leave(&self) -> bool {
        let (tx, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(GroupCommand::Leave { reply: Some(tx) })
            .is_err()
        {
            return false;
        }
        tokio::time::timeout(Duration::from_secs(1), rx)
            .await
            .is_ok()
    }

    /// Ask the coordinator to stop and wait (bounded) for its task to finish.
    ///
    /// A blocking JoinGroup/Heartbeat RPC can outlive the timeout; in that case
    /// the task is detached instead of blocking `close()` forever.
    pub async fn shutdown(self) {
        let _ = self.cmd_tx.send(GroupCommand::Shutdown);
        match tokio::time::timeout(COORDINATOR_SHUTDOWN_TIMEOUT, self.join_handle).await {
            Ok(Ok(())) => debug!("GroupCoordinator stopped"),
            Ok(Err(e)) => warn!("GroupCoordinator task failed: {e}"),
            Err(_) => warn!("GroupCoordinator did not stop within the shutdown timeout"),
        }
    }
}

// ===========================================================================
// GroupCoordinator actor
// ===========================================================================

pub(crate) fn spawn_group_coordinator(
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,
) -> (GroupCoordinatorHandle, mpsc::UnboundedReceiver<GroupEvent>) {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (event_tx, event_rx) = mpsc::unbounded_channel();

    let join_handle = tokio::spawn(async move {
        let mut gc = GroupCoordinator {
            cluster,
            config,
            cmd_rx,
            event_tx,
            state: GroupState::Idle,
            membership: Membership::default(),
            coordinator: None,
            subscribed_topics: Vec::new(),
            heartbeat_failures: 0,
        };
        gc.run().await;
    });

    let handle = GroupCoordinatorHandle {
        cmd_tx,
        join_handle,
    };
    (handle, event_rx)
}

/// Why `join_with_retry` returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinLoopExit {
    /// Stopped joining (joined successfully, or a Leave interrupted it); the
    /// actor continues to serve commands.
    Continue,
    /// The actor received Shutdown (or the orchestrator is gone) and must exit.
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GroupState {
    Idle,
    Joining,
    Stable,
}

/// JoinGroup protocol name for the configured assignment strategy.
///
/// These names are the Java `PartitionAssignor` protocol names the broker uses
/// to pick a common protocol for the group. Only eager assignors are exposed:
/// `sticky` is the eager sticky assignor, not KIP-429 `cooperative-sticky`.
fn protocol_name(strategy: PartitionAssignmentStrategy) -> &'static str {
    match strategy {
        PartitionAssignmentStrategy::Range => "range",
        PartitionAssignmentStrategy::RoundRobin => "roundrobin",
        PartitionAssignmentStrategy::Sticky => "sticky",
    }
}

/// Membership identity carried across join/sync/heartbeat attempts.
///
/// H2: transient JoinGroup/SyncGroup/`find_coordinator` failures must preserve
/// `member_id`, `generation_id` and `previous_assignment` so the client keeps
/// its group identity (no ghost member, sticky ownership survives) while it
/// retries. Only member-identity errors (`UNKNOWN_MEMBER_ID`,
/// `ILLEGAL_GENERATION`, failed `MEMBER_ID_REQUIRED` handling) or
/// non-retryable failures reset the corresponding fields.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Membership {
    member_id: String,
    /// Generation that produced `previous_assignment`; `NO_GENERATION` (-1)
    /// until the first successful join (L1, matches Java's `NO_GENERATION`).
    generation_id: i32,
    leader: String,
    protocol_name: Option<String>,
    previous_assignment: HashMap<String, Vec<i32>>,
}

impl Default for Membership {
    fn default() -> Self {
        Self {
            member_id: String::new(),
            generation_id: NO_GENERATION,
            leader: String::new(),
            protocol_name: None,
            previous_assignment: HashMap::new(),
        }
    }
}

impl Membership {
    /// Reset the member identity to a brand-new member while keeping the
    /// previous assignment as a sticky hint (used for `UNKNOWN_MEMBER_ID` and
    /// failed `MEMBER_ID_REQUIRED` handling). Keeping the hint is safe:
    /// it is only honored for partitions that still exist and topics the member
    /// still subscribes to, and conflict resolution prefers any higher
    /// generation; with generation `-1` this member loses conflicts to
    /// established members.
    fn reset_member_identity(&mut self) {
        self.member_id.clear();
        self.generation_id = NO_GENERATION;
        self.leader.clear();
        self.protocol_name = None;
    }

    /// `ILLEGAL_GENERATION`: the broker still knows the member, but the
    /// generation is stale. Reset the generation only (Java keeps the member id
    /// in this case) and keep the previous assignment as a sticky hint.
    fn reset_generation(&mut self) {
        self.generation_id = NO_GENERATION;
        self.leader.clear();
        self.protocol_name = None;
    }

    /// Clear the whole membership (explicit leave, fatal/non-retryable error).
    fn reset_all(&mut self) {
        *self = Self::default();
    }

    /// Apply a classified join/sync failure to the membership state.
    fn apply(&mut self, action: MembershipFailureAction) {
        match action {
            MembershipFailureAction::Retry { .. } => {}
            MembershipFailureAction::ResetGeneration => self.reset_generation(),
            MembershipFailureAction::ResetMember => self.reset_member_identity(),
            MembershipFailureAction::Fatal => self.reset_all(),
        }
    }
}

/// What a failed JoinGroup / SyncGroup / `find_coordinator` attempt means for
/// the member's state (H2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MembershipFailureAction {
    /// Transient failure: keep `member_id`, `generation_id` and
    /// `previous_assignment` and retry after backoff. `invalidate_coordinator`
    /// tells the actor to drop its cached coordinator so the retry re-discovers
    /// it.
    Retry { invalidate_coordinator: bool },
    /// `ILLEGAL_GENERATION`: keep the member id, reset the generation to
    /// `NO_GENERATION` and retry (Java semantics).
    ResetGeneration,
    /// `UNKNOWN_MEMBER_ID` / `MEMBER_ID_REQUIRED` handling failure: clear the
    /// member identity (keeping the previous assignment only as a sticky hint).
    ResetMember,
    /// Non-retryable failure: clear all membership state.
    Fatal,
}

/// Classify a JoinGroup / SyncGroup / `find_coordinator` failure (H2).
///
/// The central retryability policy ([`KafkaError::broker_code_is_retryable`])
/// decides retryable broker codes; `UNKNOWN_MEMBER_ID` and `ILLEGAL_GENERATION`
/// are explicitly **not** retryable in that policy and are routed to the
/// member-identity reset actions instead of a plain retry.
fn classify_group_failure(error: &KafkaError) -> MembershipFailureAction {
    match error {
        KafkaError::RebalanceRequired => MembershipFailureAction::Retry {
            invalidate_coordinator: false,
        },
        KafkaError::IllegalGeneration(_) => MembershipFailureAction::ResetGeneration,
        KafkaError::UnknownMemberId(_) => MembershipFailureAction::ResetMember,
        KafkaError::GroupError { error: code, .. } => match *code {
            KafkaErrorCode::NOT_COORDINATOR | KafkaErrorCode::COORDINATOR_NOT_AVAILABLE => {
                MembershipFailureAction::Retry {
                    invalidate_coordinator: true,
                }
            }
            KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS => MembershipFailureAction::Retry {
                invalidate_coordinator: false,
            },
            KafkaErrorCode::ILLEGAL_GENERATION => MembershipFailureAction::ResetGeneration,
            KafkaErrorCode::UNKNOWN_MEMBER_ID | KafkaErrorCode::MEMBER_ID_REQUIRED => {
                MembershipFailureAction::ResetMember
            }
            code if KafkaError::broker_code_is_retryable(code) => MembershipFailureAction::Retry {
                invalidate_coordinator: false,
            },
            _ => MembershipFailureAction::Fatal,
        },
        // Transport/connection/timeout failures are transient: keep the
        // membership and retry; a retry re-discovers the coordinator if the
        // connection failed. Non-retryable transport failures (TLS
        // configuration, non-framing decode errors) are fatal.
        error if error.is_retryable() => MembershipFailureAction::Retry {
            invalidate_coordinator: error.is_connection_error(),
        },
        _ => MembershipFailureAction::Fatal,
    }
}

/// How the heartbeat loop should react to a failed heartbeat or coordinator
/// lookup (H1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeartbeatDecision {
    /// The coordinator moved/loaded or transient failures persisted: keep the
    /// membership (a rejoin, not a new member) and ask the orchestrator to
    /// rejoin. `invalidate_coordinator` drops the cached address first.
    Rejoin { invalidate_coordinator: bool },
    /// Transient failure below the reporting threshold: keep the membership,
    /// stay stable and retry on the next heartbeat tick. Transport failures
    /// invalidate the cached coordinator so the retry re-discovers it.
    Retry {
        invalidate_coordinator: bool,
        consecutive_failures: u32,
    },
    /// Membership is invalid or the failure is non-retryable: report a fatal
    /// error to the orchestrator and reset the membership.
    Fatal,
}

/// Classify one heartbeat failure (H1).
///
/// * `REBALANCE_IN_PROGRESS` is the normal rebalance flow: keep the current
///   coordinator, keep the membership and rejoin.
/// * `NOT_COORDINATOR`, `COORDINATOR_NOT_AVAILABLE` and
///   `COORDINATOR_LOAD_IN_PROGRESS` mean the coordinator moved or is not ready:
///   invalidate the cached address and rejoin immediately (the rejoin
///   re-discovers the coordinator).
/// * Retryable transport/broker failures are retried on the heartbeat cadence
///   while keeping the membership; on the
///   [`HEARTBEAT_FAILURE_THRESHOLD`]-th consecutive failure the orchestrator is
///   asked to rejoin instead of silently retrying forever.
/// * `ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID` and non-retryable errors are
///   fatal for the membership (reported as `GroupEvent::FatalError`).
fn decide_heartbeat_failure(
    error: &KafkaError,
    consecutive_failures_before: u32,
) -> HeartbeatDecision {
    let coordinator_unavailable = matches!(
        error,
        KafkaError::GroupError { error: code, .. }
            if matches!(
                *code,
                KafkaErrorCode::NOT_COORDINATOR
                    | KafkaErrorCode::COORDINATOR_NOT_AVAILABLE
                    | KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS
            )
    );
    if coordinator_unavailable {
        return HeartbeatDecision::Rejoin {
            invalidate_coordinator: true,
        };
    }
    match error {
        KafkaError::RebalanceRequired => HeartbeatDecision::Rejoin {
            invalidate_coordinator: false,
        },
        KafkaError::IllegalGeneration(_) | KafkaError::UnknownMemberId(_) => {
            HeartbeatDecision::Fatal
        }
        KafkaError::GroupError { error: code, .. }
            if !KafkaError::broker_code_is_retryable(*code) =>
        {
            HeartbeatDecision::Fatal
        }
        error if error.is_retryable() => {
            let consecutive_failures = consecutive_failures_before.saturating_add(1);
            if consecutive_failures >= HEARTBEAT_FAILURE_THRESHOLD {
                HeartbeatDecision::Rejoin {
                    invalidate_coordinator: true,
                }
            } else {
                HeartbeatDecision::Retry {
                    invalidate_coordinator: error.is_connection_error(),
                    consecutive_failures,
                }
            }
        }
        _ => HeartbeatDecision::Fatal,
    }
}

struct GroupCoordinator {
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,
    cmd_rx: mpsc::UnboundedReceiver<GroupCommand>,
    event_tx: mpsc::UnboundedSender<GroupEvent>,

    state: GroupState,
    membership: Membership,
    coordinator: Option<SocketAddr>,
    subscribed_topics: Vec<String>,
    /// Consecutive transient heartbeat failures (H1); reset on a successful
    /// heartbeat or when a rejoin is requested.
    heartbeat_failures: u32,
}

impl GroupCoordinator {
    async fn run(&mut self) {
        let mut heartbeat_interval = interval(self.config.heartbeat_interval);
        // If a heartbeat (or a coordinator re-discovery) takes longer than the
        // interval, skip the missed ticks instead of firing a burst of
        // back-to-back heartbeats (H1: no busy loop).
        heartbeat_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        heartbeat_interval.reset(); // don't tick immediately

        loop {
            match self.state.clone() {
                GroupState::Idle | GroupState::Joining => {
                    tokio::select! {
                        cmd = self.cmd_rx.recv() => {
                            match cmd {
                                Some(GroupCommand::Join {
                                    topics,
                                    previous_assignment,
                                }) => {
                                    self.subscribed_topics = topics;
                                    self.membership.previous_assignment = previous_assignment;
                                    if self.join_with_retry().await == JoinLoopExit::Shutdown {
                                        break;
                                    }
                                }
                                Some(GroupCommand::Leave { reply }) => {
                                    self.reset_state();
                                    if let Some(reply) = reply {
                                        let _ = reply.send(());
                                    }
                                }
                                Some(GroupCommand::CoordinatorChanged(coordinator)) => {
                                    self.coordinator = Some(coordinator);
                                }
                                Some(GroupCommand::Shutdown) | None => break,
                            }
                        }
                    }
                }
                GroupState::Stable => {
                    tokio::select! {
                        _ = heartbeat_interval.tick() => {
                            if !self.handle_heartbeat_tick().await {
                                break; // orchestrator dropped
                            }
                        }
                        cmd = self.cmd_rx.recv() => {
                            match cmd {
                                Some(GroupCommand::Join {
                                    topics,
                                    previous_assignment,
                                }) => {
                                    self.subscribed_topics = topics;
                                    self.membership.previous_assignment = previous_assignment;
                                    if self.join_with_retry().await == JoinLoopExit::Shutdown {
                                        break;
                                    }
                                }
                                Some(GroupCommand::Leave { reply }) => {
                                    self.reset_state();
                                    if let Some(reply) = reply {
                                        let _ = reply.send(());
                                    }
                                }
                                Some(GroupCommand::CoordinatorChanged(coordinator)) => {
                                    self.coordinator = Some(coordinator);
                                    self.heartbeat_failures = 0;
                                }
                                Some(GroupCommand::Shutdown) | None => break,
                            }
                        }
                    }
                }
            }
        }
        debug!("GroupCoordinator shutting down");
    }

    /// Retry `do_join()` on failure with exponential backoff + jitter.
    ///
    /// - Initial backoff: 200ms
    /// - Doubles each attempt, capped at `session_timeout / 2`
    /// - Random jitter of ±50% to avoid thundering herd
    ///
    /// The loop is interruptible by `Leave` and `Shutdown` commands.
    async fn join_with_retry(&mut self) -> JoinLoopExit {
        const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
        let max_backoff = {
            let raw = self.config.session_timeout / 2;
            // cap at 5s so even a very long session timeout doesn't make
            // the first-rebalance delay unbearable
            raw.min(Duration::from_secs(5))
        };
        let mut backoff = INITIAL_BACKOFF;

        loop {
            self.state = GroupState::Joining;
            self.do_join().await;
            if self.state == GroupState::Stable {
                // Send an immediate heartbeat to establish the session,
                // rather than waiting for the next interval tick.
                if !self.handle_heartbeat_tick().await {
                    return JoinLoopExit::Shutdown;
                }
                return JoinLoopExit::Continue; // success
            }

            // Join failed — sleep with backoff, listen for interrupts
            // Apply ±50% jitter so concurrent consumers don't retry in lockstep
            let jitter = {
                let half = backoff.as_millis() as u64 / 2;
                let offset = if half > 0 {
                    rand::random::<u64>() % (half * 2 + 1)
                } else {
                    0
                };
                Duration::from_millis((half + offset).max(1))
            };

            tokio::select! {
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(GroupCommand::Leave { reply }) => {
                            self.reset_state();
                            if let Some(reply) = reply {
                                let _ = reply.send(());
                            }
                            return JoinLoopExit::Continue;
                        }
                        Some(GroupCommand::Shutdown) | None => return JoinLoopExit::Shutdown,
                        _ => {} // other commands: ignore, continue retry
                    }
                }
                _ = tokio::time::sleep(jitter) => {
                    // Backoff elapsed — retry join
                }
            }

            // Exponential backoff, capped
            backoff = (backoff * 2).min(max_backoff);
        }
    }

    // ------------------------------------------------------------------
    // Join+Sync protocol
    // ------------------------------------------------------------------

    /// Apply the H2 failure policy for a failed JoinGroup / SyncGroup /
    /// `find_coordinator` attempt.
    ///
    /// Transient failures keep the membership so the retry carries the same
    /// `member_id`/`generation_id`/`previous_assignment`; only member-identity
    /// errors or non-retryable failures reset (part of) it.
    fn handle_group_failure(&mut self, error: &KafkaError) {
        let action = classify_group_failure(error);
        self.membership.apply(action);
        match action {
            MembershipFailureAction::Retry {
                invalidate_coordinator,
            } => {
                if invalidate_coordinator {
                    self.coordinator = None;
                }
            }
            MembershipFailureAction::ResetGeneration | MembershipFailureAction::ResetMember => {}
            MembershipFailureAction::Fatal => {
                self.coordinator = None;
                self.state = GroupState::Idle;
                self.heartbeat_failures = 0;
            }
        }
    }

    async fn do_join(&mut self) {
        let group_id = match self.config.group_id.as_deref() {
            Some(id) => id.to_string(),
            None => return,
        };

        let coord_addr = match find_coordinator_raw(&self.cluster, &group_id).await {
            Ok(addr) => {
                self.coordinator = Some(addr);
                addr
            }
            Err(e) => {
                // H2: a transient coordinator lookup failure must not clear
                // member_id/generation/previous_assignment; retry with backoff
                // (join_with_retry) and re-discover the coordinator.
                warn!("find_coordinator failed: {e:?}, will retry with membership preserved");
                self.coordinator = None;
                self.handle_group_failure(&e);
                return;
            }
        };

        // `retry_member_id` starts from the retained member id: a retried join
        // after a transient failure keeps the existing membership instead of
        // requesting a new one.
        let mut retry_member_id = self.membership.member_id.clone();
        for _ in 0..MAX_JOIN_GROUP_ATTEMPTS {
            // Standard `i16 version + ConsumerProtocolSubscription` metadata:
            // the previous assignment travels in `owned_partitions` while
            // `generation_id` carries the member's current generation. On a
            // rebalance this is the generation that produced
            // `previous_assignment`; a brand-new member sends -1
            // (NO_GENERATION, L1). Rebuilt per attempt so a MEMBER_ID_REQUIRED
            // retry carries the refreshed generation.
            let protocol_metadata = match build_protocol_metadata(
                &self.subscribed_topics,
                &self.membership.previous_assignment,
                self.membership.generation_id,
            ) {
                Ok(metadata) => metadata,
                Err(e) => {
                    warn!("Failed to encode consumer protocol subscription metadata: {e}");
                    self.reset_state();
                    return;
                }
            };

            let name = protocol_name(self.config.partition_assignment_strategy).to_string();

            let request = JoinGroupRequest {
                group_id: group_id.clone(),
                session_timeout_ms: self.config.session_timeout.as_millis() as i32,
                rebalance_timeout_ms: self.config.rebalance_timeout.as_millis() as i32,
                member_id: retry_member_id.clone(),
                group_instance_id: None,
                protocol_type: "consumer".to_string(),
                protocols: vec![JoinGroupRequestProtocol {
                    name,
                    metadata: protocol_metadata.clone(),
                }],
                reason: None,
            };

            let response: JoinGroupResponse =
                match self.cluster.send_to_broker(coord_addr, &request).await {
                    Ok(r) => r,
                    Err(e) => {
                        // H2: transport failure is transient. Keep the
                        // membership and let join_with_retry back off and
                        // re-discover the coordinator (rather than hammering
                        // the broker in a tight loop or clearing member state).
                        warn!(
                            "JoinGroup request failed: {e:?}, will retry with membership preserved"
                        );
                        self.handle_group_failure(&e);
                        return;
                    }
                };

            if response.error_code == 0 {
                // The JoinGroup response announces the member identity and
                // generation for this attempt. Commit them before SyncGroup so
                // a transient SyncGroup failure preserves the announced
                // member_id/generation (H2); `previous_assignment` is only
                // replaced by a new assignment from the orchestrator.
                self.membership.member_id = response.member_id.clone();
                self.membership.generation_id = response.generation_id;
                self.membership.leader = response.leader.clone();
                self.membership.protocol_name = response.protocol_name.clone();

                // SyncGroup
                match self.do_sync(&group_id, &response).await {
                    Ok(partitions) => {
                        if let Some(coord) = self.coordinator
                            && self
                                .event_tx
                                .send(GroupEvent::AssignmentChanged {
                                    partitions,
                                    coordinator: coord,
                                    member_id: self.membership.member_id.clone(),
                                    generation_id: self.membership.generation_id,
                                })
                                .is_err()
                        {
                            debug!("Orchestrator dropped, shutting down GroupCoordinator");
                            self.reset_state();
                            return;
                        }
                        debug!(
                            "Joined group, member_id={}, generation_id={}",
                            self.membership.member_id, self.membership.generation_id
                        );
                        self.state = GroupState::Stable;
                        self.heartbeat_failures = 0;
                        return;
                    }
                    Err(e) => {
                        // H2: classify the SyncGroup failure. REBALANCE_IN_PROGRESS
                        // / coordinator / transport errors keep the member id and
                        // previous assignment and rejoin; only identity errors or
                        // non-retryable codes reset the membership.
                        warn!("SyncGroup failed: {e:?}, rejoin decision follows failure policy");
                        self.handle_group_failure(&e);
                        return;
                    }
                }
            }

            if response.error_code == KafkaErrorCode::MEMBER_ID_REQUIRED.code() {
                if response.member_id.is_empty() || response.member_id == retry_member_id {
                    warn!("MEMBER_ID_REQUIRED with no new member_id");
                    self.reset_state();
                    return;
                }
                warn!(
                    "MEMBER_ID_REQUIRED, retrying with member_id={}",
                    response.member_id
                );
                retry_member_id = response.member_id.clone();
                // The coordinator issued a fresh member identity: there is no
                // established generation for it yet (Java sets NO_GENERATION
                // and keeps the new member id). The previous assignment stays
                // as a sticky hint.
                self.membership.member_id = response.member_id.clone();
                self.membership.generation_id = NO_GENERATION;
                self.membership.leader.clear();
                self.membership.protocol_name = None;
                // Yield to avoid hammering the broker with back-to-back requests.
                tokio::task::yield_now().await;
                continue;
            }

            // Non-zero JoinGroup error (MEMBER_ID_REQUIRED handled above):
            // apply the same transient/member-identity classification as a
            // SyncGroup failure.
            let error = KafkaError::GroupError {
                group_id: group_id.clone(),
                error: KafkaErrorCode::from_i16(response.error_code),
            };
            warn!(
                "JoinGroup error code={} ({error}), rejoin decision follows failure policy",
                response.error_code
            );
            self.handle_group_failure(&error);
            return;
        }

        warn!("JoinGroup retry exhausted");
        self.reset_state();
    }

    async fn do_sync(
        &self,
        group_id: &str,
        join_response: &JoinGroupResponse,
    ) -> Result<HashMap<String, Vec<i32>>> {
        // Semantic group error instead of a generic NoCoordinator: the targeted
        // group is known and COORDINATOR_NOT_AVAILABLE is the broker-level
        // condition.
        let coord = self.coordinator.ok_or_else(|| KafkaError::GroupError {
            group_id: group_id.to_string(),
            error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
        })?;

        let all_assignments = compute_all_assignments(
            &self.subscribed_topics,
            join_response,
            &self.cluster,
            self.config.partition_assignment_strategy,
        )
        .await?;

        let sync_assignments: Vec<SyncGroupRequestAssignment> = join_response
            .members
            .iter()
            .map(|m| {
                // Every SyncGroup assignment is standard `i16 version` +
                // ConsumerProtocolAssignment (v0; v1 if user_data is present).
                // A member with no computed partitions still receives a valid
                // empty assignment rather than zero bytes.
                let assignment = all_assignments
                    .get(&m.member_id)
                    .cloned()
                    .unwrap_or_default();
                let assignment_bytes = encode_assignment(&assignment)?;
                Ok(SyncGroupRequestAssignment {
                    member_id: m.member_id.clone(),
                    assignment: assignment_bytes,
                })
            })
            .collect::<Result<_>>()?;

        let sync_request = SyncGroupRequest {
            group_id: group_id.to_string(),
            generation_id: self.membership.generation_id,
            member_id: self.membership.member_id.clone(),
            group_instance_id: None,
            protocol_type: Some("consumer".to_string()),
            protocol_name: self.membership.protocol_name.clone(),
            assignments: sync_assignments,
        };
        let sync_response: SyncGroupResponse =
            self.cluster.send_to_broker(coord, &sync_request).await?;

        if sync_response.error_code != 0 {
            // Broker-reported rejection: keep the original code and the
            // targeted group id in the broker-layer error.
            return Err(KafkaError::GroupError {
                group_id: group_id.to_string(),
                error: KafkaErrorCode::from_i16(sync_response.error_code),
            });
        }

        // Both leader and followers decode the version-prefixed assignment the
        // coordinator returned (v0/v1 from this client or Java peers).
        let assignment_result = decode_assignment(&sync_response.assignment)?;
        let mut partitions: HashMap<String, Vec<i32>> = HashMap::new();
        for tp in assignment_result.assigned_partitions {
            partitions
                .entry(tp.topic)
                .or_default()
                .extend(tp.partitions);
        }
        Ok(partitions)
    }

    // ------------------------------------------------------------------
    // Heartbeat
    // ------------------------------------------------------------------

    /// Returns `false` if the orchestrator receiver is gone (caller should shut down).
    async fn handle_heartbeat_tick(&mut self) -> bool {
        let Some(group_id) = self.config.group_id.clone() else {
            return true;
        };

        // Re-discover the coordinator if a previous failure invalidated the
        // cached address (H1). The lookup goes through the same transient/fatal
        // policy as a failed heartbeat, so an unreachable coordinator is
        // reported instead of being silently retried forever.
        let coord = match self.coordinator {
            Some(addr) => addr,
            None => match find_coordinator_raw(&self.cluster, &group_id).await {
                Ok(addr) => {
                    self.coordinator = Some(addr);
                    // Keep the orchestrator's cached address in sync: the
                    // membership stays stable, so no AssignmentChanged event is
                    // sent.
                    if self
                        .event_tx
                        .send(GroupEvent::CoordinatorChanged(addr))
                        .is_err()
                    {
                        debug!("Orchestrator dropped, shutting down GroupCoordinator");
                        return false;
                    }
                    addr
                }
                Err(e) => {
                    warn!("Heartbeat coordinator lookup failed: {e:?}, will retry");
                    return self.handle_heartbeat_failure(&e);
                }
            },
        };

        let request = HeartbeatRequest {
            group_id: group_id.to_string(),
            generation_id: self.membership.generation_id,
            member_id: self.membership.member_id.clone(),
            group_instance_id: None,
        };
        let response: Result<crate::protocol::HeartbeatResponse> =
            self.cluster.send_to_broker(coord, &request).await;
        match response {
            Ok(r) => match map_heartbeat_error(
                &group_id,
                r.error_code,
                self.membership.generation_id,
                &self.membership.member_id,
            ) {
                Ok(()) => {
                    self.heartbeat_failures = 0;
                }
                Err(e) => {
                    debug!("Heartbeat rejected: {e}");
                    return self.handle_heartbeat_failure(&e);
                }
            },
            Err(e) => {
                warn!("Heartbeat request failed: {e}");
                return self.handle_heartbeat_failure(&e);
            }
        }
        true
    }

    /// Apply the H1 heartbeat failure policy: keep the membership and rejoin,
    /// retry on the next tick, or report a fatal error and reset.
    ///
    /// Returns `false` if the orchestrator receiver is gone (caller should shut
    /// down).
    fn handle_heartbeat_failure(&mut self, error: &KafkaError) -> bool {
        match decide_heartbeat_failure(error, self.heartbeat_failures) {
            HeartbeatDecision::Rejoin {
                invalidate_coordinator,
            } => {
                if invalidate_coordinator {
                    self.coordinator = None;
                }
                self.heartbeat_failures = 0;
                // Keep member_id/generation/previous_assignment: a rebalance or
                // coordinator migration is a rejoin, not a new member. Clearing
                // the member id here would leave a ghost member behind until
                // the session times out.
                self.state = GroupState::Idle;
                debug!("Heartbeat failure requires rejoin: {error}; notifying orchestrator");
                if self.event_tx.send(GroupEvent::RebalanceRequired).is_err() {
                    debug!("Orchestrator dropped, shutting down GroupCoordinator");
                    return false;
                }
                true
            }
            HeartbeatDecision::Retry {
                invalidate_coordinator,
                consecutive_failures,
            } => {
                if invalidate_coordinator {
                    self.coordinator = None;
                }
                self.heartbeat_failures = consecutive_failures;
                debug!(
                    "Heartbeat transient failure ({consecutive_failures}/{HEARTBEAT_FAILURE_THRESHOLD}): {error}; will retry on the next tick"
                );
                true
            }
            HeartbeatDecision::Fatal => {
                self.heartbeat_failures = 0;
                if self
                    .event_tx
                    .send(GroupEvent::FatalError(error.clone()))
                    .is_err()
                {
                    debug!("Orchestrator dropped, shutting down GroupCoordinator");
                    return false;
                }
                self.reset_state();
                true
            }
        }
    }

    fn reset_state(&mut self) {
        self.membership.reset_all();
        self.coordinator = None;
        self.state = GroupState::Idle;
        self.heartbeat_failures = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_names_match_kafka_assignors() {
        assert_eq!(protocol_name(PartitionAssignmentStrategy::Range), "range");
        assert_eq!(
            protocol_name(PartitionAssignmentStrategy::RoundRobin),
            "roundrobin"
        );
        assert_eq!(protocol_name(PartitionAssignmentStrategy::Sticky), "sticky");
    }

    // ------------------------------------------------------------------
    // L1: new member generation
    // ------------------------------------------------------------------

    #[test]
    fn fresh_membership_starts_with_no_generation() {
        let membership = Membership::default();
        assert_eq!(
            membership.generation_id, -1,
            "a new member sends NO_GENERATION (-1) in its first JoinGroup metadata"
        );
        assert_eq!(membership.generation_id, NO_GENERATION);
        assert!(membership.member_id.is_empty());
        assert!(membership.previous_assignment.is_empty());
    }

    // ------------------------------------------------------------------
    // H2: join/sync/find failure classification and state retention
    // ------------------------------------------------------------------

    fn populated_membership() -> Membership {
        Membership {
            member_id: "member-1".to_string(),
            generation_id: 7,
            leader: "leader-1".to_string(),
            protocol_name: Some("sticky".to_string()),
            previous_assignment: HashMap::from([("t".to_string(), vec![0, 1])]),
        }
    }

    #[test]
    fn transient_join_sync_errors_preserve_membership() {
        let cases = [
            (
                KafkaError::GroupError {
                    group_id: "g".to_string(),
                    error: KafkaErrorCode::NOT_COORDINATOR,
                },
                true,
            ),
            (
                KafkaError::GroupError {
                    group_id: "g".to_string(),
                    error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                },
                true,
            ),
            (
                KafkaError::GroupError {
                    group_id: "g".to_string(),
                    error: KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS,
                },
                false,
            ),
            (
                KafkaError::GroupError {
                    group_id: "g".to_string(),
                    error: KafkaErrorCode::REBALANCE_IN_PROGRESS,
                },
                false,
            ),
            (
                KafkaError::GroupError {
                    group_id: "g".to_string(),
                    error: KafkaErrorCode::from_i16(-1),
                },
                false,
            ),
            (KafkaError::RebalanceRequired, false),
            (KafkaError::ConnectionClosed, true),
            (KafkaError::RequestTimeout, true),
            (KafkaError::NoCoordinator, true),
        ];
        let original = populated_membership();
        for (error, invalidate_coordinator) in cases {
            let action = classify_group_failure(&error);
            assert_eq!(
                action,
                MembershipFailureAction::Retry {
                    invalidate_coordinator
                },
                "unexpected classification for {error:?}"
            );
            let mut membership = original.clone();
            membership.apply(action);
            assert_eq!(
                membership, original,
                "transient failure {error:?} must preserve member_id/generation/previous_assignment"
            );
        }
    }

    #[test]
    fn central_retry_policy_marks_membership_errors_non_retryable() {
        // The join/sync state machine relies on the central policy for
        // retryable codes, but membership-identity errors are explicitly NOT
        // retryable there and must be routed to the reset actions instead of a
        // plain retry (H2).
        assert!(!KafkaError::broker_code_is_retryable(
            KafkaErrorCode::UNKNOWN_MEMBER_ID
        ));
        assert!(!KafkaError::broker_code_is_retryable(
            KafkaErrorCode::ILLEGAL_GENERATION
        ));
        assert!(!KafkaError::broker_code_is_retryable(
            KafkaErrorCode::MEMBER_ID_REQUIRED
        ));
        assert_eq!(
            classify_group_failure(&KafkaError::UnknownMemberId("m".to_string())),
            MembershipFailureAction::ResetMember
        );
        assert_eq!(
            classify_group_failure(&KafkaError::IllegalGeneration(1)),
            MembershipFailureAction::ResetGeneration
        );

        // Transient coordinator/group codes are retryable under the same
        // central policy.
        for code in [
            KafkaErrorCode::NOT_COORDINATOR,
            KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
            KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS,
            KafkaErrorCode::REBALANCE_IN_PROGRESS,
            KafkaErrorCode::from_i16(-1),
        ] {
            assert!(
                KafkaError::broker_code_is_retryable(code),
                "{code:?} must be centrally retryable"
            );
            assert!(matches!(
                classify_group_failure(&KafkaError::GroupError {
                    group_id: "g".to_string(),
                    error: code
                }),
                MembershipFailureAction::Retry { .. }
            ));
        }
    }

    #[test]
    fn membership_identity_errors_reset_according_to_java_semantics() {
        let original = populated_membership();

        // ILLEGAL_GENERATION: generation resets to NO_GENERATION, member id and
        // previous assignment are preserved.
        let action = classify_group_failure(&KafkaError::IllegalGeneration(7));
        assert_eq!(action, MembershipFailureAction::ResetGeneration);
        let mut membership = original.clone();
        membership.apply(action);
        assert_eq!(membership.member_id, "member-1");
        assert_eq!(membership.generation_id, NO_GENERATION);
        assert_eq!(
            membership.previous_assignment, original.previous_assignment,
            "previous assignment is retained as a sticky hint"
        );
        assert!(membership.leader.is_empty());
        assert_eq!(membership.protocol_name, None);

        // UNKNOWN_MEMBER_ID: member id and generation clear; previous
        // assignment is kept only as a sticky hint (sticky never drops or
        // duplicates partitions, and generation -1 loses conflicts to
        // established members).
        for error in [
            KafkaError::UnknownMemberId("member-1".to_string()),
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::UNKNOWN_MEMBER_ID,
            },
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::MEMBER_ID_REQUIRED,
            },
        ] {
            let action = classify_group_failure(&error);
            assert_eq!(
                action,
                MembershipFailureAction::ResetMember,
                "unexpected classification for {error:?}"
            );
            let mut membership = original.clone();
            membership.apply(action);
            assert!(membership.member_id.is_empty());
            assert_eq!(membership.generation_id, NO_GENERATION);
            assert_eq!(membership.previous_assignment, original.previous_assignment);
        }
    }

    #[test]
    fn non_retryable_group_errors_reset_all_membership() {
        for error in [
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
            },
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::INCONSISTENT_GROUP_PROTOCOL,
            },
            KafkaError::InvalidConfiguration("bad".to_string()),
        ] {
            let action = classify_group_failure(&error);
            assert_eq!(
                action,
                MembershipFailureAction::Fatal,
                "unexpected classification for {error:?}"
            );
            let mut membership = populated_membership();
            membership.apply(action);
            assert_eq!(membership, Membership::default());
        }
    }

    // ------------------------------------------------------------------
    // H1: heartbeat failure decisions
    // ------------------------------------------------------------------

    #[test]
    fn heartbeat_rebalance_in_progress_keeps_coordinator_and_rejoins() {
        assert_eq!(
            decide_heartbeat_failure(&KafkaError::RebalanceRequired, 0),
            HeartbeatDecision::Rejoin {
                invalidate_coordinator: false
            }
        );
    }

    #[test]
    fn heartbeat_coordinator_errors_invalidate_coordinator_and_rejoin_immediately() {
        for code in [
            KafkaErrorCode::NOT_COORDINATOR,
            KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
            KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS,
        ] {
            let error = KafkaError::GroupError {
                group_id: "g".to_string(),
                error: code,
            };
            assert_eq!(
                decide_heartbeat_failure(&error, 0),
                HeartbeatDecision::Rejoin {
                    invalidate_coordinator: true
                },
                "{code:?} must invalidate the cached coordinator and trigger a rejoin"
            );
        }
    }

    #[test]
    fn heartbeat_transport_and_retryable_errors_retry_then_rejoin_at_threshold() {
        // First transport failure: keep the membership, invalidate the cached
        // coordinator, retry on the next tick (no busy loop / rebalance storm).
        assert_eq!(
            decide_heartbeat_failure(&KafkaError::ConnectionClosed, 0),
            HeartbeatDecision::Retry {
                invalidate_coordinator: true,
                consecutive_failures: 1,
            }
        );
        // Second consecutive transport failure reaches the threshold and asks
        // the orchestrator to rejoin instead of retrying silently forever.
        assert_eq!(
            decide_heartbeat_failure(&KafkaError::ConnectionClosed, 1),
            HeartbeatDecision::Rejoin {
                invalidate_coordinator: true
            }
        );

        // Retryable broker errors (UNKNOWN_SERVER_ERROR etc.) keep the
        // coordinator for the first failure and rejoin at the threshold.
        let server_error = KafkaError::GroupError {
            group_id: "g".to_string(),
            error: KafkaErrorCode::from_i16(-1),
        };
        assert_eq!(
            decide_heartbeat_failure(&server_error, 0),
            HeartbeatDecision::Retry {
                invalidate_coordinator: false,
                consecutive_failures: 1,
            }
        );
        assert_eq!(
            decide_heartbeat_failure(&server_error, HEARTBEAT_FAILURE_THRESHOLD - 1),
            HeartbeatDecision::Rejoin {
                invalidate_coordinator: true
            }
        );
    }

    #[test]
    fn heartbeat_membership_and_non_retryable_errors_are_fatal() {
        for error in [
            KafkaError::IllegalGeneration(3),
            KafkaError::UnknownMemberId("m".to_string()),
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
            },
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::ILLEGAL_GENERATION,
            },
            KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::UNKNOWN_MEMBER_ID,
            },
            KafkaError::InvalidConfiguration("bad".to_string()),
        ] {
            assert_eq!(
                decide_heartbeat_failure(&error, 0),
                HeartbeatDecision::Fatal,
                "unexpected heartbeat decision for {error:?}"
            );
        }
    }

    #[test]
    fn heartbeat_failure_threshold_is_at_least_two() {
        // A single transient failure must not force a rebalance; otherwise
        // every network blip would churn the group.
        let request_timeout = KafkaError::GroupError {
            group_id: "g".to_string(),
            error: KafkaErrorCode::REQUEST_TIMED_OUT,
        };
        assert_eq!(
            decide_heartbeat_failure(&request_timeout, 0),
            HeartbeatDecision::Retry {
                invalidate_coordinator: false,
                consecutive_failures: 1,
            }
        );
        assert_eq!(
            HEARTBEAT_FAILURE_THRESHOLD, 2,
            "the first transient failure must retry, the second reports"
        );
    }
}
