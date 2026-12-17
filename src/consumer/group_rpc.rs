//! Group-mode RPC glue: offset commit, heartbeat and LeaveGroup.
//!
//! The join/sync state machine and the background heartbeat loop live in
//! [`super::group_coordinator`]; this module only holds the cached group session
//! (coordinator address, member id, generation) and the group RPCs the
//! orchestrator issues directly (commits, manual heartbeats, leave).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::consumer::assignor::NO_GENERATION;
use crate::consumer::config::ConsumerConfig;
use crate::consumer::group_coordinator::GroupCommand;
use crate::consumer::util::{find_coordinator_raw, map_heartbeat_error};
use crate::error::{KafkaError, Result};
use crate::protocol::{
    HeartbeatRequest, LeaveGroupRequest, OffsetCommitRequest, OffsetCommitRequestPartition,
    OffsetCommitRequestTopic,
};
use kafka_client_protocol::KafkaErrorCode;

/// Tracks whether the consumer currently wants to be a member of a group.
///
/// The distinction matters for automatic recovery: only an active subscription
/// may trigger an automatic rejoin after a fatal group error. An explicit
/// `leave()` / `unsubscribe()`, or a `subscribe()` that timed out and was
/// reported to the caller as failed, clears the intent, so a later coordinator
/// event must not silently rejoin the group.
#[derive(Debug, Default)]
pub(crate) struct JoinIntent {
    topics: Vec<String>,
}

impl JoinIntent {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record an explicit subscription.
    pub(crate) fn subscribe(&mut self, topics: Vec<String>) {
        self.topics = topics;
    }

    /// Record an explicit leave/unsubscribe (or a failed subscribe).
    pub(crate) fn leave(&mut self) {
        self.topics.clear();
    }

    /// Topics currently subscribed to.
    pub(crate) fn topics(&self) -> &[String] {
        &self.topics
    }

    /// Whether the consumer should automatically (re)join the group.
    pub(crate) fn should_rejoin(&self) -> bool {
        !self.topics.is_empty()
    }
}

/// Cached state of the consumer's group membership.
#[derive(Debug, Default)]
pub(crate) struct GroupSession {
    /// Cached coordinator address (updated from `GroupEvent`s).
    pub(crate) coordinator: Option<SocketAddr>,
    pub(crate) member_id: String,
    pub(crate) generation_id: i32,
    /// Whether the session currently holds an assignment.
    pub(crate) active: bool,
}

impl GroupSession {
    pub(crate) fn new() -> Self {
        Self {
            // No generation until the first AssignmentChanged event (L1:
            // Java's NO_GENERATION, not 0).
            generation_id: NO_GENERATION,
            ..Self::default()
        }
    }

    /// Forget the local view of the group session.
    pub(crate) fn clear(&mut self) {
        self.coordinator = None;
        self.member_id.clear();
        self.generation_id = NO_GENERATION;
        self.active = false;
    }

    /// Update the cached coordinator and keep the coordinator actor in sync
    /// (H1): when the commit path re-discovers a different coordinator, the
    /// background heartbeat must stop talking to the stale broker.
    fn set_coordinator(
        &mut self,
        coordinator: SocketAddr,
        coordinator_tx: Option<&mpsc::UnboundedSender<GroupCommand>>,
    ) {
        if self.coordinator == Some(coordinator) {
            return;
        }
        self.coordinator = Some(coordinator);
        if let Some(tx) = coordinator_tx {
            let _ = tx.send(GroupCommand::CoordinatorChanged(coordinator));
        }
    }

    /// Commit the given delivered positions (topic → [(partition, offset)]).
    ///
    /// Retries retriable broker errors and coordinator re-discovery with the
    /// configured retry/backoff settings.
    ///
    /// A stale topic id (`UNKNOWN_TOPIC_ID` / `INCONSISTENT_TOPIC_ID`, reported
    /// per partition when the topic was deleted and recreated under the same
    /// name) refreshes metadata, rebuilds the OffsetCommit request with the
    /// recreated topic's new id and resends, at most twice with a small backoff
    /// (independent of the normal retry budget). Offsets are stored per group /
    /// topic / partition: the payload is the consumer's current delivered
    /// position, so after a recreate that position is committed against the new
    /// topic id. If the topic is still missing or stale after the bounded
    /// refreshes, the original broker error code is returned as
    /// [`KafkaError::OffsetCommitError`].
    ///
    /// `coordinator_tx` shares a re-discovered coordinator address with the
    /// coordinator actor so the background heartbeat does not keep using a
    /// stale broker (H1).
    pub(crate) async fn commit(
        &mut self,
        cluster: &Arc<ClusterClient>,
        config: &ConsumerConfig,
        payload: &HashMap<String, Vec<(i32, i64)>>,
        coordinator_tx: Option<&mpsc::UnboundedSender<GroupCommand>>,
    ) -> Result<()> {
        let Some(group_id) = config.group_id.as_deref() else {
            return Ok(());
        };
        if payload.is_empty() {
            return Ok(());
        }

        // OffsetCommit v10+ addresses topics by topic id, so the request is
        // rebuilt from the current metadata cache for every attempt. A topic
        // deleted and recreated under the same name gets a new id, which the
        // stale-topic handling below picks up after refreshing metadata.
        let mut request = build_offset_commit_request(
            cluster,
            group_id,
            self.generation_id,
            &self.member_id,
            payload,
        )
        .await;

        let max_attempts = config.retries.max(1) as u32;
        let mut backoff = config.retry_backoff;
        // Stale-topic-id commits: each one refreshes metadata, rebuilds the
        // request with the current topic ids and resends after a small backoff.
        // Bounded separately from the normal retry budget so a permanently
        // missing/stale topic surfaces the original broker error instead of
        // looping, while a recreated topic self-heals even with `retries = 1`.
        const MAX_STALE_TOPIC_REFRESHES: u32 = 2;
        const STALE_TOPIC_RETRY_BACKOFF: Duration = Duration::from_millis(150);
        let mut stale_topic_refreshes: u32 = 0;

        for attempt in 0..max_attempts {
            let coord = match self.coordinator {
                Some(addr) => addr,
                None => match find_coordinator_raw(cluster, group_id).await {
                    Ok(addr) => {
                        self.set_coordinator(addr, coordinator_tx);
                        addr
                    }
                    // Coordinator lookup is retried only for retryable
                    // failures (central classification); a terminal cause
                    // (authorization, configuration) fails fast.
                    Err(e) if e.is_retryable() && attempt + 1 < max_attempts => {
                        tokio::time::sleep(backoff).await;
                        backoff = backoff.mul_f32(2.0);
                        continue;
                    }
                    Err(e) => return Err(e),
                },
            };

            // Stale-topic-id responses are handled inside this attempt: each
            // one refreshes metadata, rebuilds the request with fresh topic ids
            // and resends after a small backoff. The normal attempt/retry
            // budget and all other error handling below are unchanged; when the
            // stale refresh budget is exhausted the original response falls
            // through to the regular handler, which preserves its error code.
            let response: Result<crate::protocol::OffsetCommitResponse> = loop {
                let response: Result<crate::protocol::OffsetCommitResponse> =
                    cluster.send_to_broker(coord, &request).await;
                let Some(code) = response.as_ref().ok().and_then(commit_stale_topic_error) else {
                    break response;
                };
                if stale_topic_refreshes >= MAX_STALE_TOPIC_REFRESHES {
                    break response;
                }
                stale_topic_refreshes += 1;
                debug!(
                    "Commit got stale-topic error {code} for group '{group_id}' (refresh {}/{}); backing off, refreshing metadata and rebuilding the request with fresh topic ids",
                    stale_topic_refreshes, MAX_STALE_TOPIC_REFRESHES
                );
                tokio::time::sleep(STALE_TOPIC_RETRY_BACKOFF).await;
                if let Err(error) = cluster.refresh_metadata().await {
                    debug!(
                        "Metadata refresh after commit stale-topic error {code} for group '{group_id}' failed: {error}"
                    );
                }
                request = build_offset_commit_request(
                    cluster,
                    group_id,
                    self.generation_id,
                    &self.member_id,
                    payload,
                )
                .await;
            };

            match response {
                Ok(resp) => {
                    // Retryable partition codes come from the central
                    // broker-code policy. Coordinator-movement codes
                    // (NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE,
                    // COORDINATOR_LOAD_IN_PROGRESS) additionally refresh the
                    // cached coordinator address before the retry
                    // (context-specific supplement) and sync it with the
                    // coordinator actor.
                    let mut first_error: Option<KafkaErrorCode> = None;
                    let mut has_retriable_error = false;
                    let mut needs_coordinator_refresh = false;
                    for topic in &resp.topics {
                        for partition in &topic.partitions {
                            if partition.error_code == 0 {
                                continue;
                            }
                            let code = KafkaErrorCode::from_i16(partition.error_code);
                            if first_error.is_none() {
                                first_error = Some(code);
                            }
                            if KafkaError::broker_code_is_retryable(code) {
                                has_retriable_error = true;
                                if matches!(
                                    code,
                                    KafkaErrorCode::NOT_COORDINATOR
                                        | KafkaErrorCode::COORDINATOR_NOT_AVAILABLE
                                        | KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS
                                ) {
                                    needs_coordinator_refresh = true;
                                }
                            }
                        }
                    }

                    if needs_coordinator_refresh {
                        match find_coordinator_raw(cluster, group_id).await {
                            Ok(addr) => self.set_coordinator(addr, coordinator_tx),
                            Err(e) => {
                                debug!(
                                    "Coordinator refresh after commit coordinator error failed: {e}"
                                );
                            }
                        }
                    }

                    if has_retriable_error && attempt + 1 < max_attempts {
                        debug!(
                            "Commit got retriable error (attempt {}/{}), retrying...",
                            attempt + 1,
                            max_attempts
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = backoff.mul_f32(2.0);
                        continue;
                    }

                    if let Some(code) = first_error {
                        return Err(KafkaError::OffsetCommitError(code));
                    }
                    return Ok(());
                }
                // Offset commits are value-idempotent, so any retryable
                // transport/protocol failure (central classification: I/O,
                // closed connection, timeout, correlation/framing corruption,
                // ...) is retried within the attempt bound.
                Err(e) if e.is_retryable() && attempt + 1 < max_attempts => {
                    debug!(
                        "Commit failed with retryable error (attempt {}/{}): {}; retrying...",
                        attempt + 1,
                        max_attempts,
                        e
                    );
                    match find_coordinator_raw(cluster, group_id).await {
                        Ok(addr) => self.set_coordinator(addr, coordinator_tx),
                        Err(lookup_error) => {
                            debug!(
                                "Coordinator lookup after commit transport failure failed: {lookup_error}"
                            );
                        }
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.mul_f32(2.0);
                }
                Err(e) => return Err(e),
            }
        }
        // Unreachable in practice (the last attempt returns above), but keep a
        // semantic group error instead of a generic NoCoordinator: the group
        // id is known and the coordinator is unavailable.
        Err(KafkaError::GroupError {
            group_id: group_id.to_string(),
            error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
        })
    }

    /// Send a LeaveGroup request (no-op when the member id or coordinator is
    /// unknown).
    pub(crate) async fn leave(
        &mut self,
        cluster: &Arc<ClusterClient>,
        group_id: &str,
    ) -> Result<()> {
        if self.member_id.is_empty() {
            return Ok(());
        }
        let Some(coord) = self.coordinator else {
            return Ok(());
        };
        let request = LeaveGroupRequest {
            group_id: group_id.to_string(),
            member_id: self.member_id.clone(),
            members: vec![crate::protocol::leave_group_request::MemberIdentity {
                member_id: self.member_id.clone(),
                group_instance_id: None,
                reason: None,
            }],
        };
        let response: crate::protocol::LeaveGroupResponse =
            cluster.send_to_broker(coord, &request).await?;
        if response.error_code != 0 {
            warn!(
                "LeaveGroup failed: {}",
                KafkaErrorCode::from_i16(response.error_code)
            );
            return Err(KafkaError::GroupError {
                group_id: group_id.to_string(),
                error: KafkaErrorCode::from_i16(response.error_code),
            });
        }
        Ok(())
    }

    /// Send a manual heartbeat (also used by `GroupHandle::heartbeat`).
    pub(crate) async fn heartbeat(
        &self,
        cluster: &Arc<ClusterClient>,
        group_id: &str,
    ) -> Result<()> {
        if self.member_id.is_empty() {
            return Ok(());
        }
        // Fallback: find the coordinator fresh if it is not cached.
        let coord = match self.coordinator {
            Some(addr) => addr,
            None => find_coordinator_raw(cluster, group_id).await?,
        };
        let request = HeartbeatRequest {
            group_id: group_id.to_string(),
            generation_id: self.generation_id,
            member_id: self.member_id.clone(),
            group_instance_id: None,
        };
        let response: crate::protocol::HeartbeatResponse =
            cluster.send_to_broker(coord, &request).await?;
        map_heartbeat_error(
            group_id,
            response.error_code,
            self.generation_id,
            &self.member_id,
        )
    }
}

/// Build an OffsetCommit request for `payload` using `topic_ids` as the
/// topic-name → topic-id mapping.
///
/// Pure (no metadata/network access) so the rebuilt-request shape can be unit
/// tested; [`build_offset_commit_request`] resolves the ids from the current
/// metadata cache and passes them in.
fn offset_commit_request_with_ids(
    group_id: &str,
    generation_id: i32,
    member_id: &str,
    payload: &HashMap<String, Vec<(i32, i64)>>,
    topic_ids: &HashMap<String, uuid::Uuid>,
) -> OffsetCommitRequest {
    let topics: Vec<OffsetCommitRequestTopic> = payload
        .iter()
        .map(|(name, partitions)| OffsetCommitRequestTopic {
            name: name.clone(),
            topic_id: topic_ids.get(name).copied().unwrap_or_else(uuid::Uuid::nil),
            partitions: partitions
                .iter()
                .map(
                    |(partition_index, committed_offset)| OffsetCommitRequestPartition {
                        partition_index: *partition_index,
                        committed_offset: *committed_offset,
                        committed_leader_epoch: -1,
                        committed_metadata: None,
                    },
                )
                .collect(),
        })
        .collect();

    OffsetCommitRequest {
        group_id: group_id.to_string(),
        generation_id_or_member_epoch: generation_id,
        member_id: member_id.to_string(),
        group_instance_id: None,
        retention_time_ms: -1,
        topics,
    }
}

/// Build an OffsetCommit request from the topic ids currently cached in
/// metadata.
///
/// Called before the first attempt and again after each stale-topic metadata
/// refresh, so the retried request carries the recreated topic's new id. A
/// topic missing from metadata keeps the id fallback (nil UUID); the broker
/// then reports the missing/stale topic and the original error code is
/// preserved.
async fn build_offset_commit_request(
    cluster: &Arc<ClusterClient>,
    group_id: &str,
    generation_id: i32,
    member_id: &str,
    payload: &HashMap<String, Vec<(i32, i64)>>,
) -> OffsetCommitRequest {
    let mut topic_ids = HashMap::with_capacity(payload.len());
    for topic in payload.keys() {
        let topic_id = cluster
            .metadata()
            .get_topic(topic)
            .await
            .map(|t| t.topic_id)
            .unwrap_or_else(uuid::Uuid::nil);
        topic_ids.insert(topic.clone(), topic_id);
    }
    offset_commit_request_with_ids(group_id, generation_id, member_id, payload, &topic_ids)
}

/// Stale-topic-id codes on an OffsetCommit response that justify refreshing
/// metadata and rebuilding the request with fresh topic ids.
///
/// OffsetCommitResponse v10+ identifies topics by topic id (the name is empty),
/// and reports errors per partition; `UNKNOWN_TOPIC_ID` /
/// `INCONSISTENT_TOPIC_ID` mean the request carried the old id of a topic that
/// was deleted and recreated under the same name.
fn commit_stale_topic_error(
    response: &crate::protocol::OffsetCommitResponse,
) -> Option<KafkaErrorCode> {
    for topic in &response.topics {
        for partition in &topic.partitions {
            let code = KafkaErrorCode::from_i16(partition.error_code);
            if matches!(
                code,
                KafkaErrorCode::UNKNOWN_TOPIC_ID | KafkaErrorCode::INCONSISTENT_TOPIC_ID
            ) {
                return Some(code);
            }
        }
    }
    None
}

/// Default duration to wait for a group RPC on the close path before giving up.
pub(crate) const CLOSE_RPC_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_allows_automatic_rejoin() {
        let mut intent = JoinIntent::new();
        assert!(!intent.should_rejoin());
        intent.subscribe(vec!["t".to_string()]);
        assert!(intent.should_rejoin());
        assert_eq!(intent.topics(), ["t".to_string()]);
    }

    #[test]
    fn leave_and_unsubscribe_disable_automatic_rejoin() {
        let mut intent = JoinIntent::new();
        intent.subscribe(vec!["t".to_string()]);
        // Explicit leave: a later FatalError/Rebalance event must not rejoin.
        intent.leave();
        assert!(!intent.should_rejoin());
        assert!(intent.topics().is_empty());

        // Re-subscribing re-enables joining.
        intent.subscribe(vec!["t2".to_string()]);
        assert!(intent.should_rejoin());
        assert_eq!(intent.topics(), ["t2".to_string()]);
    }

    #[test]
    fn failed_or_empty_subscribe_does_not_rejoin() {
        let mut intent = JoinIntent::new();
        // A subscribe() that timed out clears the intent before the caller
        // sees the error.
        intent.subscribe(vec!["t".to_string()]);
        intent.leave();
        assert!(!intent.should_rejoin());

        // Subscribing to nothing is not an active subscription.
        intent.subscribe(Vec::new());
        assert!(!intent.should_rejoin());
    }

    #[test]
    fn fresh_group_session_has_no_generation() {
        let mut session = GroupSession::new();
        assert_eq!(
            session.generation_id, NO_GENERATION,
            "no generation before the first AssignmentChanged event"
        );
        session.generation_id = 7;
        session.member_id = "m".to_string();
        session.active = true;
        session.clear();
        assert_eq!(session.generation_id, NO_GENERATION);
        assert!(session.member_id.is_empty());
        assert!(!session.active);
    }

    #[test]
    fn coordinator_refresh_is_shared_with_the_coordinator_actor() {
        let mut session = GroupSession::new();
        assert_eq!(session.coordinator, None);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let first: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        let second: SocketAddr = "127.0.0.1:9093".parse().unwrap();

        // Re-discovering a different coordinator updates the session and sends
        // the new address to the coordinator actor (H1).
        session.set_coordinator(first, Some(&tx));
        assert_eq!(session.coordinator, Some(first));
        assert!(matches!(
            rx.try_recv(),
            Ok(GroupCommand::CoordinatorChanged(addr)) if addr == first
        ));

        // Re-discovering the same address does not spam the actor.
        session.set_coordinator(first, Some(&tx));
        assert!(rx.try_recv().is_err());

        // A later move is shared again.
        session.set_coordinator(second, Some(&tx));
        assert_eq!(session.coordinator, Some(second));
        assert!(matches!(
            rx.try_recv(),
            Ok(GroupCommand::CoordinatorChanged(addr)) if addr == second
        ));

        // Without an actor channel the session still updates (direct unit use).
        let third: SocketAddr = "127.0.0.1:9094".parse().unwrap();
        session.set_coordinator(third, None);
        assert_eq!(session.coordinator, Some(third));
    }

    #[test]
    fn commit_stale_topic_errors_are_detected_with_empty_topic_names() {
        use crate::protocol::{
            OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
        };

        // OffsetCommitResponse v10+ omits the name and reports errors per
        // partition: UNKNOWN_TOPIC_ID is the stale-topic-id signal.
        let unknown_topic_id = OffsetCommitResponse {
            topics: vec![OffsetCommitResponseTopic {
                name: String::new(),
                topic_id: uuid::Uuid::from_u128(0x01),
                partitions: vec![OffsetCommitResponsePartition {
                    partition_index: 0,
                    error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            commit_stale_topic_error(&unknown_topic_id),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );

        let inconsistent_topic_id = OffsetCommitResponse {
            topics: vec![OffsetCommitResponseTopic {
                name: String::new(),
                topic_id: uuid::Uuid::from_u128(0x02),
                partitions: vec![OffsetCommitResponsePartition {
                    partition_index: 1,
                    error_code: KafkaErrorCode::INCONSISTENT_TOPIC_ID.code(),
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            commit_stale_topic_error(&inconsistent_topic_id),
            Some(KafkaErrorCode::INCONSISTENT_TOPIC_ID)
        );

        // A stale error on a later topic/partition is still detected.
        let mixed = OffsetCommitResponse {
            topics: vec![
                OffsetCommitResponseTopic {
                    name: String::new(),
                    topic_id: uuid::Uuid::from_u128(0x03),
                    partitions: vec![OffsetCommitResponsePartition {
                        partition_index: 0,
                        error_code: 0,
                    }],
                },
                OffsetCommitResponseTopic {
                    name: String::new(),
                    topic_id: uuid::Uuid::from_u128(0x04),
                    partitions: vec![
                        OffsetCommitResponsePartition {
                            partition_index: 0,
                            error_code: KafkaErrorCode::NOT_COORDINATOR.code(),
                        },
                        OffsetCommitResponsePartition {
                            partition_index: 1,
                            error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                        },
                    ],
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            commit_stale_topic_error(&mixed),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );

        // Other errors keep their existing retry/pass-through handling and must
        // not trigger a metadata refresh + rebuilt request.
        for code in [
            KafkaErrorCode::NONE,
            KafkaErrorCode::NOT_COORDINATOR,
            KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
            KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS,
            KafkaErrorCode::UNSTABLE_OFFSET_COMMIT,
            KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
            KafkaErrorCode::INVALID_TOPIC_EXCEPTION,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            KafkaErrorCode::REQUEST_TIMED_OUT,
        ] {
            let response = OffsetCommitResponse {
                topics: vec![OffsetCommitResponseTopic {
                    name: String::new(),
                    topic_id: uuid::Uuid::from_u128(0x05),
                    partitions: vec![OffsetCommitResponsePartition {
                        partition_index: 0,
                        error_code: code.code(),
                    }],
                }],
                ..Default::default()
            };
            assert_eq!(
                commit_stale_topic_error(&response),
                None,
                "{code} must use the existing commit error handling, not the stale-topic rebuild"
            );
        }
    }

    #[test]
    fn rebuilt_offset_commit_request_carries_the_refreshed_topic_id() {
        let payload: HashMap<String, Vec<(i32, i64)>> = HashMap::from([
            ("orders".to_string(), vec![(0, 7), (1, 2)]),
            ("payments".to_string(), vec![(0, 3)]),
        ]);

        // First attempt: metadata still holds the old orders topic id.
        let old_ids = HashMap::from([
            ("orders".to_string(), uuid::Uuid::from_u128(0x01)),
            ("payments".to_string(), uuid::Uuid::from_u128(0x02)),
        ]);
        let stale = offset_commit_request_with_ids("g", 5, "member-1", &payload, &old_ids);
        assert_eq!(stale.group_id, "g");
        assert_eq!(stale.generation_id_or_member_epoch, 5);
        assert_eq!(stale.member_id, "member-1");
        let orders = stale
            .topics
            .iter()
            .find(|t| t.name == "orders")
            .expect("orders topic");
        assert_eq!(orders.topic_id, uuid::Uuid::from_u128(0x01));
        assert_eq!(orders.partitions.len(), 2);
        assert_eq!(orders.partitions[0].partition_index, 0);
        assert_eq!(orders.partitions[0].committed_offset, 7);
        assert_eq!(orders.partitions[1].partition_index, 1);
        assert_eq!(orders.partitions[1].committed_offset, 2);

        // After the metadata refresh the rebuilt request carries the recreated
        // topic's new id while keeping the same committed positions.
        let new_ids = HashMap::from([
            ("orders".to_string(), uuid::Uuid::from_u128(0x11)),
            ("payments".to_string(), uuid::Uuid::from_u128(0x02)),
        ]);
        let rebuilt = offset_commit_request_with_ids("g", 5, "member-1", &payload, &new_ids);
        let orders = rebuilt
            .topics
            .iter()
            .find(|t| t.name == "orders")
            .expect("orders topic");
        assert_eq!(
            orders.topic_id,
            uuid::Uuid::from_u128(0x11),
            "the rebuilt request must carry the refreshed topic id"
        );
        assert_eq!(orders.partitions[0].committed_offset, 7);
        assert_eq!(orders.partitions[1].committed_offset, 2);
        let payments = rebuilt
            .topics
            .iter()
            .find(|t| t.name == "payments")
            .expect("payments topic");
        assert_eq!(payments.topic_id, uuid::Uuid::from_u128(0x02));

        // A topic missing from the metadata map keeps the nil-UUID fallback so
        // the broker reports the missing/stale topic (the original error code is
        // then surfaced rather than a fabricated mapping).
        let partial_ids = HashMap::from([("orders".to_string(), uuid::Uuid::from_u128(0x11))]);
        let partial = offset_commit_request_with_ids("g", 5, "member-1", &payload, &partial_ids);
        let payments = partial
            .topics
            .iter()
            .find(|t| t.name == "payments")
            .expect("payments topic");
        assert!(payments.topic_id.is_nil());
    }
}
