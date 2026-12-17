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

        let mut topic_ids = Vec::with_capacity(payload.len());
        for topic in payload.keys() {
            let topic_id = cluster
                .metadata()
                .get_topic(topic)
                .await
                .map(|t| t.topic_id)
                .unwrap_or_else(uuid::Uuid::nil);
            topic_ids.push(topic_id);
        }

        let topics: Vec<OffsetCommitRequestTopic> = payload
            .iter()
            .zip(topic_ids)
            .map(|((name, partitions), topic_id)| OffsetCommitRequestTopic {
                name: name.clone(),
                topic_id,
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

        let request = OffsetCommitRequest {
            group_id: group_id.to_string(),
            generation_id_or_member_epoch: self.generation_id,
            member_id: self.member_id.clone(),
            group_instance_id: None,
            retention_time_ms: -1,
            topics,
        };

        let max_attempts = config.retries.max(1) as u32;
        let mut backoff = config.retry_backoff;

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

            let response: Result<crate::protocol::OffsetCommitResponse> =
                cluster.send_to_broker(coord, &request).await;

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
}
