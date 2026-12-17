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
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::consumer::config::ConsumerConfig;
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
        Self::default()
    }

    /// Forget the local view of the group session.
    pub(crate) fn clear(&mut self) {
        self.coordinator = None;
        self.member_id.clear();
        self.generation_id = 0;
        self.active = false;
    }

    /// Commit the given delivered positions (topic → [(partition, offset)]).
    ///
    /// Retries retriable broker errors and coordinator re-discovery with the
    /// configured retry/backoff settings.
    pub(crate) async fn commit(
        &mut self,
        cluster: &Arc<ClusterClient>,
        config: &ConsumerConfig,
        payload: &HashMap<String, Vec<(i32, i64)>>,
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
                        self.coordinator = Some(addr);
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
                    // broker-code policy. NOT_COORDINATOR additionally
                    // refreshes the cached coordinator address before the
                    // retry (context-specific supplement).
                    let has_retriable_error =
                        resp.topics.iter().flat_map(|t| &t.partitions).any(|p| {
                            KafkaError::broker_code_is_retryable(KafkaErrorCode::from_i16(
                                p.error_code,
                            ))
                        });
                    let not_coordinator = resp
                        .topics
                        .iter()
                        .flat_map(|t| &t.partitions)
                        .any(|p| p.error_code == KafkaErrorCode::NOT_COORDINATOR.code());

                    if has_retriable_error && attempt + 1 < max_attempts {
                        debug!(
                            "Commit got retriable error (attempt {}/{}), retrying...",
                            attempt + 1,
                            max_attempts
                        );
                        if not_coordinator
                            && let Ok(addr) = find_coordinator_raw(cluster, group_id).await
                        {
                            self.coordinator = Some(addr);
                        }
                        tokio::time::sleep(backoff).await;
                        backoff = backoff.mul_f32(2.0);
                        continue;
                    }

                    for tr in resp.topics {
                        for pr in tr.partitions {
                            if pr.error_code != 0 {
                                return Err(KafkaError::OffsetCommitError(
                                    KafkaErrorCode::from_i16(pr.error_code),
                                ));
                            }
                        }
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
                    if let Ok(addr) = find_coordinator_raw(cluster, group_id).await {
                        self.coordinator = Some(addr);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.mul_f32(2.0);
                }
                Err(e) => return Err(e),
            }
        }
        Err(KafkaError::NoCoordinator)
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
}
