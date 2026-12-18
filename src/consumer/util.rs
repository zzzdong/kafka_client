use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::cluster::{ClusterClient, CoordinatorKind, CoordinatorLookup, find_coordinator};
use crate::consumer::assignor;
use crate::consumer::config::PartitionAssignmentStrategy;
use crate::error::{KafkaError, ProtocolFailureKind, Result};
use crate::protocol::{
    ConsumerProtocolAssignment, ConsumerProtocolSubscription, JoinGroupResponse,
    ListOffsetsPartition, ListOffsetsRequest, ListOffsetsTopic, OffsetFetchRequest,
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics, TopicPartition,
};
use kafka_client_protocol::api::consumer_protocol_subscription::TopicPartition as SubscriptionTopicPartition;
use kafka_client_protocol::{KafkaErrorCode, Message, ProtocolError};

/// Resolve the consumer group's coordinator with a single attempt.
///
/// This is a thin adapter over the shared `cluster::find_coordinator` lookup
/// (`CoordinatorKind::Group`, `CoordinatorLookup::group_once`): the caller's
/// group state machine owns the retry loop, so a failed lookup is returned
/// immediately. Broker-reported errors keep their original code in
/// [`KafkaError::GroupError`] (with the targeted `group_id`); a response with
/// no usable host/port is `GroupError` with `COORDINATOR_NOT_AVAILABLE`; DNS
/// and transport failures propagate unchanged as structured transport errors
/// (the coordinator host is resolved asynchronously by the cluster layer).
pub(crate) async fn find_coordinator_raw(
    cluster: &Arc<ClusterClient>,
    group_id: &str,
) -> Result<SocketAddr> {
    find_coordinator(
        cluster,
        group_id,
        CoordinatorKind::Group,
        CoordinatorLookup::group_once(),
    )
    .await
}

/// `ConsumerProtocolSubscription` version emitted in JoinGroup metadata.
///
/// v2 carries everything this client needs: topics, the standard
/// `owned_partitions` (the member's previous assignment) and `generation_id`.
/// `user_data` is always `None` and no rack id (v3) is emitted, so v2 is the
/// highest version required.
const SUBSCRIPTION_VERSION: i16 = 2;

/// Highest `ConsumerProtocolSubscription` version this client decodes.
///
/// v3 adds `rack_id`; newer versions are decoded as v3 (the known fields come
/// first in every version) and any extra trailing fields are ignored.
const MAX_SUBSCRIPTION_VERSION: i16 = 3;

/// Highest `ConsumerProtocolAssignment` version this client decodes. v2/v3
/// keep the v0/v1 fields, so Java peers using a newer wire version remain
/// compatible; extra trailing bytes from future fields are ignored.
const MAX_ASSIGNMENT_VERSION: i16 = 3;

/// Encode a [`ConsumerProtocolSubscription`] with the Kafka wire prefix
/// (`i16 version`). The generated `data` struct's own encode/decode methods
/// deliberately exclude the version prefix.
fn encode_subscription(subscription: &ConsumerProtocolSubscription, version: i16) -> Result<Bytes> {
    let mut buf = BytesMut::new();
    buf.put_i16(version);
    subscription
        .encode(&mut buf, version)
        .map_err(|e| KafkaError::protocol_error("encoding ConsumerProtocolSubscription", e))?;
    Ok(buf.freeze())
}

/// Decode a version-prefixed [`ConsumerProtocolSubscription`] as sent by
/// consumers in JoinGroup metadata.
///
/// Handles v0 (no `owned_partitions`), v1 (owned partitions), v2
/// (`generation_id`) and v3 (`rack_id`), plus future higher versions by
/// clamping to v3 and tolerating trailing bytes. Negative, truncated or
/// malformed payloads return a protocol-layer error and never panic.
pub(crate) fn decode_subscription(metadata: &[u8]) -> Result<ConsumerProtocolSubscription> {
    let mut buf = Bytes::copy_from_slice(metadata);
    if buf.remaining() < 2 {
        return Err(KafkaError::protocol_error(
            "decoding ConsumerProtocolSubscription",
            ProtocolError::insufficient_data(2, buf.remaining()),
        ));
    }
    let wire_version = buf.get_i16();
    if wire_version < 0 {
        return Err(KafkaError::protocol_error(
            "decoding ConsumerProtocolSubscription",
            ProtocolError::invalid_data(format!(
                "negative ConsumerProtocolSubscription version {wire_version}"
            )),
        ));
    }
    let version = wire_version.min(MAX_SUBSCRIPTION_VERSION);
    ConsumerProtocolSubscription::decode(&mut buf, version)
        .map_err(|e| KafkaError::protocol_error("decoding ConsumerProtocolSubscription", e))
}

/// Build the standard consumer protocol subscription metadata for JoinGroup.
///
/// The payload is `i16 version` followed by the version-2
/// [`ConsumerProtocolSubscription`]: the subscribed topics, `user_data = None`,
/// the member's previous assignment in the standard `owned_partitions` field
/// and the member's current `generation_id` (`-1` / `NO_GENERATION` for a new
/// member or one whose membership was reset, matching Java). Sticky assignment reads
/// `owned_partitions`; nothing is smuggled through `user_data`. An empty
/// previous assignment encodes as an empty `owned_partitions` array (not
/// `-1`), matching the Java client.
///
/// Topics and `previous_assignment` are canonicalised (topics sorted; owned
/// partitions sorted by topic then partition) like the Java client's
/// `ConsumerProtocol.serializeSubscription`, so the encoding is deterministic.
pub(crate) fn build_protocol_metadata(
    topics: &[String],
    previous_assignment: &HashMap<String, Vec<i32>>,
    generation_id: i32,
) -> Result<Bytes> {
    let mut topics = topics.to_vec();
    topics.sort();

    let mut owned_partitions: Vec<SubscriptionTopicPartition> = previous_assignment
        .iter()
        .map(|(topic, partitions)| {
            let mut partitions = partitions.clone();
            partitions.sort_unstable();
            SubscriptionTopicPartition {
                topic: topic.clone(),
                partitions,
            }
        })
        .collect();
    owned_partitions.sort_by(|a, b| a.topic.cmp(&b.topic));

    let subscription = ConsumerProtocolSubscription {
        topics,
        user_data: None,
        owned_partitions,
        generation_id,
        rack_id: None,
    };
    encode_subscription(&subscription, SUBSCRIPTION_VERSION)
}

/// Extract a member's previous assignment (the standard `owned_partitions`
/// field) from its `ConsumerProtocolSubscription` metadata.
///
/// Returns an empty map on any malformed/absent payload (and for a v0
/// subscription, which has no owned partitions). The pre-0.11 non-standard
/// `user_data` encoding is intentionally not read: 0.11 only trusts the
/// standard `owned_partitions` field for sticky balancing.
///
/// Production code decodes full subscriptions through
/// [`assignor::parse_member_subscription`] (which needs the topics and
/// generation as well); this projection is kept for the metadata-parsing unit
/// tests below.
#[cfg(test)]
fn parse_previous_assignment(metadata: &[u8]) -> HashMap<String, Vec<i32>> {
    match decode_subscription(metadata) {
        Ok(subscription) => subscription
            .owned_partitions
            .into_iter()
            .map(|tp| (tp.topic, tp.partitions))
            .collect(),
        Err(e) => {
            tracing::debug!("ignoring malformed consumer subscription metadata: {e}");
            HashMap::new()
        }
    }
}

/// Encode a [`ConsumerProtocolAssignment`] with the Kafka wire prefix
/// (`i16 version`): v0 when there is no `user_data`, v1 when `user_data` is
/// present. Java peers accept any version 0-3 here (their own serializer emits
/// the highest version, v3, while the v0/v1 schema is unchanged).
pub(crate) fn encode_assignment(assignment: &ConsumerProtocolAssignment) -> Result<Bytes> {
    let version = if assignment.user_data.is_some() { 1 } else { 0 };
    let mut buf = BytesMut::new();
    buf.put_i16(version);
    assignment
        .encode(&mut buf, version)
        .map_err(|e| KafkaError::protocol_error("encoding ConsumerProtocolAssignment", e))?;
    Ok(buf.freeze())
}

/// Decode a version-prefixed [`ConsumerProtocolAssignment`] as returned in a
/// SyncGroup response.
///
/// Supports v0/v1 (produced by this client and Java peers) and clamps newer
/// versions to the highest schema understood (v3); truncated or malformed
/// payloads return a protocol-layer error and never panic.
pub(crate) fn decode_assignment(assignment: &[u8]) -> Result<ConsumerProtocolAssignment> {
    let mut buf = Bytes::copy_from_slice(assignment);
    if buf.remaining() < 2 {
        return Err(KafkaError::protocol_error(
            "decoding ConsumerProtocolAssignment",
            ProtocolError::insufficient_data(2, buf.remaining()),
        ));
    }
    let wire_version = buf.get_i16();
    if wire_version < 0 {
        return Err(KafkaError::protocol_error(
            "decoding ConsumerProtocolAssignment",
            ProtocolError::invalid_data(format!(
                "negative ConsumerProtocolAssignment version {wire_version}"
            )),
        ));
    }
    let version = wire_version.min(MAX_ASSIGNMENT_VERSION);
    ConsumerProtocolAssignment::decode(&mut buf, version)
        .map_err(|e| KafkaError::protocol_error("decoding ConsumerProtocolAssignment", e))
}

/// Compute the leader's assignment for every group member.
///
/// Decodes every member's standard `ConsumerProtocolSubscription` (topics,
/// previous assignment, generation), resolves partition counts for the union
/// of all subscribed topics from cluster metadata, and delegates the pure
/// assignment to [`assignor::assign`]. Supports heterogeneous subscriptions
/// (M5) and generation-aware sticky ownership (L1).
pub(crate) async fn compute_all_assignments(
    topics: &[String],
    join_response: &JoinGroupResponse,
    cluster: &Arc<ClusterClient>,
    strategy: PartitionAssignmentStrategy,
) -> Result<HashMap<String, ConsumerProtocolAssignment>> {
    if join_response.members.is_empty() {
        return Ok(HashMap::new());
    }

    let members = assignor::parse_members(join_response, topics);
    let mut all_topics: BTreeSet<String> = topics.iter().cloned().collect();
    for member in &members {
        all_topics.extend(member.topics.iter().cloned());
    }
    let mut partitions_by_topic: HashMap<String, Vec<i32>> = HashMap::new();
    let mut missing_topics: Vec<String> = Vec::new();
    for topic in &all_topics {
        match cluster.metadata().get_partitions(topic).await {
            Some(partitions) => {
                partitions_by_topic.insert(topic.clone(), partitions);
            }
            None => missing_topics.push(topic.clone()),
        }
    }
    // A member may subscribe to a topic the leader does not subscribe to and
    // therefore has not looked up yet (heterogeneous subscriptions, M5).
    // Refresh metadata once so the leader can assign that topic too instead of
    // silently leaving its partitions unassigned.
    if !missing_topics.is_empty() {
        if let Err(e) = cluster.refresh_metadata().await {
            tracing::debug!("metadata refresh for heterogeneous assignment failed: {e}");
        }
        for topic in missing_topics {
            let partitions = cluster
                .metadata()
                .get_partitions(&topic)
                .await
                .unwrap_or_default();
            partitions_by_topic.insert(topic, partitions);
        }
    }

    let assigned = assignor::assign(topics, &members, &partitions_by_topic, strategy);
    Ok(assigned
        .into_iter()
        .map(|(mid, parts)| {
            let mut by_topic: HashMap<String, Vec<i32>> = HashMap::new();
            for (topic, partition) in parts {
                by_topic.entry(topic).or_default().push(partition);
            }
            // Canonical order (topics sorted, partitions sorted) keeps the
            // encoded assignment deterministic.
            let mut tps: Vec<TopicPartition> = by_topic
                .into_iter()
                .map(|(topic, mut partitions)| {
                    partitions.sort_unstable();
                    partitions.dedup();
                    TopicPartition { topic, partitions }
                })
                .collect();
            tps.sort_by(|a, b| a.topic.cmp(&b.topic));
            (
                mid,
                ConsumerProtocolAssignment {
                    assigned_partitions: tps,
                    user_data: None,
                },
            )
        })
        .collect())
}

/// Fetch the committed offsets of `assignment` from the group coordinator.
///
/// Topic names are resolved through the topic id in the response (OffsetFetch
/// v10+ may omit the name); an unresolvable topic id is an error, never a
/// fabricated `unknown-<uuid>` name. Partition-level and group-level error codes
/// are propagated as well: a failed offset fetch must not be treated as "this
/// partition has no committed offset", because that would silently reset the
/// position and skip data (Q-03).
///
/// A stale topic id (`UNKNOWN_TOPIC_ID` / `INCONSISTENT_TOPIC_ID` /
/// `UNKNOWN_TOPIC_OR_PARTITION`, at group, partition or legacy top level) means
/// the assignment was resolved against metadata that predates a topic delete +
/// same-name recreate (or the topic is mid-recreation). The request is rebuilt
/// with fresh topic ids after a metadata refresh and retried a bounded number of
/// times with a small backoff, so a new group can `subscribe()` to the recreated
/// topic. All other error codes keep their original behaviour (including the
/// `UNSTABLE_OFFSET_COMMIT` retry and error-code pass-through).
///
/// Broker error codes are checked before topic-name resolution: on OffsetFetch
/// v10 the name is omitted, so a response that still reports a stale/unknown
/// topic id can no longer be resolved by name during a rebuild window. Such a
/// response is surfaced as a `GroupError` carrying the original broker code
/// instead of degrading to a `Protocol(InvalidData)` "unknown topic id" error.
pub(crate) async fn fetch_committed_offsets_raw(
    cluster: &Arc<ClusterClient>,
    group_id: &str,
    coord: SocketAddr,
    assignment: &HashMap<String, Vec<i32>>,
    require_stable: bool,
) -> Result<HashMap<String, HashMap<i32, i64>>> {
    // UNSTABLE_OFFSET_COMMIT (only possible with `require_stable`) is retried
    // with a short linear backoff.
    const MAX_UNSTABLE_RETRIES: u32 = 5;
    // Stale-topic-id recoveries: each one refreshes metadata and rebuilds the
    // request with the new topic ids. Bounded so a missing/permanently stale
    // topic still surfaces the broker error instead of looping forever.
    const MAX_STALE_TOPIC_RETRIES: u32 = 2;
    // Small pause between stale retries: enough for a topic recreation to
    // propagate without turning the retry loop into a tight request loop.
    const STALE_TOPIC_RETRY_BACKOFF: Duration = Duration::from_millis(150);
    let mut unstable_attempts: u32 = 0;
    let mut stale_topic_attempts: u32 = 0;
    let mut entries = offset_fetch_entries(cluster, assignment).await;
    let response: crate::protocol::OffsetFetchResponse = loop {
        let request = build_offset_fetch_request(group_id, &entries, require_stable);
        let response: crate::protocol::OffsetFetchResponse =
            cluster.send_to_broker(coord, &request).await?;
        if is_unstable_offset_commit(&response, group_id)
            && unstable_attempts < MAX_UNSTABLE_RETRIES
        {
            unstable_attempts += 1;
            tracing::debug!(
                "OffsetFetch returned UNSTABLE_OFFSET_COMMIT for group '{group_id}' (attempt {unstable_attempts}/{MAX_UNSTABLE_RETRIES}); retrying"
            );
            tokio::time::sleep(Duration::from_millis(100 * u64::from(unstable_attempts))).await;
            continue;
        }
        if let Some(code) = stale_topic_offset_fetch_error(&response, group_id)
            && stale_topic_attempts < MAX_STALE_TOPIC_RETRIES
        {
            stale_topic_attempts += 1;
            tracing::debug!(
                "OffsetFetch returned {code} for group '{group_id}' (stale topic id, attempt {stale_topic_attempts}/{MAX_STALE_TOPIC_RETRIES}); backing off, refreshing metadata and rebuilding the request with fresh topic ids"
            );
            tokio::time::sleep(STALE_TOPIC_RETRY_BACKOFF).await;
            if let Err(error) = cluster.refresh_metadata().await {
                tracing::warn!(
                    "Metadata refresh after OffsetFetch {code} for group '{group_id}' failed: {error}"
                );
            }
            entries = offset_fetch_entries(cluster, assignment).await;
            continue;
        }
        break response;
    };

    // Broker-reported errors win over topic-name resolution. In particular a
    // stale-topic response whose retry budget is exhausted may carry an old
    // topic id that no longer resolves to a name after the metadata refresh;
    // returning the original broker code (e.g. UNKNOWN_TOPIC_ID) lets the group
    // coordinator treat it as a retryable group error instead of a protocol
    // decode failure.
    if let Some(code) = offset_fetch_error_code(&response, group_id) {
        return Err(KafkaError::GroupError {
            group_id: group_id.to_string(),
            error: code,
        });
    }

    let mut result: HashMap<String, HashMap<i32, i64>> = HashMap::new();

    // OffsetFetch v8+ groups the response by group id.
    if let Some(grp) = response.groups.iter().find(|grp| grp.group_id == group_id) {
        for t in &grp.topics {
            let name = resolve_offset_topic_name(cluster, t).await?;
            let entry = result.entry(name).or_default();
            for p in &t.partitions {
                if p.committed_offset >= 0 {
                    entry.insert(p.partition_index, p.committed_offset);
                }
            }
        }
        return Ok(result);
    }

    // A v8+ response that does not mention the requested group is malformed;
    // treating it as "no offsets" would reset the whole assignment.
    if !response.groups.is_empty() {
        return Err(KafkaError::protocol_kind(
            ProtocolFailureKind::InvalidData,
            format!("OffsetFetch response did not contain group '{group_id}'"),
        ));
    }

    // Legacy (OffsetFetch < v8) response.
    for t in &response.topics {
        if t.name.is_empty() {
            return Err(KafkaError::protocol_kind(
                ProtocolFailureKind::InvalidData,
                "OffsetFetch response contained an empty topic name",
            ));
        }
        let entry = result.entry(t.name.clone()).or_default();
        for p in &t.partitions {
            if p.committed_offset >= 0 {
                entry.insert(p.partition_index, p.committed_offset);
            }
        }
    }
    Ok(result)
}

/// One topic entry of an OffsetFetch request.
#[derive(Debug, Clone)]
pub(crate) struct OffsetFetchEntry {
    pub topic: String,
    pub topic_id: uuid::Uuid,
    pub partitions: Vec<i32>,
}

/// Build the OffsetFetch request for a group.
///
/// `require_stable` must be `true` for READ_COMMITTED: the coordinator then
/// only returns offsets of transactions whose state is final and answers with
/// `UNSTABLE_OFFSET_COMMIT` while a transaction is still open (retried in
/// [`fetch_committed_offsets_raw`]).
pub(crate) fn build_offset_fetch_request(
    group_id: &str,
    entries: &[OffsetFetchEntry],
    require_stable: bool,
) -> OffsetFetchRequest {
    let topics: Vec<OffsetFetchRequestTopics> = entries
        .iter()
        .map(|entry| OffsetFetchRequestTopics {
            name: entry.topic.clone(),
            topic_id: entry.topic_id,
            partition_indexes: entry.partitions.clone(),
        })
        .collect();
    let legacy: Vec<OffsetFetchRequestTopic> = entries
        .iter()
        .map(|entry| OffsetFetchRequestTopic {
            name: entry.topic.clone(),
            partition_indexes: entry.partitions.clone(),
        })
        .collect();

    OffsetFetchRequest {
        // Brokers that negotiate OffsetFetch < v8 read the legacy flat fields
        // (`group_id` + `topics`); brokers at v8+ read `groups` instead. Keep
        // both populated so an old broker does not receive an empty group id.
        group_id: group_id.to_string(),
        topics: if legacy.is_empty() {
            None
        } else {
            Some(legacy)
        },
        groups: vec![OffsetFetchRequestGroup {
            group_id: group_id.to_string(),
            member_id: None,
            member_epoch: -1,
            topics: Some(topics),
        }],
        require_stable,
    }
}

/// Build the ListOffsets request for one partition.
///
/// `isolation_level` must come from the consumer config: for READ_COMMITTED,
/// `latest` resolves against the last stable offset (LSO) instead of the log
/// end offset.
pub(crate) fn build_list_offsets_request(
    topic: &str,
    partition: i32,
    timestamp: i64,
    isolation_level: i8,
) -> ListOffsetsRequest {
    ListOffsetsRequest {
        replica_id: -1,
        isolation_level,
        topics: vec![ListOffsetsTopic {
            name: topic.to_string(),
            partitions: vec![ListOffsetsPartition {
                partition_index: partition,
                current_leader_epoch: -1,
                timestamp,
            }],
        }],
        timeout_ms: -1,
    }
}

/// Whether an OffsetFetch response reports `UNSTABLE_OFFSET_COMMIT` (88),
/// either at group level, partition level or (legacy responses) top level.
fn is_unstable_offset_commit(
    response: &crate::protocol::OffsetFetchResponse,
    group_id: &str,
) -> bool {
    let unstable = KafkaErrorCode::UNSTABLE_OFFSET_COMMIT.code();
    if let Some(grp) = response.groups.iter().find(|grp| grp.group_id == group_id) {
        return grp.error_code == unstable
            || grp
                .topics
                .iter()
                .flat_map(|topic| &topic.partitions)
                .any(|p| p.error_code == unstable);
    }
    response.groups.is_empty() && response.error_code == unstable
}

/// Build OffsetFetch request entries from the topic ids currently cached in
/// metadata.
///
/// Called once before the first request and again after a stale-topic-id
/// metadata refresh, so the retried request carries the recreated topic's new
/// topic id. A topic missing from metadata keeps the request builder's existing
/// nil-UUID fallback (the broker then reports the missing/stale topic).
async fn offset_fetch_entries(
    cluster: &Arc<ClusterClient>,
    assignment: &HashMap<String, Vec<i32>>,
) -> Vec<OffsetFetchEntry> {
    let mut entries = Vec::with_capacity(assignment.len());
    for (topic, partitions) in assignment {
        let topic_id = cluster
            .metadata()
            .get_topic(topic)
            .await
            .map(|t| t.topic_id)
            .unwrap_or_else(uuid::Uuid::nil);
        entries.push(OffsetFetchEntry {
            topic: topic.clone(),
            topic_id,
            partitions: partitions.clone(),
        });
    }
    entries
}

/// Whether an OffsetFetch response reports a stale-topic error
/// (`UNKNOWN_TOPIC_ID`, `INCONSISTENT_TOPIC_ID` or
/// `UNKNOWN_TOPIC_OR_PARTITION`), at group level, partition level or (legacy
/// responses) top level.
///
/// Only the requested group's entry is considered. A non-zero group-level error
/// is authoritative: only a stale group-level code triggers the refresh/retry
/// path, so a stale partition entry can never mask another group-level error
/// (such as an authorization failure), which is surfaced by
/// [`offset_fetch_error_code`]. `UNKNOWN_TOPIC_OR_PARTITION` is included because
/// a topic that is being deleted/recreated can surface as this code on some
/// paths; a bounded refresh + rebuild retry is safe and preserves the code if it
/// persists.
fn stale_topic_offset_fetch_error(
    response: &crate::protocol::OffsetFetchResponse,
    group_id: &str,
) -> Option<KafkaErrorCode> {
    fn stale(code: i16) -> Option<KafkaErrorCode> {
        match KafkaErrorCode::from_i16(code) {
            code @ (KafkaErrorCode::UNKNOWN_TOPIC_ID
            | KafkaErrorCode::INCONSISTENT_TOPIC_ID
            | KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION) => Some(code),
            _ => None,
        }
    }
    if let Some(grp) = response.groups.iter().find(|grp| grp.group_id == group_id) {
        if grp.error_code != 0 {
            return stale(grp.error_code);
        }
        for topic in &grp.topics {
            for partition in &topic.partitions {
                if let Some(code) = stale(partition.error_code) {
                    return Some(code);
                }
            }
        }
        return None;
    }
    // Legacy (< v8) response: only top-level and per-partition error codes exist.
    if response.groups.is_empty() {
        if response.error_code != 0 {
            return stale(response.error_code);
        }
        for topic in &response.topics {
            for partition in &topic.partitions {
                if let Some(code) = stale(partition.error_code) {
                    return Some(code);
                }
            }
        }
    }
    None
}

/// First non-zero broker error code reported by an OffsetFetch response: group
/// level first, then partition level, then (legacy responses) top level. `None`
/// when the response reports no error.
///
/// Applied before topic-name resolution so a stale/unknown-topic response can
/// never degrade to `Protocol(InvalidData)` just because OffsetFetch v10 omitted
/// the name and the old topic id no longer resolves after a topic recreate:
/// callers receive the original broker code as a `GroupError` instead.
fn offset_fetch_error_code(
    response: &crate::protocol::OffsetFetchResponse,
    group_id: &str,
) -> Option<KafkaErrorCode> {
    if let Some(grp) = response.groups.iter().find(|grp| grp.group_id == group_id) {
        if grp.error_code != 0 {
            return Some(KafkaErrorCode::from_i16(grp.error_code));
        }
        for topic in &grp.topics {
            for partition in &topic.partitions {
                if partition.error_code != 0 {
                    return Some(KafkaErrorCode::from_i16(partition.error_code));
                }
            }
        }
        return None;
    }
    // Legacy (< v8) response: only top-level and per-partition error codes exist.
    if response.groups.is_empty() {
        if response.error_code != 0 {
            return Some(KafkaErrorCode::from_i16(response.error_code));
        }
        for topic in &response.topics {
            for partition in &topic.partitions {
                if partition.error_code != 0 {
                    return Some(KafkaErrorCode::from_i16(partition.error_code));
                }
            }
        }
    }
    None
}

/// Resolve the topic name of an OffsetFetch v8+ topic entry.
async fn resolve_offset_topic_name(
    cluster: &Arc<ClusterClient>,
    topic: &crate::protocol::OffsetFetchResponseTopics,
) -> Result<String> {
    if !topic.name.is_empty() {
        return Ok(topic.name.clone());
    }
    if topic.topic_id.is_nil() {
        return Err(KafkaError::protocol_kind(
            ProtocolFailureKind::InvalidData,
            "OffsetFetch response topic has neither a name nor a topic id",
        ));
    }
    if let Some(name) = cluster
        .metadata()
        .get_topic_name_by_id(topic.topic_id)
        .await
    {
        return Ok(name);
    }
    // Metadata may be stale (topic created/renamed since the last refresh).
    cluster.refresh_metadata().await?;
    cluster
        .metadata()
        .get_topic_name_by_id(topic.topic_id)
        .await
        .ok_or_else(|| {
            KafkaError::protocol_kind(
                ProtocolFailureKind::InvalidData,
                format!(
                    "OffsetFetch response referenced unknown topic id {}",
                    topic.topic_id
                ),
            )
        })
}

/// Map a `Heartbeat` broker error code to the consumer's typed group state
/// signal or a structured broker-layer group error.
///
/// `REBALANCE_IN_PROGRESS`, `ILLEGAL_GENERATION` and `UNKNOWN_MEMBER_ID` have
/// dedicated client-state variants; any other non-zero code keeps its original
/// broker code in [`KafkaError::GroupError`] with the targeted `group_id`.
pub(crate) fn map_heartbeat_error(
    group_id: &str,
    error_code: i16,
    generation_id: i32,
    member_id: &str,
) -> Result<()> {
    match KafkaErrorCode::from_i16(error_code) {
        KafkaErrorCode::NONE => Ok(()),
        KafkaErrorCode::REBALANCE_IN_PROGRESS => Err(KafkaError::RebalanceRequired),
        KafkaErrorCode::ILLEGAL_GENERATION => Err(KafkaError::IllegalGeneration(generation_id)),
        KafkaErrorCode::UNKNOWN_MEMBER_ID => {
            Err(KafkaError::UnknownMemberId(member_id.to_string()))
        }
        code => Err(KafkaError::GroupError {
            group_id: group_id.to_string(),
            error: code,
        }),
    }
}

pub(crate) async fn list_offset_for(
    cluster: &Arc<ClusterClient>,
    topic: &str,
    partition: i32,
    timestamp: i64,
    isolation_level: i8,
) -> Result<i64> {
    let leader_addr = cluster
        .metadata()
        .get_partition_leader(topic, partition)
        .await
        .ok_or_else(|| KafkaError::PartitionNotFound(topic.to_string(), partition))?;
    let request = build_list_offsets_request(topic, partition, timestamp, isolation_level);
    let response = cluster
        .send_to_broker::<ListOffsetsRequest, crate::protocol::ListOffsetsResponse>(
            leader_addr,
            &request,
        )
        .await?;
    for tr in response.topics {
        if tr.name == topic {
            for pr in tr.partitions {
                if pr.partition_index == partition {
                    if pr.error_code != 0 {
                        // Keep the broker-reported code (and its central
                        // retryability) instead of collapsing it into a
                        // generic "offset not found".
                        return Err(KafkaError::broker(
                            format!("list_offsets({topic})"),
                            KafkaErrorCode::from_i16(pr.error_code),
                            format!("partition {partition} offset lookup was rejected"),
                        ));
                    }
                    return Ok(pr.offset);
                }
            }
        }
    }
    Err(KafkaError::OffsetNotFound(topic.to_string(), partition))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::positions::{EARLIEST_TIMESTAMP, LATEST_TIMESTAMP};

    // Kafka 4.4.0 Java-generated goldens (see /tmp/consumer_goldens.txt),
    // produced via MessageUtil.toVersionPrefixedBytes and
    // ConsumerProtocol.serializeAssignment.
    const GOLDEN_SUB_V2: &str =
        "0002000000020002743100027432ffffffff000000010002743100000002000000000000000200000007";
    const GOLDEN_SUB_V3: &str =
        "00030000000100027431ffffffff000000010002743100000001000000010000000300067261636b2d31";
    const GOLDEN_SUB_V1: &str = "00010000000100027431ffffffff00000001000274310000000100000000";
    const GOLDEN_ASN_V0: &str = "00000000000100027431000000020000000000000001ffffffff";
    const GOLDEN_ASN_V1: &str = "0001000000010002743100000002000000000000000100000003616263";

    fn golden(hex: &str) -> Bytes {
        Bytes::from(hex::decode(hex).expect("valid golden hex"))
    }

    fn assignment_tp(topic: &str, partitions: &[i32]) -> TopicPartition {
        TopicPartition {
            topic: topic.to_string(),
            partitions: partitions.to_vec(),
        }
    }

    fn subscription_tp(topic: &str, partitions: &[i32]) -> SubscriptionTopicPartition {
        SubscriptionTopicPartition {
            topic: topic.to_string(),
            partitions: partitions.to_vec(),
        }
    }

    #[test]
    fn build_protocol_metadata_matches_java_v2_golden() {
        let previous = HashMap::from([("t1".to_string(), vec![0, 2])]);
        let metadata =
            build_protocol_metadata(&["t1".to_string(), "t2".to_string()], &previous, 7).unwrap();
        assert_eq!(
            metadata,
            golden(GOLDEN_SUB_V2),
            "standard v2 subscription metadata must match Kafka 4.4 Java bytes"
        );
    }

    #[test]
    fn subscription_encoding_matches_java_v1_and_v3_goldens() {
        let v1 = ConsumerProtocolSubscription {
            topics: vec!["t1".to_string()],
            user_data: None,
            owned_partitions: vec![subscription_tp("t1", &[0])],
            generation_id: -1,
            rack_id: None,
        };
        assert_eq!(
            encode_subscription(&v1, 1).unwrap(),
            golden(GOLDEN_SUB_V1),
            "v1 subscription encoding must match the Java golden"
        );

        let v3 = ConsumerProtocolSubscription {
            topics: vec!["t1".to_string()],
            user_data: None,
            owned_partitions: vec![subscription_tp("t1", &[1])],
            generation_id: 3,
            rack_id: Some("rack-1".to_string()),
        };
        assert_eq!(
            encode_subscription(&v3, 3).unwrap(),
            golden(GOLDEN_SUB_V3),
            "v3 subscription encoding (with rack_id) must match the Java golden"
        );
    }

    #[test]
    fn subscription_without_previous_assignment_encodes_empty_owned_array() {
        let metadata = build_protocol_metadata(&["t1".to_string()], &HashMap::new(), 0).unwrap();
        // version=2, topics=[t1], user_data=null, owned_partitions=[] (count 0,
        // not the nullable -1), generation_id=0.
        assert_eq!(
            metadata,
            golden("00020000000100027431ffffffff0000000000000000")
        );
        let decoded = decode_subscription(&metadata).unwrap();
        assert!(decoded.owned_partitions.is_empty());
        assert_eq!(decoded.generation_id, 0);
        assert!(parse_previous_assignment(&metadata).is_empty());
    }

    #[test]
    fn new_member_subscription_encodes_no_generation_minus_one() {
        // L1: a new member (or a member after a reset) sends Java's
        // NO_GENERATION (-1), not 0, in its first JoinGroup metadata.
        let metadata = build_protocol_metadata(
            &["t1".to_string()],
            &HashMap::new(),
            crate::consumer::assignor::NO_GENERATION,
        )
        .unwrap();
        // version=2, topics=[t1], user_data=null, owned_partitions=[],
        // generation_id=-1.
        assert_eq!(
            metadata,
            golden("00020000000100027431ffffffff00000000ffffffff")
        );
        let decoded = decode_subscription(&metadata).unwrap();
        assert_eq!(decoded.generation_id, -1);
        assert_eq!(
            decoded.generation_id,
            crate::consumer::assignor::NO_GENERATION
        );
    }

    #[test]
    fn subscription_metadata_roundtrip_carries_owned_partitions_and_generation() {
        let previous = HashMap::from([
            ("t2".to_string(), vec![3, 1]),
            ("t1".to_string(), vec![2, 0]),
        ]);
        // Topics are passed out of order: the payload is canonicalised like
        // Java's serializeSubscription.
        let metadata =
            build_protocol_metadata(&["t2".to_string(), "t1".to_string()], &previous, 42).unwrap();
        let decoded = decode_subscription(&metadata).unwrap();
        assert_eq!(decoded.topics, ["t1".to_string(), "t2".to_string()]);
        assert_eq!(
            decoded.user_data, None,
            "the previous assignment must not be smuggled through user_data"
        );
        assert_eq!(decoded.generation_id, 42, "generation id passes through");
        assert_eq!(
            decoded.rack_id, None,
            "this client emits v2 without rack_id"
        );
        assert_eq!(
            decoded.owned_partitions,
            vec![
                subscription_tp("t1", &[0, 2]),
                subscription_tp("t2", &[1, 3]),
            ],
            "owned partitions are canonically sorted and carry the previous assignment"
        );

        let parsed = parse_previous_assignment(&metadata);
        assert_eq!(parsed.get("t1"), Some(&vec![0, 2]));
        assert_eq!(parsed.get("t2"), Some(&vec![1, 3]));

        // Decoding and re-encoding is byte-stable.
        assert_eq!(
            encode_subscription(&decoded, SUBSCRIPTION_VERSION).unwrap(),
            metadata
        );
    }

    #[test]
    fn decode_subscription_parses_java_goldens() {
        let v2 = decode_subscription(&golden(GOLDEN_SUB_V2)).unwrap();
        assert_eq!(v2.topics, ["t1".to_string(), "t2".to_string()]);
        assert_eq!(v2.user_data, None);
        assert_eq!(v2.owned_partitions, vec![subscription_tp("t1", &[0, 2])]);
        assert_eq!(v2.generation_id, 7);
        assert_eq!(v2.rack_id, None);

        let v3 = decode_subscription(&golden(GOLDEN_SUB_V3)).unwrap();
        assert_eq!(v3.topics, ["t1".to_string()]);
        assert_eq!(v3.owned_partitions, vec![subscription_tp("t1", &[1])]);
        assert_eq!(v3.generation_id, 3);
        assert_eq!(v3.rack_id.as_deref(), Some("rack-1"));

        let v1 = decode_subscription(&golden(GOLDEN_SUB_V1)).unwrap();
        assert_eq!(v1.topics, ["t1".to_string()]);
        assert_eq!(v1.owned_partitions, vec![subscription_tp("t1", &[0])]);
        assert_eq!(
            v1.generation_id, -1,
            "v1 has no generation_id; the protocol default is -1"
        );
        assert_eq!(v1.rack_id, None);

        assert_eq!(
            parse_previous_assignment(&golden(GOLDEN_SUB_V2)),
            HashMap::from([("t1".to_string(), vec![0, 2])])
        );
        assert_eq!(
            parse_previous_assignment(&golden(GOLDEN_SUB_V3)),
            HashMap::from([("t1".to_string(), vec![1])])
        );
        assert_eq!(
            parse_previous_assignment(&golden(GOLDEN_SUB_V1)),
            HashMap::from([("t1".to_string(), vec![0])])
        );
    }

    #[test]
    fn v0_subscription_has_no_owned_partitions() {
        // version=0, topics=[t1], user_data=null; v0 has no owned_partitions,
        // generation_id or rack_id fields.
        let v0 = golden("00000000000100027431ffffffff");
        let decoded = decode_subscription(&v0).unwrap();
        assert_eq!(decoded.topics, ["t1".to_string()]);
        assert!(decoded.owned_partitions.is_empty());
        assert_eq!(decoded.generation_id, -1);
        assert_eq!(decoded.rack_id, None);
        assert!(parse_previous_assignment(&v0).is_empty());
    }

    #[test]
    fn legacy_user_data_assignment_is_not_treated_as_owned_partitions() {
        // Pre-0.11 Rust metadata: version 2, topics=[t1], the previous
        // assignment smuggled in user_data, owned_partitions empty,
        // generation_id -1. It decodes safely, but 0.11 reads only the standard
        // owned_partitions so sticky does not treat user_data as an assignment.
        let legacy_assignment = ConsumerProtocolAssignment {
            assigned_partitions: vec![assignment_tp("t1", &[0, 2])],
            user_data: None,
        };
        let mut assignment_bytes = BytesMut::new();
        legacy_assignment.encode(&mut assignment_bytes, 0).unwrap();

        let mut legacy = BytesMut::new();
        legacy.put_i16(2);
        legacy.put_i32(1);
        legacy.put_i16(2);
        legacy.put_slice(b"t1");
        legacy.put_i32(assignment_bytes.len() as i32);
        legacy.put_slice(&assignment_bytes);
        legacy.put_i32(0); // owned_partitions: empty
        legacy.put_i32(-1); // generation_id: no generation
        let legacy = legacy.freeze();

        let decoded = decode_subscription(&legacy).unwrap();
        assert_eq!(decoded.topics, ["t1".to_string()]);
        assert_eq!(decoded.user_data, Some(assignment_bytes.freeze()));
        assert!(decoded.owned_partitions.is_empty());
        assert!(parse_previous_assignment(&legacy).is_empty());
    }

    #[test]
    fn newer_subscription_versions_are_decoded_with_known_fields() {
        // Wire version 4 (future): same known fields as v3 plus an unknown
        // trailing field. The parser clamps to v3 and tolerates trailing bytes.
        let mut bytes = golden(GOLDEN_SUB_V3).to_vec();
        bytes[0..2].copy_from_slice(&4i16.to_be_bytes());
        bytes.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let decoded = decode_subscription(&bytes).unwrap();
        assert_eq!(decoded.owned_partitions, vec![subscription_tp("t1", &[1])]);
        assert_eq!(decoded.generation_id, 3);
        assert_eq!(decoded.rack_id.as_deref(), Some("rack-1"));
        assert_eq!(
            parse_previous_assignment(&bytes),
            HashMap::from([("t1".to_string(), vec![1])])
        );
    }

    #[test]
    fn malformed_subscription_metadata_is_rejected_safely() {
        let malformed: Vec<&[u8]> = vec![
            &[],
            &[0x00],
            &[0x00, 0x02, 0xff],
            &[0xff, 0xff, 0x00, 0x00],             // negative version
            &[0x00, 0x02, 0x7f, 0xff, 0xff, 0xff], // absurd topic count
        ];
        for input in malformed {
            let err = decode_subscription(input).expect_err("malformed metadata must fail");
            assert!(
                matches!(&err, KafkaError::Protocol(_)),
                "expected protocol-layer error, got {err:?}"
            );
            assert!(parse_previous_assignment(input).is_empty());
        }

        // Every proper prefix of the Java goldens is truncated: decoding must
        // return an error and sticky parsing an empty map, never panic.
        for golden_hex in [GOLDEN_SUB_V2, GOLDEN_SUB_V3, GOLDEN_SUB_V1] {
            let full = golden(golden_hex);
            for cut in 0..full.len() {
                let prefix = &full[..cut];
                assert!(
                    decode_subscription(prefix).is_err(),
                    "truncated prefix {cut} of {golden_hex} must be rejected"
                );
                assert!(
                    parse_previous_assignment(prefix).is_empty(),
                    "truncated prefix {cut} of {golden_hex} must parse empty"
                );
            }
        }
    }

    #[test]
    fn assignment_encoding_matches_java_goldens() {
        let v0 = ConsumerProtocolAssignment {
            assigned_partitions: vec![assignment_tp("t1", &[0, 1])],
            user_data: None,
        };
        assert_eq!(
            encode_assignment(&v0).unwrap(),
            golden(GOLDEN_ASN_V0),
            "assignment without user_data is v0 and must match the Java golden"
        );

        let v1 = ConsumerProtocolAssignment {
            assigned_partitions: vec![assignment_tp("t1", &[0, 1])],
            user_data: Some(Bytes::from_static(b"abc")),
        };
        assert_eq!(
            encode_assignment(&v1).unwrap(),
            golden(GOLDEN_ASN_V1),
            "assignment with user_data is v1 and must match the Java golden"
        );
    }

    #[test]
    fn assignment_decoding_parses_java_goldens() {
        let v0 = decode_assignment(&golden(GOLDEN_ASN_V0)).unwrap();
        assert_eq!(v0.assigned_partitions, vec![assignment_tp("t1", &[0, 1])]);
        assert_eq!(v0.user_data, None);

        let v1 = decode_assignment(&golden(GOLDEN_ASN_V1)).unwrap();
        assert_eq!(v1.assigned_partitions, vec![assignment_tp("t1", &[0, 1])]);
        assert_eq!(v1.user_data.as_deref(), Some(&b"abc"[..]));
    }

    #[test]
    fn assignment_roundtrip_with_version_prefix() {
        let v0 = ConsumerProtocolAssignment {
            assigned_partitions: vec![assignment_tp("t1", &[0, 1])],
            user_data: None,
        };
        let encoded_v0 = encode_assignment(&v0).unwrap();
        assert_eq!(&encoded_v0[..2], &[0x00, 0x00][..], "v0 prefix");
        assert_eq!(decode_assignment(&encoded_v0).unwrap(), v0);

        let v1 = ConsumerProtocolAssignment {
            assigned_partitions: vec![assignment_tp("t1", &[0, 1])],
            user_data: Some(Bytes::from_static(b"abc")),
        };
        let encoded_v1 = encode_assignment(&v1).unwrap();
        assert_eq!(&encoded_v1[..2], &[0x00, 0x01][..], "v1 prefix");
        assert_eq!(decode_assignment(&encoded_v1).unwrap(), v1);
    }

    #[test]
    fn empty_assignment_encodes_valid_v0_payload() {
        let empty = ConsumerProtocolAssignment::default();
        let encoded = encode_assignment(&empty).unwrap();
        // version=0, assigned_partitions=[] (count 0), user_data=null: 10 bytes.
        // Java 4.4 deserializes this as an empty Assignment.
        assert_eq!(encoded, golden("000000000000ffffffff"));
        assert_eq!(decode_assignment(&encoded).unwrap(), empty);
    }

    #[test]
    fn decode_java_v3_default_serialized_subscription_and_assignment() {
        // Kafka 4.4 ConsumerProtocol.serializeSubscription(Subscription([t1],
        // null, owned [t1-1], generation 5, rackId empty)): default wire
        // version 3, rack_id null.
        let sub =
            golden("00030000000100027431ffffffff0000000100027431000000010000000100000005ffff");
        let decoded = decode_subscription(&sub).unwrap();
        assert_eq!(decoded.topics, ["t1".to_string()]);
        assert_eq!(decoded.owned_partitions, vec![subscription_tp("t1", &[1])]);
        assert_eq!(decoded.generation_id, 5);
        assert_eq!(decoded.rack_id, None);

        // Kafka 4.4 ConsumerProtocol.serializeAssignment(Assignment([t1-0])):
        // default wire version 3.
        let asn = golden("000300000001000274310000000100000000ffffffff");
        let decoded = decode_assignment(&asn).unwrap();
        assert_eq!(decoded.assigned_partitions, vec![assignment_tp("t1", &[0])]);
        assert_eq!(decoded.user_data, None);

        // Kafka 4.4 default-serialized empty assignment (version 3).
        let empty_v3 = decode_assignment(&golden("000300000000ffffffff")).unwrap();
        assert!(empty_v3.assigned_partitions.is_empty());
        assert_eq!(empty_v3.user_data, None);
    }

    #[test]
    fn assignment_decoder_accepts_higher_versions_from_java_peers() {
        let assignment = ConsumerProtocolAssignment {
            assigned_partitions: vec![assignment_tp("t1", &[0, 1])],
            user_data: Some(Bytes::from_static(b"abc")),
        };
        for version in [2i16, 3, 9] {
            let mut bytes = BytesMut::new();
            bytes.put_i16(version);
            assignment.encode(&mut bytes, 3).unwrap();
            if version > MAX_ASSIGNMENT_VERSION {
                // A future schema may append fields; trailing bytes are ignored.
                bytes.extend_from_slice(&[0xaa, 0xbb]);
            }
            assert_eq!(
                decode_assignment(&bytes).unwrap(),
                assignment,
                "wire version {version} should decode via the known schema"
            );
        }
    }

    #[test]
    fn malformed_assignment_is_a_protocol_error() {
        let malformed: Vec<&[u8]> = vec![
            &[],
            &[0x00],
            &[0x00, 0x00, 0xff],
            &[0xff, 0xff, 0x00, 0x00],             // negative version
            &[0x00, 0x00, 0x7f, 0xff, 0xff, 0xff], // absurd assigned-partition count
        ];
        for input in malformed {
            let err = decode_assignment(input).expect_err("malformed assignment must fail");
            assert!(
                matches!(&err, KafkaError::Protocol(_)),
                "expected protocol-layer error, got {err:?}"
            );
        }

        // Every proper prefix of the Java goldens is truncated and must return
        // a protocol-layer error rather than panicking.
        for golden_hex in [GOLDEN_ASN_V0, GOLDEN_ASN_V1] {
            let full = golden(golden_hex);
            for cut in 0..full.len() {
                let err = decode_assignment(&full[..cut]).expect_err("truncated assignment");
                assert!(
                    matches!(&err, KafkaError::Protocol(_)),
                    "prefix {cut} of {golden_hex}: expected protocol-layer error, got {err:?}"
                );
            }
        }
    }

    #[test]
    fn list_offsets_request_carries_the_configured_isolation_level() {
        let read_committed = build_list_offsets_request("t", 3, LATEST_TIMESTAMP, 1);
        assert_eq!(
            read_committed.isolation_level, 1,
            "READ_COMMITTED ListOffsets must resolve latest against the LSO"
        );
        assert_eq!(read_committed.topics[0].name, "t");
        assert_eq!(read_committed.topics[0].partitions[0].partition_index, 3);

        let read_uncommitted = build_list_offsets_request("t", 3, EARLIEST_TIMESTAMP, 0);
        assert_eq!(read_uncommitted.isolation_level, 0);
    }

    #[test]
    fn offset_fetch_request_require_stable_follows_isolation_level() {
        let entries = vec![OffsetFetchEntry {
            topic: "t".to_string(),
            topic_id: uuid::Uuid::nil(),
            partitions: vec![0, 1],
        }];
        let read_committed = build_offset_fetch_request("g", &entries, true);
        assert!(read_committed.require_stable);
        assert_eq!(read_committed.groups.len(), 1);
        assert_eq!(read_committed.groups[0].group_id, "g");
        let topics = read_committed.groups[0].topics.as_ref().unwrap();
        assert_eq!(topics[0].name, "t");
        assert_eq!(topics[0].partition_indexes, vec![0, 1]);
        // Legacy (< v8) fields are populated for brokers that negotiate an old
        // OffsetFetch version.
        assert_eq!(read_committed.group_id, "g");
        assert_eq!(read_committed.topics.as_ref().unwrap()[0].name, "t");

        let read_uncommitted = build_offset_fetch_request("g", &entries, false);
        assert!(!read_uncommitted.require_stable);
    }

    #[test]
    fn unstable_offset_commit_is_detected_at_every_response_level() {
        let unstable = crate::protocol::OffsetFetchResponse {
            groups: vec![crate::protocol::OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 88,
                topics: vec![],
            }],
            ..Default::default()
        };
        assert!(is_unstable_offset_commit(&unstable, "g"));

        let partition_level = crate::protocol::OffsetFetchResponse {
            groups: vec![crate::protocol::OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 0,
                topics: vec![crate::protocol::OffsetFetchResponseTopics {
                    name: "t".into(),
                    topic_id: uuid::Uuid::nil(),
                    partitions: vec![crate::protocol::OffsetFetchResponsePartitions {
                        partition_index: 0,
                        committed_offset: -1,
                        committed_leader_epoch: -1,
                        metadata: None,
                        error_code: 88,
                    }],
                }],
            }],
            ..Default::default()
        };
        assert!(is_unstable_offset_commit(&partition_level, "g"));

        let legacy = crate::protocol::OffsetFetchResponse {
            groups: vec![],
            error_code: 88,
            ..Default::default()
        };
        assert!(is_unstable_offset_commit(&legacy, "g"));

        let ok = crate::protocol::OffsetFetchResponse {
            groups: vec![crate::protocol::OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 0,
                topics: vec![],
            }],
            ..Default::default()
        };
        assert!(!is_unstable_offset_commit(&ok, "g"));
    }

    #[test]
    fn stale_topic_offset_fetch_errors_are_detected_at_every_response_level() {
        use crate::protocol::{
            OffsetFetchResponse, OffsetFetchResponseGroup, OffsetFetchResponsePartitions,
            OffsetFetchResponseTopics,
        };

        let group_level = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                topics: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&group_level, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID),
            "a group-level UNKNOWN_TOPIC_ID must trigger refresh + retry"
        );

        let partition_level = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 0,
                topics: vec![OffsetFetchResponseTopics {
                    name: String::new(),
                    topic_id: uuid::Uuid::from_u128(0x01),
                    partitions: vec![OffsetFetchResponsePartitions {
                        partition_index: 0,
                        committed_offset: -1,
                        committed_leader_epoch: -1,
                        metadata: None,
                        error_code: KafkaErrorCode::INCONSISTENT_TOPIC_ID.code(),
                    }],
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&partition_level, "g"),
            Some(KafkaErrorCode::INCONSISTENT_TOPIC_ID),
            "a partition-level INCONSISTENT_TOPIC_ID must trigger refresh + retry"
        );

        let legacy = OffsetFetchResponse {
            groups: vec![],
            error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&legacy, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );

        let group_level_unknown_topic_or_partition = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION.code(),
                topics: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&group_level_unknown_topic_or_partition, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION),
            "UNKNOWN_TOPIC_OR_PARTITION during a delete/recreate window also gets the bounded refresh + retry"
        );

        // Other error codes keep their existing pass-through / retry behaviour.
        let unstable = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: KafkaErrorCode::UNSTABLE_OFFSET_COMMIT.code(),
                topics: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(stale_topic_offset_fetch_error(&unstable, "g"), None);

        let authorization = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED.code(),
                topics: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(stale_topic_offset_fetch_error(&authorization, "g"), None);

        let other_group = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "other".into(),
                error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                topics: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&other_group, "g"),
            None,
            "only the requested group's error may trigger the stale-topic retry"
        );

        // A non-stale group-level error is authoritative: stale partition
        // entries below it must not trigger the refresh/retry path or mask it.
        let auth_with_stale_partition = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED.code(),
                topics: vec![OffsetFetchResponseTopics {
                    name: String::new(),
                    topic_id: uuid::Uuid::from_u128(0x01),
                    partitions: vec![OffsetFetchResponsePartitions {
                        partition_index: 0,
                        committed_offset: -1,
                        committed_leader_epoch: -1,
                        metadata: None,
                        error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                    }],
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&auth_with_stale_partition, "g"),
            None,
            "a non-stale group-level error must win over stale partition entries"
        );
        assert_eq!(
            offset_fetch_error_code(&auth_with_stale_partition, "g"),
            Some(KafkaErrorCode::GROUP_AUTHORIZATION_FAILED)
        );
    }

    #[test]
    fn offset_fetch_broker_errors_win_over_unresolvable_topic_names() {
        use crate::protocol::{
            OffsetFetchResponse, OffsetFetchResponseGroup, OffsetFetchResponsePartition,
            OffsetFetchResponsePartitions, OffsetFetchResponseTopic, OffsetFetchResponseTopics,
        };

        // Review probe (M1): OffsetFetch v10 omits the name and the stale retry
        // budget is exhausted, so the old topic id no longer resolves to a name
        // after the metadata refresh. The partition-level UNKNOWN_TOPIC_ID must
        // still be surfaced as a GroupError with the original code, not as
        // Protocol(InvalidData).
        let empty_name_old_id = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 0,
                topics: vec![OffsetFetchResponseTopics {
                    name: String::new(),
                    topic_id: uuid::Uuid::from_u128(0x01),
                    partitions: vec![OffsetFetchResponsePartitions {
                        partition_index: 0,
                        committed_offset: -1,
                        committed_leader_epoch: -1,
                        metadata: None,
                        error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                    }],
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&empty_name_old_id, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );
        assert_eq!(
            offset_fetch_error_code(&empty_name_old_id, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID),
            "the original broker code must be preserved for the error path"
        );

        // Same for a nil topic id carrying an error code (metadata had no entry
        // when the request was rebuilt during the recreate window).
        let nil_id_with_error = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 0,
                topics: vec![OffsetFetchResponseTopics {
                    name: String::new(),
                    topic_id: uuid::Uuid::nil(),
                    partitions: vec![OffsetFetchResponsePartitions {
                        partition_index: 0,
                        committed_offset: -1,
                        committed_leader_epoch: -1,
                        metadata: None,
                        error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                    }],
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&nil_id_with_error, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );
        assert_eq!(
            offset_fetch_error_code(&nil_id_with_error, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );

        // A name-less topic entry with a nil id and NO broker error has no code
        // to preserve: it is malformed and name resolution reports
        // Protocol(InvalidData) (there is no original GroupError to return).
        let nil_id_without_error = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: 0,
                topics: vec![OffsetFetchResponseTopics {
                    name: String::new(),
                    topic_id: uuid::Uuid::nil(),
                    partitions: vec![OffsetFetchResponsePartitions {
                        partition_index: 0,
                        committed_offset: 5,
                        committed_leader_epoch: -1,
                        metadata: None,
                        error_code: 0,
                    }],
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&nil_id_without_error, "g"),
            None
        );
        assert_eq!(offset_fetch_error_code(&nil_id_without_error, "g"), None);

        // Legacy (< v8) partition-level error: preserved as a GroupError code.
        let legacy_partition_error = OffsetFetchResponse {
            groups: vec![],
            error_code: 0,
            topics: vec![OffsetFetchResponseTopic {
                name: "orders".into(),
                partitions: vec![OffsetFetchResponsePartition {
                    partition_index: 0,
                    committed_offset: -1,
                    committed_leader_epoch: -1,
                    metadata: None,
                    error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID.code(),
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            stale_topic_offset_fetch_error(&legacy_partition_error, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );
        assert_eq!(
            offset_fetch_error_code(&legacy_partition_error, "g"),
            Some(KafkaErrorCode::UNKNOWN_TOPIC_ID)
        );

        // Non-stale errors still keep their code for the pass-through path.
        let unstable_group = OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "g".into(),
                error_code: KafkaErrorCode::UNSTABLE_OFFSET_COMMIT.code(),
                topics: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(
            offset_fetch_error_code(&unstable_group, "g"),
            Some(KafkaErrorCode::UNSTABLE_OFFSET_COMMIT)
        );

        let legacy_top_level = OffsetFetchResponse {
            groups: vec![],
            error_code: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE.code(),
            ..Default::default()
        };
        assert_eq!(
            offset_fetch_error_code(&legacy_top_level, "g"),
            Some(KafkaErrorCode::COORDINATOR_NOT_AVAILABLE)
        );
    }

    #[test]
    fn rebuilt_offset_fetch_request_carries_the_refreshed_topic_id() {
        let old = OffsetFetchEntry {
            topic: "orders".to_string(),
            topic_id: uuid::Uuid::from_u128(0x01),
            partitions: vec![0],
        };
        let stale_request = build_offset_fetch_request("g", &[old], false);
        let stale_topic = &stale_request.groups[0].topics.as_ref().unwrap()[0];
        assert_eq!(stale_topic.topic_id, uuid::Uuid::from_u128(0x01));

        // After the metadata refresh the same assignment is rebuilt with the
        // recreated topic's new id.
        let refreshed = OffsetFetchEntry {
            topic: "orders".to_string(),
            topic_id: uuid::Uuid::from_u128(0x02),
            partitions: vec![0],
        };
        let retry_request = build_offset_fetch_request("g", &[refreshed], false);
        let retried_topic = &retry_request.groups[0].topics.as_ref().unwrap()[0];
        assert_eq!(retried_topic.name, "orders");
        assert_eq!(retried_topic.topic_id, uuid::Uuid::from_u128(0x02));
        assert_eq!(retried_topic.partition_indexes, vec![0]);
    }
}
