//! Consumer-group offset fetch and lag resolution: `fetch_group_offsets`,
//! high-watermark lookup and response mapping.

use std::collections::{HashMap, HashSet};

use super::AdminClient;
use super::types::{GroupOffset, GroupOffsetError, GroupOffsets};
use crate::error::{KafkaError, KafkaErrorCode, ProtocolFailureKind, Result};
use kafka_client_protocol::Request;

use crate::protocol::{
    ListOffsetsPartition, ListOffsetsRequest, ListOffsetsResponse, ListOffsetsTopic,
    OffsetFetchRequest, OffsetFetchRequestGroup, OffsetFetchResponse,
};

impl AdminClient {
    /// Fetch the committed offsets of a consumer group across all topics.
    ///
    /// Returns a [`GroupOffsets`] containing one [`GroupOffset`] per
    /// topic-partition the group has committed an offset for, plus one
    /// [`GroupOffsetError`] per partition that could not be fetched or
    /// resolved. A failed lookup is never silently dropped and topic names are
    /// never fabricated: a response that addresses a topic only by ID (v10+)
    /// whose ID is absent from the metadata cache is reported as
    /// [`GroupOffsetError::UnresolvedTopic`].
    ///
    /// The high-watermark (log-end offset) and therefore `lag` are resolved
    /// for each partition via `ListOffsets`; when that resolution fails the
    /// offset entry is still returned with `log_end_offset: None`,
    /// `lag: None`, and a [`GroupOffsetError::LogEndOffset`] entry is added to
    /// [`GroupOffsets::errors`].
    ///
    /// A group with no committed offsets yields `Ok` with an empty
    /// `offsets` list and no errors. The `OffsetFetch` response layout is
    /// selected from the negotiated API version: v8+ responses must carry the
    /// per-group wrapper (an empty `groups` list is a protocol error, not "no
    /// offsets"), while v0-7 responses use the flat topic list.
    ///
    /// The request is routed to the group coordinator (found via
    /// `FindCoordinator`), which is where committed offsets are stored. `Err`
    /// is returned only when the coordinator lookup or the `OffsetFetch`
    /// request itself fails, or when the broker reports a group-level error
    /// ([`KafkaError::GroupError`]).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let offsets = admin.fetch_group_offsets("my-consumer-group").await?;
    /// for o in &offsets {
    ///     println!("{}:{} offset={} lag={:?}", o.topic, o.partition, o.committed_offset, o.lag);
    /// }
    /// for e in &offsets.errors {
    ///     eprintln!("incomplete offset lookup: {e:?}");
    /// }
    /// ```
    pub async fn fetch_group_offsets(&self, group_id: &str) -> Result<GroupOffsets> {
        let coord = self.find_group_coordinator(group_id).await?;

        let request = OffsetFetchRequest {
            group_id: group_id.to_string(),
            topics: None,
            groups: vec![OffsetFetchRequestGroup {
                group_id: group_id.to_string(),
                member_id: None,
                member_epoch: -1,
                topics: None,
            }],
            require_stable: false,
        };

        let response: OffsetFetchResponse = self.cluster.send_to_broker(coord, &request).await?;
        // OffsetFetch v8+ uses the per-group `groups` layout; v0-7 uses the
        // flat `topics` layout. Decide by the negotiated API version so that a
        // v8+ response with an empty `groups` list is not misread as a legacy
        // "no committed offsets" reply. If the version is unavailable (for
        // example the connection was replaced), fall back to the response
        // shape.
        let grouped_layout = match self.cluster.api_version(coord, request.api_key()).await {
            Some(version) => version >= 8,
            None => !response.groups.is_empty(),
        };
        let (entries, mut errors) =
            extract_group_offset_entries(&response, group_id, grouped_layout)?;

        // Resolve topic IDs (OffsetFetch v10+ addresses topics by ID) through
        // the metadata cache. Both successful entries and per-partition error
        // entries may carry a topic ID rather than a name, so both are
        // resolved. If any ID is missing, refresh metadata once: the cache may
        // predate the topic. A failed refresh is not fatal here — the affected
        // partitions are reported as UnresolvedTopic errors below.
        let mut name_by_id: HashMap<uuid::Uuid, String> = HashMap::new();
        let mut ids_to_resolve: Vec<uuid::Uuid> = Vec::new();
        let mut seen_ids: HashSet<uuid::Uuid> = HashSet::new();
        for topic_id in entries
            .iter()
            .filter_map(offset_entry_topic_id)
            .chain(errors.iter().filter_map(offset_error_topic_id))
        {
            if seen_ids.insert(topic_id) {
                ids_to_resolve.push(topic_id);
            }
        }
        let mut missing_ids: Vec<uuid::Uuid> = Vec::new();
        for topic_id in ids_to_resolve {
            match self.cluster.metadata().get_topic_name_by_id(topic_id).await {
                Some(name) => {
                    name_by_id.insert(topic_id, name);
                }
                None => missing_ids.push(topic_id),
            }
        }
        if !missing_ids.is_empty() {
            match self.cluster.refresh_metadata().await {
                Ok(()) => {
                    for topic_id in missing_ids {
                        if let Some(name) =
                            self.cluster.metadata().get_topic_name_by_id(topic_id).await
                        {
                            name_by_id.insert(topic_id, name);
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        group_id,
                        "fetch_group_offsets: metadata refresh for unresolved topic IDs failed"
                    );
                }
            }
        }
        // Resolve topic names on v10+ error entries now that the cache has
        // been consulted; unresolved IDs stay as `topic: None` with the ID.
        resolve_offset_error_topic_names(&mut errors, &name_by_id);

        let mut resolved = resolve_group_offsets(
            entries,
            &name_by_id,
            async |topic: String, partition: i32| {
                self.fetch_log_end_offset(&topic, partition).await
            },
        )
        .await;
        // Broker-reported per-partition errors first (response order), then
        // resolution errors (unresolved topic IDs / high-watermark failures).
        errors.extend(resolved.errors);
        resolved.errors = errors;
        Ok(resolved)
    }

    /// Resolve the high-watermark (log-end offset) of a single partition via a
    /// `ListOffsets` request (timestamp `-1`, meaning latest).
    ///
    /// Returns the leader's broker error (as [`KafkaError::BrokerError`]) or
    /// [`KafkaError::PartitionNotFound`] when the leader is unknown, so the
    /// caller can surface why the high-watermark is unavailable.
    async fn fetch_log_end_offset(&self, topic: &str, partition: i32) -> Result<i64> {
        let leader_addr = self
            .cluster
            .metadata()
            .get_partition_leader(topic, partition)
            .await
            .ok_or_else(|| KafkaError::PartitionNotFound(topic.to_string(), partition))?;

        let request = ListOffsetsRequest {
            replica_id: -1,
            isolation_level: 0,
            topics: vec![ListOffsetsTopic {
                name: topic.to_string(),
                partitions: vec![ListOffsetsPartition {
                    partition_index: partition,
                    current_leader_epoch: -1,
                    timestamp: -1,
                }],
            }],
            timeout_ms: 5000,
        };
        let response: ListOffsetsResponse = self
            .cluster
            .send_to_broker::<ListOffsetsRequest, ListOffsetsResponse>(leader_addr, &request)
            .await?;
        for t in &response.topics {
            if t.name == topic
                && let Some(p) = t.partitions.iter().find(|p| p.partition_index == partition)
            {
                if p.error_code != 0 {
                    return Err(KafkaError::BrokerError {
                        operation: format!("list_offsets({topic})"),
                        code: KafkaErrorCode::from_i16(p.error_code),
                        message: format!(
                            "partition {partition} high-watermark lookup was rejected"
                        ),
                    });
                }
                return Ok(p.offset);
            }
        }
        Err(KafkaError::PartitionNotFound(topic.to_string(), partition))
    }
}

/// How an `OffsetFetchResponse` identified a topic.
#[derive(Debug, Clone)]
enum RawTopicRef {
    /// Topic name (OffsetFetch v0-v9).
    Name(String),
    /// Topic ID (OffsetFetch v10+), or nil when the response carried neither
    /// a name nor an ID.
    Id(uuid::Uuid),
}

/// One successfully-fetched committed offset before high-watermark resolution.
#[derive(Debug, Clone)]
struct RawGroupOffset {
    topic: RawTopicRef,
    partition: i32,
    committed_offset: i64,
    metadata: Option<String>,
}

/// Extract committed offsets and per-partition errors from an
/// `OffsetFetchResponse`.
///
/// Pure so it can be unit-tested without a broker. Returns `Err` only for a
/// group-level broker error; per-partition errors and unresolved topic
/// references are returned as [`GroupOffsetError`] values so nothing is
/// dropped and no topic name is fabricated.
///
/// `grouped_layout` must reflect the negotiated API version (`true` for
/// OffsetFetch v8+, `false` for v0-7): a v8+ response with an empty `groups`
/// list is a protocol error (the requested group is missing), whereas a legacy
/// v0-7 response with an empty topic list legitimately means "no committed
/// offsets".
fn extract_group_offset_entries(
    response: &OffsetFetchResponse,
    group_id: &str,
    grouped_layout: bool,
) -> Result<(Vec<RawGroupOffset>, Vec<GroupOffsetError>)> {
    let mut entries = Vec::new();
    let mut errors = Vec::new();

    if grouped_layout {
        // Protocol version 8+ — response layout uses per-group wrappers.
        let mut matched_group = false;
        for group in &response.groups {
            if group.group_id != group_id {
                continue;
            }
            matched_group = true;
            if group.error_code != 0 {
                return Err(KafkaError::GroupError {
                    group_id: group_id.to_string(),
                    error: KafkaErrorCode::from_i16(group.error_code),
                });
            }
            for topic in &group.topics {
                let topic_ref = if !topic.name.is_empty() {
                    RawTopicRef::Name(topic.name.clone())
                } else {
                    // v10+ reports topics by ID; name is empty on the wire.
                    RawTopicRef::Id(topic.topic_id)
                };
                for partition in &topic.partitions {
                    if partition.error_code != 0 {
                        errors.push(GroupOffsetError::Broker {
                            topic: match &topic_ref {
                                RawTopicRef::Name(name) => Some(name.clone()),
                                RawTopicRef::Id(_) => None,
                            },
                            topic_id: match &topic_ref {
                                RawTopicRef::Id(id) if !id.is_nil() => Some(*id),
                                _ => None,
                            },
                            partition: partition.partition_index,
                            error: KafkaErrorCode::from_i16(partition.error_code),
                        });
                        continue;
                    }
                    entries.push(RawGroupOffset {
                        topic: topic_ref.clone(),
                        partition: partition.partition_index,
                        committed_offset: partition.committed_offset,
                        metadata: partition.metadata.clone(),
                    });
                }
            }
        }
        // A v8+ response that omits the requested group is malformed; treating
        // it as "no committed offsets" would silently reset the group's
        // positions.
        if !matched_group {
            return Err(KafkaError::protocol_kind(
                ProtocolFailureKind::InvalidData,
                format!("OffsetFetch v8+ response did not contain group '{group_id}'"),
            ));
        }
    } else {
        // Protocol version 0-7 — flat topic list. An empty list is a valid
        // "no committed offsets" answer.
        if response.error_code != 0 {
            return Err(KafkaError::GroupError {
                group_id: group_id.to_string(),
                error: KafkaErrorCode::from_i16(response.error_code),
            });
        }
        for topic in &response.topics {
            let topic_ref = if topic.name.is_empty() {
                RawTopicRef::Id(uuid::Uuid::nil())
            } else {
                RawTopicRef::Name(topic.name.clone())
            };
            for partition in &topic.partitions {
                if partition.error_code != 0 {
                    errors.push(GroupOffsetError::Broker {
                        topic: match &topic_ref {
                            RawTopicRef::Name(name) => Some(name.clone()),
                            RawTopicRef::Id(_) => None,
                        },
                        topic_id: None,
                        partition: partition.partition_index,
                        error: KafkaErrorCode::from_i16(partition.error_code),
                    });
                    continue;
                }
                entries.push(RawGroupOffset {
                    topic: topic_ref.clone(),
                    partition: partition.partition_index,
                    committed_offset: partition.committed_offset,
                    metadata: partition.metadata.clone(),
                });
            }
        }
    }

    Ok((entries, errors))
}

/// Resolve an [`RawTopicRef`] to a topic name.
///
/// Returns `Err(topic_id)` when the topic was addressed only by ID and the
/// metadata cache does not know it. Callers report that as
/// [`GroupOffsetError::UnresolvedTopic`]; a placeholder name is never
/// invented.
fn resolve_group_offset_topic(
    topic: RawTopicRef,
    name_by_id: &HashMap<uuid::Uuid, String>,
) -> std::result::Result<String, uuid::Uuid> {
    match topic {
        RawTopicRef::Name(name) => Ok(name),
        RawTopicRef::Id(topic_id) => name_by_id.get(&topic_id).cloned().ok_or(topic_id),
    }
}

/// Topic ID carried by a successfully fetched offset entry, if any.
fn offset_entry_topic_id(entry: &RawGroupOffset) -> Option<uuid::Uuid> {
    match &entry.topic {
        RawTopicRef::Id(id) if !id.is_nil() => Some(*id),
        _ => None,
    }
}

/// Topic ID carried by a per-partition broker error entry, if any.
fn offset_error_topic_id(error: &GroupOffsetError) -> Option<uuid::Uuid> {
    match error {
        GroupOffsetError::Broker {
            topic_id: Some(id), ..
        } if !id.is_nil() => Some(*id),
        _ => None,
    }
}

/// Fill in `topic` names on v10+ broker error entries from the resolved ID map.
///
/// Entries whose ID remains unresolved keep `topic: None` and their
/// `topic_id`, so the caller can still identify the partition.
fn resolve_offset_error_topic_names(
    errors: &mut [GroupOffsetError],
    name_by_id: &HashMap<uuid::Uuid, String>,
) {
    for error in errors {
        if let GroupOffsetError::Broker {
            topic, topic_id, ..
        } = error
            && topic.is_none()
            && let Some(id) = topic_id
            && let Some(name) = name_by_id.get(id)
        {
            *topic = Some(name.clone());
        }
    }
}

/// Resolve offsets and high-watermarks from extracted `OffsetFetch` entries.
///
/// `fetch_log_end` is invoked for each resolved topic-partition; when it fails
/// the offset is still returned with `log_end_offset: None` / `lag: None` and
/// a [`GroupOffsetError::LogEndOffset`] entry is recorded. Entries whose topic
/// cannot be resolved are reported as [`GroupOffsetError::UnresolvedTopic`]
/// and omitted from `offsets`.
///
/// Generic over the high-watermark lookup so the failure path can be
/// unit-tested without a broker.
async fn resolve_group_offsets<Fetch>(
    entries: Vec<RawGroupOffset>,
    name_by_id: &HashMap<uuid::Uuid, String>,
    mut fetch_log_end: Fetch,
) -> GroupOffsets
where
    Fetch: AsyncFnMut(String, i32) -> Result<i64>,
{
    let mut offsets = Vec::with_capacity(entries.len());
    let mut errors = Vec::new();
    for entry in entries {
        let topic = match resolve_group_offset_topic(entry.topic, name_by_id) {
            Ok(topic) => topic,
            Err(topic_id) => {
                errors.push(GroupOffsetError::UnresolvedTopic {
                    topic_id,
                    partition: entry.partition,
                });
                continue;
            }
        };

        let metadata = entry.metadata.unwrap_or_default();
        match fetch_log_end(topic.clone(), entry.partition).await {
            Ok(log_end) => {
                let lag = if entry.committed_offset >= 0 {
                    Some((log_end - entry.committed_offset).max(0))
                } else {
                    None
                };
                offsets.push(GroupOffset {
                    topic,
                    partition: entry.partition,
                    committed_offset: entry.committed_offset,
                    log_end_offset: Some(log_end),
                    lag,
                    metadata,
                });
            }
            Err(error) => {
                errors.push(GroupOffsetError::LogEndOffset {
                    topic: topic.clone(),
                    partition: entry.partition,
                    error,
                });
                offsets.push(GroupOffset {
                    topic,
                    partition: entry.partition,
                    committed_offset: entry.committed_offset,
                    log_end_offset: None,
                    lag: None,
                    metadata,
                });
            }
        }
    }
    offsets.sort_by(|a, b| {
        a.topic
            .cmp(&b.topic)
            .then_with(|| a.partition.cmp(&b.partition))
    });
    GroupOffsets { offsets, errors }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::offset_fetch_response::{
        OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
    };

    fn offset_fetch_group(
        topic_name: &str,
        topic_id: uuid::Uuid,
        partitions: Vec<OffsetFetchResponsePartitions>,
    ) -> OffsetFetchResponse {
        OffsetFetchResponse {
            groups: vec![OffsetFetchResponseGroup {
                group_id: "group-a".to_string(),
                topics: vec![OffsetFetchResponseTopics {
                    name: topic_name.to_string(),
                    topic_id,
                    partitions,
                }],
                error_code: 0,
            }],
            ..Default::default()
        }
    }

    fn offset_partition(
        partition_index: i32,
        committed_offset: i64,
        error_code: i16,
    ) -> OffsetFetchResponsePartitions {
        OffsetFetchResponsePartitions {
            partition_index,
            committed_offset,
            committed_leader_epoch: -1,
            metadata: Some("meta".to_string()),
            error_code,
        }
    }

    #[test]
    fn offset_fetch_partition_errors_are_surfaced() {
        let response = offset_fetch_group(
            "orders",
            uuid::Uuid::nil(),
            vec![
                offset_partition(0, 42, 0),
                offset_partition(1, -1, KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION.code()),
            ],
        );

        let (entries, errors) =
            extract_group_offset_entries(&response, "group-a", true).expect("no group-level error");

        assert_eq!(entries.len(), 1, "only successful partitions are offsets");
        assert_eq!(entries[0].partition, 0);
        assert_eq!(entries[0].committed_offset, 42);
        assert!(matches!(
            &entries[0].topic,
            RawTopicRef::Name(name) if name == "orders"
        ));

        assert_eq!(errors.len(), 1, "partition error must not be dropped");
        match &errors[0] {
            GroupOffsetError::Broker {
                topic,
                topic_id,
                partition,
                error,
            } => {
                assert_eq!(topic.as_deref(), Some("orders"));
                assert!(topic_id.is_none());
                assert_eq!(*partition, 1);
                assert_eq!(*error, KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION);
            }
            other => panic!("unexpected error entry: {other:?}"),
        }
    }

    #[test]
    fn offset_fetch_group_error_is_an_error_result() {
        let mut response = offset_fetch_group("orders", uuid::Uuid::nil(), vec![]);
        response.groups[0].error_code = KafkaErrorCode::GROUP_AUTHORIZATION_FAILED.code();

        let result = extract_group_offset_entries(&response, "group-a", true);
        match result {
            Err(KafkaError::GroupError { group_id, error }) => {
                assert_eq!(group_id, "group-a");
                assert_eq!(error, KafkaErrorCode::GROUP_AUTHORIZATION_FAILED);
            }
            other => panic!("expected GroupError, got {other:?}"),
        }
    }

    #[test]
    fn offset_fetch_missing_group_is_a_protocol_error() {
        // A v8+ response for a different group must not be read as "this group
        // has no committed offsets".
        let mut response = offset_fetch_group("orders", uuid::Uuid::nil(), vec![]);
        response.groups[0].group_id = "another-group".to_string();

        let result = extract_group_offset_entries(&response, "group-a", true);
        match result {
            Err(KafkaError::Protocol(failure)) => {
                assert_eq!(failure.kind, ProtocolFailureKind::InvalidData);
                assert!(
                    failure.message.contains("group-a"),
                    "unexpected message: {}",
                    failure.message
                );
            }
            other => panic!("expected Protocol error, got {other:?}"),
        }
    }

    #[test]
    fn unresolved_topic_id_is_reported_without_fabricating_a_name() {
        let topic_id = uuid::Uuid::from_u128(0xdead_beef);
        let response = offset_fetch_group(
            "", // v10+ omits the name on the wire.
            topic_id,
            vec![offset_partition(0, 7, 0)],
        );

        let (entries, errors) =
            extract_group_offset_entries(&response, "group-a", true).expect("no group-level error");
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 1);
        assert!(matches!(
            &entries[0].topic,
            RawTopicRef::Id(id) if *id == topic_id
        ));

        // With an empty metadata cache the ID stays unresolved: the result is an
        // explicit error carrying the ID, never a synthetic "unknown-<uuid>".
        let resolved = resolve_group_offset_topic(entries[0].topic.clone(), &HashMap::new());
        assert_eq!(resolved, Err(topic_id));
        assert!(!format!("{resolved:?}").contains("unknown-"));

        // Once the metadata cache knows the ID, the real name is used.
        let names = HashMap::from([(topic_id, "orders".to_string())]);
        let resolved = resolve_group_offset_topic(entries[0].topic.clone(), &names);
        assert_eq!(resolved.as_deref(), Ok("orders"));
    }

    #[test]
    fn offset_fetch_empty_groups_depends_on_negotiated_layout() {
        // A v8+ response with no group wrapper is malformed; treating it as
        // "no committed offsets" would silently reset the group's positions.
        let v8_empty = OffsetFetchResponse::default();
        let result = extract_group_offset_entries(&v8_empty, "group-a", true);
        assert!(
            matches!(result, Err(KafkaError::Protocol(_))),
            "v8+ empty groups must be a protocol error, got {result:?}"
        );

        // A legacy (v0-7) response with no topics legitimately means the group
        // has no committed offsets.
        let legacy_empty = OffsetFetchResponse::default();
        let (entries, errors) = extract_group_offset_entries(&legacy_empty, "group-a", false)
            .expect("legacy empty response means no offsets");
        assert!(entries.is_empty());
        assert!(errors.is_empty());
    }

    #[test]
    fn offset_fetch_v10_error_entries_resolve_topic_names() {
        let topic_id = uuid::Uuid::from_u128(0xfeed);
        let response = offset_fetch_group(
            "", // v10+ omits the name on the wire.
            topic_id,
            vec![offset_partition(
                2,
                -1,
                KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION.code(),
            )],
        );

        let (entries, mut errors) =
            extract_group_offset_entries(&response, "group-a", true).expect("no group error");
        assert!(entries.is_empty());
        assert_eq!(errors.len(), 1);
        match &errors[0] {
            GroupOffsetError::Broker {
                topic,
                topic_id: error_topic_id,
                partition,
                error,
            } => {
                assert!(topic.is_none(), "name is unknown before metadata lookup");
                assert_eq!(*error_topic_id, Some(topic_id));
                assert_eq!(*partition, 2);
                assert_eq!(*error, KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION);
            }
            other => panic!("unexpected error entry: {other:?}"),
        }

        // Unresolved: the entry keeps topic_id and stays without a name.
        resolve_offset_error_topic_names(&mut errors, &HashMap::new());
        match &errors[0] {
            GroupOffsetError::Broker {
                topic,
                topic_id: id,
                ..
            } => {
                assert!(topic.is_none());
                assert_eq!(*id, Some(topic_id));
            }
            other => panic!("unexpected error entry: {other:?}"),
        }

        // Resolved: the entry gains the real topic name, never a placeholder.
        let names = HashMap::from([(topic_id, "orders".to_string())]);
        resolve_offset_error_topic_names(&mut errors, &names);
        match &errors[0] {
            GroupOffsetError::Broker {
                topic,
                topic_id: id,
                ..
            } => {
                assert_eq!(topic.as_deref(), Some("orders"));
                assert_eq!(*id, Some(topic_id));
            }
            other => panic!("unexpected error entry: {other:?}"),
        }
    }

    #[tokio::test]
    async fn resolve_group_offsets_records_log_end_failure_and_lag_semantics() {
        let entries = vec![
            RawGroupOffset {
                topic: RawTopicRef::Name("orders".to_string()),
                partition: 0,
                committed_offset: 10,
                metadata: None,
            },
            RawGroupOffset {
                topic: RawTopicRef::Name("orders".to_string()),
                partition: 1,
                committed_offset: -1, // no committed offset: valid, lag unknown
                metadata: None,
            },
            RawGroupOffset {
                topic: RawTopicRef::Name("orders".to_string()),
                partition: 2,
                committed_offset: 4,
                metadata: Some("p2".to_string()),
            },
        ];

        let offsets = resolve_group_offsets(entries, &HashMap::new(), async |_topic, partition| {
            match partition {
                0 => Ok(25),
                1 => Ok(5),
                _ => Err(KafkaError::BrokerError {
                    operation: "list_offsets(orders)".to_string(),
                    code: KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
                    message: "leader unavailable".to_string(),
                }),
            }
        })
        .await;

        assert_eq!(offsets.len(), 3);
        // p0: committed 10, log end 25 -> lag 15.
        assert_eq!(offsets.offsets[0].partition, 0);
        assert_eq!(offsets.offsets[0].log_end_offset, Some(25));
        assert_eq!(offsets.offsets[0].lag, Some(15));
        // p1: no committed offset (-1) -> log end known, lag unknown.
        assert_eq!(offsets.offsets[1].partition, 1);
        assert_eq!(offsets.offsets[1].committed_offset, -1);
        assert_eq!(offsets.offsets[1].log_end_offset, Some(5));
        assert_eq!(offsets.offsets[1].lag, None);
        // p2: ListOffsets failed -> offset kept, log end and lag unknown, error surfaced.
        assert_eq!(offsets.offsets[2].partition, 2);
        assert_eq!(offsets.offsets[2].committed_offset, 4);
        assert_eq!(offsets.offsets[2].log_end_offset, None);
        assert_eq!(offsets.offsets[2].lag, None);
        assert_eq!(offsets.offsets[2].metadata, "p2");

        assert_eq!(offsets.errors.len(), 1);
        match &offsets.errors[0] {
            GroupOffsetError::LogEndOffset {
                topic,
                partition,
                error,
            } => {
                assert_eq!(topic, "orders");
                assert_eq!(*partition, 2);
                assert!(matches!(
                    error,
                    KafkaError::BrokerError { code, .. }
                        if *code == KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
                ));
            }
            other => panic!("unexpected error entry: {other:?}"),
        }
    }
}
