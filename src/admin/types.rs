//! Public data types returned by the admin API.

use std::net::SocketAddr;
use std::ops::Deref;

use crate::error::{KafkaError, KafkaErrorCode};

// ===========================================================================
// Admin DTOs (lightweight, user-facing types)
// ===========================================================================

/// Specification for creating a new topic.
#[derive(Debug, Clone)]
pub struct NewTopic {
    /// Topic name (required).
    pub name: String,
    /// Number of partitions.
    ///
    /// Ignored when [`replica_assignments`](Self::replica_assignments) is set:
    /// [`AdminClient::create_topics`](crate::admin::AdminClient::create_topics) sends `-1` for this field in that case
    /// (a Kafka requirement), regardless of the value stored here.
    pub num_partitions: i32,
    /// Replication factor.
    ///
    /// Ignored when [`replica_assignments`](Self::replica_assignments) is set:
    /// [`AdminClient::create_topics`](crate::admin::AdminClient::create_topics) sends `-1` for this field in that case
    /// (a Kafka requirement), regardless of the value stored here.
    pub replication_factor: i16,
    /// Optional per-partition replica assignments.
    ///
    /// When specified, the explicit assignments define the partition count and
    /// replicas; [`AdminClient::create_topics`](crate::admin::AdminClient::create_topics) sends `num_partitions = -1` and
    /// `replication_factor = -1` as required by Kafka, so callers do not need
    /// to pass `-1` themselves (the `num_partitions`/`replication_factor`
    /// values are ignored either way).
    pub replica_assignments: Option<Vec<Vec<i32>>>,
    /// Optional topic-level configs (e.g. `("retention.ms", "86400000")`).
    pub configs: Vec<(String, String)>,
}

impl NewTopic {
    /// Create a new topic with the given name, partition count, and
    /// replication factor.
    pub fn new(name: impl Into<String>, num_partitions: i32, replication_factor: i16) -> Self {
        Self {
            name: name.into(),
            num_partitions,
            replication_factor,
            replica_assignments: None,
            configs: Vec::new(),
        }
    }

    /// Set a topic-level configuration.
    pub fn with_config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.configs.push((key.into(), value.into()));
        self
    }

    /// Use custom partition replica assignments instead of a uniform
    /// replication factor.
    ///
    /// The partition count is `assignments.len()` and each entry lists the
    /// broker ids holding that partition's replicas. When set,
    /// `num_partitions` and `replication_factor` are ignored by
    /// [`AdminClient::create_topics`](crate::admin::AdminClient::create_topics), which sends `-1` for both as Kafka
    /// requires.
    pub fn with_replica_assignments(mut self, assignments: Vec<Vec<i32>>) -> Self {
        self.replica_assignments = Some(assignments);
        self
    }
}

/// Result of a topic create/delete operation.
#[derive(Debug, Clone)]
pub struct AdminTopicResult {
    /// Topic name.
    pub name: String,
    /// Error code (0 = success).
    pub error_code: KafkaErrorCode,
    /// Error message, if any.
    pub error_message: Option<String>,
}

impl AdminTopicResult {
    /// Returns `true` if the operation succeeded for this topic.
    pub fn is_success(&self) -> bool {
        self.error_code.is_ok()
    }

    /// Returns `true` if the topic already existed.
    pub fn already_exists(&self) -> bool {
        self.error_code == KafkaErrorCode::TOPIC_ALREADY_EXISTS
    }
}

/// Summary of a topic (from `list_topics`).
#[derive(Debug, Clone)]
pub struct AdminTopic {
    /// Topic name.
    pub name: String,
    /// Whether this is an internal topic (e.g. `__consumer_offsets`).
    pub internal: bool,
    /// Number of partitions.
    pub partitions: usize,
}

/// Detailed per-partition info (from `describe_topics`).
#[derive(Debug, Clone)]
pub struct AdminPartitionInfo {
    /// Partition index.
    pub partition: i32,
    /// Leader broker ID.
    pub leader_id: i32,
    /// Replica broker IDs.
    pub replicas: Vec<i32>,
    /// In-sync replica broker IDs.
    pub isr: Vec<i32>,
}

/// Detailed topic description (from `describe_topics`).
#[derive(Debug, Clone)]
pub struct AdminTopicDescription {
    /// Topic name.
    pub name: String,
    /// Broker-reported error code (`NONE` when the topic exists).
    ///
    /// Common values are `UNKNOWN_TOPIC_OR_PARTITION` for a missing topic and
    /// `TOPIC_AUTHORIZATION_FAILED` when the caller may not describe it. The
    /// remaining fields are empty in that case.
    pub error_code: KafkaErrorCode,
    /// Whether this is an internal topic.
    pub internal: bool,
    /// Per-partition details.
    pub partitions: Vec<AdminPartitionInfo>,
}

/// A broker in the cluster.
#[derive(Debug, Clone)]
pub struct AdminBroker {
    /// Broker ID.
    pub id: i32,
    /// Hostname.
    pub host: String,
    /// Port.
    pub port: i32,
    /// Socket address.
    pub addr: Option<SocketAddr>,
}

/// Cluster summary.
#[derive(Debug, Clone)]
pub struct AdminClusterInfo {
    /// Cluster ID (if available).
    pub cluster_id: Option<String>,
    /// Current controller broker ID.
    pub controller_id: Option<i32>,
    /// All brokers in the cluster.
    pub brokers: Vec<AdminBroker>,
}

/// Consumer group listing entry.
#[derive(Debug, Clone)]
pub struct AdminGroup {
    /// Group ID.
    pub group_id: String,
    /// Protocol type (e.g. "consumer").
    pub protocol_type: String,
    /// Group state (e.g. "Stable", "Empty"), when reported by the broker.
    pub state: String,
}

/// Consumer group member.
#[derive(Debug, Clone)]
pub struct AdminGroupMember {
    /// Member ID.
    pub member_id: String,
    /// Client ID.
    pub client_id: String,
    /// Client host.
    pub client_host: String,
}

/// A broker that failed to answer a cluster-wide admin query.
///
/// Used by [`GroupList::errors`]; the original error (transport error or
/// broker-reported [`KafkaError::BrokerError`]) is preserved together with the
/// broker address.
#[derive(Debug, Clone)]
pub struct AdminBrokerError {
    /// Broker address (`host:port`).
    pub addr: String,
    /// Error reported by the broker or the transport layer.
    pub error: KafkaError,
}

/// Result of [`AdminClient::list_groups`](crate::admin::AdminClient::list_groups).
///
/// Dereferences to `[AdminGroup]`, so slice-style access (`.iter()`,
/// `.len()`, indexing) keeps working. When [`GroupList::errors`] is non-empty
/// the listing is incomplete: the brokers in `errors` could not be queried.
#[derive(Debug, Clone, Default)]
pub struct GroupList {
    /// Groups collected from the brokers that answered.
    pub groups: Vec<AdminGroup>,
    /// Brokers that failed to answer; non-empty means the listing is
    /// incomplete.
    pub errors: Vec<AdminBrokerError>,
}

impl GroupList {
    /// Returns `true` when no groups were collected.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Number of groups collected.
    pub fn len(&self) -> usize {
        self.groups.len()
    }

    /// Returns `true` when every broker answered.
    pub fn is_complete(&self) -> bool {
        self.errors.is_empty()
    }

    /// Consumes the wrapper and returns the collected groups.
    pub fn into_groups(self) -> Vec<AdminGroup> {
        self.groups
    }
}

impl Deref for GroupList {
    type Target = [AdminGroup];

    fn deref(&self) -> &Self::Target {
        &self.groups
    }
}

impl<'a> IntoIterator for &'a GroupList {
    type Item = &'a AdminGroup;
    type IntoIter = std::slice::Iter<'a, AdminGroup>;

    fn into_iter(self) -> Self::IntoIter {
        self.groups.iter()
    }
}

impl IntoIterator for GroupList {
    type Item = AdminGroup;
    type IntoIter = std::vec::IntoIter<AdminGroup>;

    fn into_iter(self) -> Self::IntoIter {
        self.groups.into_iter()
    }
}

/// A committed offset for a single topic-partition of a consumer group.
///
/// Returned inside [`GroupOffsets`] by [`AdminClient::fetch_group_offsets`](crate::admin::AdminClient::fetch_group_offsets).
/// `log_end_offset` and `lag` are resolved from the partition's
/// high-watermark; they are `None` when the high-watermark could not be
/// determined (e.g. the topic was deleted after the offset was committed), in
/// which case a [`GroupOffsetError::LogEndOffset`] entry is also present in
/// [`GroupOffsets::errors`].
#[derive(Debug, Clone)]
pub struct GroupOffset {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Last committed offset for the partition.
    ///
    /// `-1` means the broker has no committed offset stored for this
    /// partition; it is a normal value, not an error (the entry is still
    /// returned with `log_end_offset` resolved when possible and `lag: None`).
    pub committed_offset: i64,
    /// High-watermark (log-end offset) of the partition, when known.
    pub log_end_offset: Option<i64>,
    /// Lag = `log_end_offset - committed_offset` (clamped to `>= 0`), when
    /// both values are known.
    pub lag: Option<i64>,
    /// Partition metadata string committed alongside the offset.
    pub metadata: String,
}

/// Failure to fetch or resolve one topic-partition of a group's offsets.
///
/// Reported by [`AdminClient::fetch_group_offsets`](crate::admin::AdminClient::fetch_group_offsets) through
/// [`GroupOffsets::errors`] so that a failed lookup is never mistaken for
/// "this partition has no committed offset".
#[derive(Debug, Clone)]
pub enum GroupOffsetError {
    /// The broker returned an error for this topic-partition.
    Broker {
        /// Topic name, when the response identified the topic by name or the
        /// topic ID was resolved through the metadata cache (v10+).
        topic: Option<String>,
        /// Topic ID, when the response identified the topic by ID.
        topic_id: Option<uuid::Uuid>,
        /// Partition index.
        partition: i32,
        /// Broker-reported error code.
        error: KafkaErrorCode,
    },
    /// The response identified the topic only by ID (OffsetFetch v10+) and
    /// the metadata cache could not map it to a name, so the partition could
    /// not be attributed. `topic_id` is nil when the response carried neither
    /// a topic name nor a topic ID.
    UnresolvedTopic {
        /// Topic ID reported by the broker, or nil when absent.
        topic_id: uuid::Uuid,
        /// Partition index.
        partition: i32,
    },
    /// The committed offset was fetched but the partition's high-watermark
    /// could not be resolved. The corresponding [`GroupOffset`] is still
    /// returned, with `log_end_offset` and `lag` set to `None`.
    LogEndOffset {
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: i32,
        /// Error returned while resolving the high-watermark.
        error: KafkaError,
    },
}

/// Result of [`AdminClient::fetch_group_offsets`](crate::admin::AdminClient::fetch_group_offsets).
///
/// Dereferences to `[GroupOffset]`, so slice-style access (`.iter()`,
/// `.len()`, indexing) keeps working for callers that only care about the
/// successfully fetched offsets.
#[derive(Debug, Clone, Default)]
pub struct GroupOffsets {
    /// Committed offsets that were fetched successfully.
    pub offsets: Vec<GroupOffset>,
    /// Per-partition failures encountered while fetching or resolving.
    pub errors: Vec<GroupOffsetError>,
}

impl GroupOffsets {
    /// Returns `true` when no offset could be fetched.
    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// Number of successfully fetched offsets.
    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    /// Returns `true` when every requested topic-partition was resolved.
    pub fn is_complete(&self) -> bool {
        self.errors.is_empty()
    }

    /// Consumes the wrapper and returns the successfully fetched offsets.
    pub fn into_offsets(self) -> Vec<GroupOffset> {
        self.offsets
    }
}

impl Deref for GroupOffsets {
    type Target = [GroupOffset];

    fn deref(&self) -> &Self::Target {
        &self.offsets
    }
}

impl<'a> IntoIterator for &'a GroupOffsets {
    type Item = &'a GroupOffset;
    type IntoIter = std::slice::Iter<'a, GroupOffset>;

    fn into_iter(self) -> Self::IntoIter {
        self.offsets.iter()
    }
}

impl IntoIterator for GroupOffsets {
    type Item = GroupOffset;
    type IntoIter = std::vec::IntoIter<GroupOffset>;

    fn into_iter(self) -> Self::IntoIter {
        self.offsets.into_iter()
    }
}

/// Consumer group detailed description.
#[derive(Debug, Clone)]
pub struct AdminGroupDescription {
    /// Group ID.
    pub group_id: String,
    /// Broker-reported error code (`NONE` when the group exists).
    pub error_code: KafkaErrorCode,
    /// Error detail when available.
    ///
    /// Set for local failures (coordinator lookup / request failure) and for
    /// broker errors that carry a message (DescribeGroups v6+); `None`
    /// otherwise. `state`, `protocol_type` and `members` are empty when
    /// `error_code` is not `NONE`.
    pub error_message: Option<String>,
    /// Group state (e.g. "Stable", "PreparingRebalance").
    pub state: String,
    /// Protocol type (e.g. "consumer").
    pub protocol_type: String,
    /// Members of the group and their assignments.
    pub members: Vec<AdminGroupMember>,
}

/// Specification for committing a partition offset.
#[derive(Debug, Clone)]
pub struct OffsetCommitSpec {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Offset to commit (-1 = latest, -2 = earliest, or a specific offset).
    pub offset: i64,
    /// Optional metadata string.
    pub metadata: Option<String>,
}

// ===========================================================================
// Configuration, record and offset-commit DTOs
// ===========================================================================

/// A broker/topic configuration entry.
#[derive(Debug, Clone)]
pub struct ConfigEntry {
    pub name: String,
    pub value: Option<String>,
}

/// Per-partition result of [`AdminClient::delete_records`](crate::admin::AdminClient::delete_records).
#[derive(Debug, Clone)]
pub struct DeleteRecordsResult {
    /// Partition index.
    pub partition: i32,
    /// Resulting low watermark, or `-1` when the request did not complete.
    pub low_watermark: i64,
    /// Broker-reported error code, or a proxy code derived from a local
    /// failure (`LEADER_NOT_AVAILABLE` when no leader is known,
    /// `REQUEST_TIMED_OUT` / `NETWORK_EXCEPTION` for transport failures,
    /// `UNKNOWN_SERVER_ERROR` when the broker response omitted the partition).
    pub error_code: KafkaErrorCode,
    /// Detail for locally detected failures (unknown leader, transport error,
    /// missing response entry). `None` for broker-reported errors because the
    /// `DeleteRecords` response carries no per-partition message.
    pub error_message: Option<String>,
}

/// Per-partition result of [`AdminClient::commit_offsets`](crate::admin::AdminClient::commit_offsets).
#[derive(Debug, Clone)]
pub struct OffsetCommitResult {
    /// Topic name, when it could be resolved from the response or the request.
    ///
    /// Always `Some` for locally generated results (unknown topic, missing
    /// response entry) and for protocol v10+ responses whose topic ID was sent
    /// in the request; `None` only when the broker response carried neither a
    /// name nor a resolvable topic ID.
    pub topic: Option<String>,
    /// Topic ID reported by the broker (OffsetCommit v10+ only); `None` for
    /// locally generated results (unknown topic / missing response entry) and
    /// for legacy response layouts.
    pub topic_id: Option<uuid::Uuid>,
    /// Partition index.
    pub partition: i32,
    /// Broker-reported error code for this partition, or a locally generated
    /// code: `UNKNOWN_TOPIC_ID` when the topic ID could not be resolved before
    /// sending, or `UNKNOWN_SERVER_ERROR` when the response omitted the
    /// partition.
    pub error_code: KafkaErrorCode,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_offsets_and_group_list_support_owned_iteration() {
        let offsets = GroupOffsets {
            offsets: vec![GroupOffset {
                topic: "orders".to_string(),
                partition: 0,
                committed_offset: 5,
                log_end_offset: Some(10),
                lag: Some(5),
                metadata: String::new(),
            }],
            errors: vec![GroupOffsetError::UnresolvedTopic {
                topic_id: uuid::Uuid::nil(),
                partition: 1,
            }],
        };
        assert!(!offsets.is_complete());
        assert_eq!(offsets.iter().count(), 1);
        let owned: Vec<_> = offsets.into_iter().collect();
        assert_eq!(owned.len(), 1);
        assert_eq!(owned[0].topic, "orders");

        let list = GroupList {
            groups: vec![AdminGroup {
                group_id: "g".to_string(),
                protocol_type: "consumer".to_string(),
                state: "Empty".to_string(),
            }],
            errors: vec![AdminBrokerError {
                addr: "b1:9092".to_string(),
                error: KafkaError::RequestTimeout,
            }],
        };
        assert!(!list.is_complete());
        assert_eq!(list.iter().count(), 1);
        let owned: Vec<_> = list.into_iter().collect();
        assert_eq!(owned.len(), 1);
        assert_eq!(owned[0].group_id, "g");
    }
}
