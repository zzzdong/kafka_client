//! Admin client — cluster management and inspection.
//!
//! Provides a high-level API for administrative operations against a
//! Kafka cluster. Created via [`Client::admin()`](crate::Client::admin).
//!
//! # Error handling convention
//!
//! Every admin operation returns [`Result`]. `Err` is reserved for failures
//! that prevent the operation from being attempted or whose outcome cannot be
//! represented at all: transport errors, routing failures (for example no
//! known controller or group coordinator), and malformed responses.
//!
//! Operations that act on several resources report the broker's per-resource
//! outcome inside the returned value (one entry per topic, ACL, partition,
//! ...), so partial success is visible and one bad resource does not hide the
//! others. Those methods do not convert a per-resource broker error into an
//! `Err`; inspect each item's `error_code` (or, for group offsets, the
//! [`GroupOffsets::errors`] list). Single-resource operations return the
//! broker error as `Err` ([`KafkaError::BrokerError`] or a dedicated variant).
//! Cluster-wide listings whose per-broker failures are expected return an
//! error list alongside the partial result ([`GroupList::errors`]).
//!
//! # Mutations, retries and recovery
//!
//! Read-only operations (`Metadata`, `DescribeConfigs`, `DescribeAcls`,
//! `ListGroups`, `DescribeGroups`, `FindCoordinator`, `OffsetFetch`,
//! `ListOffsets`) are safe to replay, so they use the retrying transport
//! helpers (`send_to_any_broker` / `send_to_broker`).
//!
//! Mutations are sent **exactly once** per attempt via
//! `send_to_broker_once`: a transport failure, protocol/correlation error or
//! disconnect is never replayed on the same or another connection, because
//! the mutation may already have been applied. Concretely:
//!
//! - **Controller mutations** — `CreateTopics`, `DeleteTopics`, `CreateAcls`,
//!   `DeleteAcls`, `AlterConfigs` — are routed to the broker the metadata
//!   cache identifies as the controller (`CreateTopics`/`DeleteTopics`
//!   require the controller; the ACL and config APIs prefer it and fall back
//!   to any known broker for the first attempt if the controller is unknown).
//!   The only retry is a bounded re-send after **every** item in the response
//!   reported `NOT_CONTROLLER` (a non-empty all-`NOT_CONTROLLER` response
//!   proves the addressed broker rejected the whole request without applying
//!   it). Mixed responses are never retried because some item may have been
//!   applied. Before each retry the metadata cache is refreshed so the next
//!   attempt targets the current controller. `CreateTopics`/`DeleteTopics`
//!   retry up to 5 attempts; ACL and config mutations retry once.
//! - **Coordinator/leader mutations** — `commit_offsets` /
//!   `reset_group_offsets` (group coordinator, value-idempotent; retried only
//!   on `UNKNOWN_TOPIC_ID` after refreshing metadata), `delete_group` (group
//!   coordinator) and `delete_records` (partition leaders) — are sent once to
//!   the resolved target. Partitions that failed are reported in the result
//!   (with [`DeleteRecordsResult::error_code`] /
//!   [`OffsetCommitResult::error_code`]); completed partitions are kept.
//!
//! If a mutation attempt fails at the transport/routing layer, admin performs
//! a **best-effort metadata refresh** (logged if it fails) and returns the
//! original error unchanged. It never retries the mutation itself. Recovery is
//! the caller's decision: re-read cluster state to see whether the change was
//! applied (`list_topics` / `describe_topics` / `describe_configs` /
//! `list_groups`), then retry explicitly — for example `CreateTopics`
//! tolerates `TOPIC_ALREADY_EXISTS`, `DeleteTopics` of an already-deleted
//! topic reports `UNKNOWN_TOPIC_OR_PARTITION`, and offset commits are
//! value-idempotent. The controller address is also refreshed when the
//! metadata cache is expired or missing the controller, so a later call routes
//! to the new controller.
//!
//! # Breaking changes in 0.10
//!
//! - [`AdminClient::fetch_group_offsets`] returns [`GroupOffsets`] instead of
//!   `Vec<GroupOffset>`; `GroupOffsets` dereferences to `[GroupOffset]`, so
//!   `.iter()` / `.len()` keep working, while errors are available through
//!   `.errors` and both borrowed and owned iteration are supported. Partition
//!   and topic-ID resolution errors are no longer silently skipped, topic
//!   names are never fabricated, and the OffsetFetch response layout is
//!   selected from the negotiated API version (v8+ empty `groups` becomes a
//!   protocol error instead of "no committed offsets").
//! - [`GroupOffset::log_end_offset`] and [`GroupOffset::lag`] are `Option<i64>`
//!   (`None` when the high-watermark could not be resolved) instead of `-1`.
//! - [`AdminClient::get_broker_config`] returns `Result<Option<usize>>` so
//!   that an unreachable or failing broker is distinguishable from an unset
//!   configuration key. `Ok(None)` now means every broker answered cleanly and
//!   none exposed the key; any per-broker failure, empty `DescribeConfigs`
//!   result, or unreachable broker is an `Err` when no value was found.
//! - [`AdminClient::commit_offsets`] and [`AdminClient::reset_group_offsets`]
//!   return per-partition [`OffsetCommitResult`]s; partial failures are
//!   reported per partition instead of aborting on the first error. Topics
//!   whose ID cannot be resolved are never sent with a nil topic ID: their
//!   partitions are reported locally as `UNKNOWN_TOPIC_ID` with the requested
//!   topic name preserved.
//! - [`AdminTopicDescription`] and [`AdminGroupDescription`] carry the
//!   broker-reported `error_code` for the described resource;
//!   [`AdminGroupDescription`] also carries `error_message` and a failed
//!   coordinator lookup only affects that group's entry (the remaining groups
//!   are still described).
//! - [`AdminClient::list_groups`] returns [`GroupList`] (`groups` +
//!   `errors`) instead of `Vec<AdminGroup>`; partial broker failures are
//!   reported in `errors` instead of only in logs, and all-broker failure is
//!   [`KafkaError::NoBrokerAvailable`].
//! - [`DeleteRecordsResult`] gains `error_message`, and `delete_records`
//!   reports unknown leaders, transport failures and missing response entries
//!   per partition while keeping results for partitions that completed.
//! - Mutations are no longer replayed on transport/protocol errors and the ACL
//!   / config mutations are controller-routed (single send, retried once only
//!   on an all-`NOT_CONTROLLER` response); see "Mutations, retries and
//!   recovery" above.
//! - Group coordinator lookup failures now surface as
//!   [`KafkaError::GroupError`] carrying the broker's original error code
//!   (previously a generic [`KafkaError::NoCoordinator`]); transport errors
//!   are propagated unchanged, and retryable coordinator codes
//!   (`COORDINATOR_LOAD_IN_PROGRESS`, `COORDINATOR_NOT_AVAILABLE`,
//!   `NOT_COORDINATOR`, ...) are retried with backoff.
//!
//! # Breaking changes in 0.11
//!
//! - `KafkaError::AdminError` was unified into the generic broker-layer
//!   [`KafkaError::BrokerError`] `{ operation, code, message }`; the fields and
//!   semantics are unchanged (see [`KafkaError`] for the layered error model
//!   and the central retryability policy).
//! - A malformed `OffsetFetch` response (missing group/topic) is now a
//!   structured [`KafkaError::Protocol`] failure carrying
//!   [`crate::ProtocolFailureKind::InvalidData`] instead of a bare string.
//! - Transport failures keep their structured I/O kind and source chain
//!   ([`KafkaError::Io`] / [`KafkaError::TlsError`]); coordinator DNS failures
//!   are [`KafkaError::Io`] with context rather than a string-formatted error.
//!
//! # Example
//!
//! ```ignore
//! use kafka_client::{Client, admin::NewTopic};
//!
//! let client = Client::builder(vec!["localhost:9092".to_string()])
//!     .build().await?;
//! let admin = client.admin();
//!
//! // Create a topic
//! admin.create_topic(&NewTopic::new("orders", 3, 3)).await?;
//!
//! // List all topics
//! let topics = admin.list_topics().await?;
//! for t in &topics { println!("{}", t.name); }
//!
//! // Describe the cluster
//! let cluster = admin.describe_cluster().await?;
//! println!("{} brokers, controller: {:?}", cluster.brokers.len(), cluster.controller_id);
//! ```

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use tokio::net;

use crate::cluster::ClusterClient;
use crate::error::{
    BrokerConnError, BrokerConnErrors, KafkaError, KafkaErrorCode, ProtocolFailureKind, Result,
    UNKNOWN_SERVER_ERROR,
};

use crate::protocol::alter_configs_request::{
    AlterConfigsRequest, AlterConfigsResource, AlterableConfig,
};
use crate::protocol::alter_configs_response::AlterConfigsResponse;
use crate::protocol::create_acls_request::{AclCreation, CreateAclsRequest};
use crate::protocol::create_acls_response::CreateAclsResponse;
use crate::protocol::delete_acls_request::{DeleteAclsFilter, DeleteAclsRequest};
use crate::protocol::delete_acls_response::DeleteAclsResponse;
use crate::protocol::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic,
};
use crate::protocol::delete_records_response::DeleteRecordsResponse;
use crate::protocol::describe_acls_request::DescribeAclsRequest;
use crate::protocol::describe_acls_response::DescribeAclsResponse;
use crate::protocol::describe_configs_request::{DescribeConfigsRequest, DescribeConfigsResource};
use crate::protocol::describe_configs_response::DescribeConfigsResponse;
use crate::protocol::{
    CreateTopicsRequest, CreateTopicsResponse, DeleteGroupsRequest, DeleteGroupsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse, DescribeGroupsRequest, DescribeGroupsResponse,
    FindCoordinatorRequest, FindCoordinatorResponse, ListGroupsRequest, ListGroupsResponse,
    ListOffsetsPartition, ListOffsetsRequest, ListOffsetsResponse, ListOffsetsTopic,
    MetadataRequest, MetadataResponse, MetadataResponseTopic, OffsetCommitRequest,
    OffsetCommitResponse, OffsetFetchRequest, OffsetFetchRequestGroup, OffsetFetchResponse,
    create_topics_request::{CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig},
    delete_topics_request::DeleteTopicState,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
};
use kafka_client_protocol::{Request, Response};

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
    /// [`AdminClient::create_topics`] sends `-1` for this field in that case
    /// (a Kafka requirement), regardless of the value stored here.
    pub num_partitions: i32,
    /// Replication factor.
    ///
    /// Ignored when [`replica_assignments`](Self::replica_assignments) is set:
    /// [`AdminClient::create_topics`] sends `-1` for this field in that case
    /// (a Kafka requirement), regardless of the value stored here.
    pub replication_factor: i16,
    /// Optional per-partition replica assignments.
    ///
    /// When specified, the explicit assignments define the partition count and
    /// replicas; [`AdminClient::create_topics`] sends `num_partitions = -1` and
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
    /// [`AdminClient::create_topics`], which sends `-1` for both as Kafka
    /// requires.
    pub fn with_replica_assignments(mut self, assignments: Vec<Vec<i32>>) -> Self {
        self.replica_assignments = Some(assignments);
        self
    }
}

/// Build the `CreatableTopic` wire DTO for a [`NewTopic`].
///
/// Kafka requires `num_partitions = -1` and `replication_factor = -1` whenever
/// explicit `assignments` are present. The wire values are therefore derived
/// here from `replica_assignments` instead of trusting the caller to pass `-1`:
/// any `num_partitions`/`replication_factor` on `NewTopic` is ignored for
/// assignment-based creation.
fn creatable_topic(topic: &NewTopic) -> CreatableTopic {
    let has_assignments = topic.replica_assignments.is_some();
    let assignments: Vec<CreatableReplicaAssignment> = topic
        .replica_assignments
        .as_ref()
        .map(|a| {
            a.iter()
                .enumerate()
                .map(|(idx, ids)| CreatableReplicaAssignment {
                    partition_index: idx as i32,
                    broker_ids: ids.clone(),
                })
                .collect()
        })
        .unwrap_or_default();

    let configs: Vec<CreatableTopicConfig> = topic
        .configs
        .iter()
        .map(|(k, v)| CreatableTopicConfig {
            name: k.clone(),
            value: Some(v.clone()),
        })
        .collect();

    CreatableTopic {
        name: topic.name.clone(),
        // Kafka rejects manual replica assignments unless both fields are -1.
        num_partitions: if has_assignments {
            -1
        } else {
            topic.num_partitions
        },
        replication_factor: if has_assignments {
            -1
        } else {
            topic.replication_factor
        },
        assignments,
        configs,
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

/// Result of [`AdminClient::list_groups`].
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
/// Returned inside [`GroupOffsets`] by [`AdminClient::fetch_group_offsets`].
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
/// Reported by [`AdminClient::fetch_group_offsets`] through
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

/// Result of [`AdminClient::fetch_group_offsets`].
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
// ACL types (Kafka AclBinding / AclBindingFilter)
// ===========================================================================

/// Kafka ACL resource types (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclResourceType {
    Unknown,
    Any,
    Topic,
    Group,
    Cluster,
    TransactionalId,
    DelegationToken,
    User,
}

impl AclResourceType {
    pub fn as_i8(self) -> i8 {
        match self {
            AclResourceType::Unknown => 0,
            AclResourceType::Any => 1,
            AclResourceType::Topic => 2,
            AclResourceType::Group => 3,
            AclResourceType::Cluster => 4,
            AclResourceType::TransactionalId => 5,
            AclResourceType::DelegationToken => 6,
            AclResourceType::User => 7,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclResourceType::Any,
            2 => AclResourceType::Topic,
            3 => AclResourceType::Group,
            4 => AclResourceType::Cluster,
            5 => AclResourceType::TransactionalId,
            6 => AclResourceType::DelegationToken,
            7 => AclResourceType::User,
            _ => AclResourceType::Unknown,
        }
    }
}

/// Kafka ACL operations (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclOperation {
    Unknown,
    Any,
    All,
    Read,
    Write,
    Create,
    Delete,
    Alter,
    Describe,
    ClusterAction,
    DescribeConfigs,
    AlterConfigs,
    IdempotentWrite,
}

impl AclOperation {
    pub fn as_i8(self) -> i8 {
        match self {
            AclOperation::Unknown => 0,
            AclOperation::Any => 1,
            AclOperation::All => 2,
            AclOperation::Read => 3,
            AclOperation::Write => 4,
            AclOperation::Create => 5,
            AclOperation::Delete => 6,
            AclOperation::Alter => 7,
            AclOperation::Describe => 8,
            AclOperation::ClusterAction => 9,
            AclOperation::DescribeConfigs => 10,
            AclOperation::AlterConfigs => 11,
            AclOperation::IdempotentWrite => 12,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclOperation::Any,
            2 => AclOperation::All,
            3 => AclOperation::Read,
            4 => AclOperation::Write,
            5 => AclOperation::Create,
            6 => AclOperation::Delete,
            7 => AclOperation::Alter,
            8 => AclOperation::Describe,
            9 => AclOperation::ClusterAction,
            10 => AclOperation::DescribeConfigs,
            11 => AclOperation::AlterConfigs,
            12 => AclOperation::IdempotentWrite,
            _ => AclOperation::Unknown,
        }
    }
}

/// Kafka ACL permission types (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclPermissionType {
    Unknown,
    Any,
    Deny,
    Allow,
}

impl AclPermissionType {
    pub fn as_i8(self) -> i8 {
        match self {
            AclPermissionType::Unknown => 0,
            AclPermissionType::Any => 1,
            AclPermissionType::Deny => 2,
            AclPermissionType::Allow => 3,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclPermissionType::Any,
            2 => AclPermissionType::Deny,
            3 => AclPermissionType::Allow,
            _ => AclPermissionType::Unknown,
        }
    }
}

/// Kafka ACL resource pattern types (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclPatternType {
    Unknown,
    Any,
    Match,
    Literal,
    Prefixed,
}

impl AclPatternType {
    pub fn as_i8(self) -> i8 {
        match self {
            AclPatternType::Unknown => 0,
            AclPatternType::Any => 1,
            AclPatternType::Match => 2,
            AclPatternType::Literal => 3,
            AclPatternType::Prefixed => 4,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclPatternType::Any,
            2 => AclPatternType::Match,
            3 => AclPatternType::Literal,
            4 => AclPatternType::Prefixed,
            _ => AclPatternType::Unknown,
        }
    }
}

/// A concrete ACL binding: who (principal) may do what (operation) on a
/// resource from which host.
#[derive(Debug, Clone)]
pub struct AclBinding {
    pub resource_type: AclResourceType,
    pub resource_name: String,
    pub pattern_type: AclPatternType,
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclBinding {
    /// Create a literal-pattern ACL binding.
    pub fn new(
        resource_type: AclResourceType,
        resource_name: impl Into<String>,
        principal: impl Into<String>,
        host: impl Into<String>,
        operation: AclOperation,
        permission_type: AclPermissionType,
    ) -> Self {
        Self {
            resource_type,
            resource_name: resource_name.into(),
            pattern_type: AclPatternType::Literal,
            principal: principal.into(),
            host: host.into(),
            operation,
            permission_type,
        }
    }

    pub fn with_pattern_type(mut self, pattern_type: AclPatternType) -> Self {
        self.pattern_type = pattern_type;
        self
    }
}

/// A filter for describing/deleting ACLs. `None` fields match anything.
#[derive(Debug, Clone, Default)]
pub struct AclBindingFilter {
    pub resource_type: Option<AclResourceType>,
    pub resource_name: Option<String>,
    pub pattern_type: Option<AclPatternType>,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: Option<AclOperation>,
    pub permission_type: Option<AclPermissionType>,
}

/// Result of creating an ACL.
#[derive(Debug, Clone)]
pub struct AclCreationResult {
    pub error_code: KafkaErrorCode,
    pub error_message: Option<String>,
}

/// Result of deleting ACLs matching a filter.
#[derive(Debug, Clone)]
pub struct AclDeleteResult {
    pub error_code: KafkaErrorCode,
    pub error_message: Option<String>,
    pub matching_acls: Vec<AclBinding>,
}

/// A broker/topic configuration entry.
#[derive(Debug, Clone)]
pub struct ConfigEntry {
    pub name: String,
    pub value: Option<String>,
}

/// Per-partition result of [`AdminClient::delete_records`].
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

/// Per-partition result of [`AdminClient::commit_offsets`].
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

// ===========================================================================
// AdminClient
// ===========================================================================

/// Kafka admin client — cluster management and inspection.
///
/// Created via [`Client::admin()`](crate::Client::admin).
pub struct AdminClient {
    cluster: Arc<ClusterClient>,
}

impl AdminClient {
    pub(crate) fn new(cluster: Arc<ClusterClient>) -> Self {
        Self { cluster }
    }

    // ------------------------------------------------------------------
    // Topic management
    // ------------------------------------------------------------------

    /// Create one or more topics.
    ///
    /// Topics that already exist are tolerated (error code 36). The request is
    /// routed only to the current controller; see the module-level
    /// "Controller-routed mutations" documentation for the retry contract.
    ///
    /// Per-topic outcomes are returned in the `Ok` vector; `Err` means the
    /// request could not be delivered to the controller at all.
    ///
    /// # Example
    ///
    /// ```ignore
    /// admin
    ///     .create_topics(&[
    ///         NewTopic::new("orders", 3, 3)
    ///             .with_config("retention.ms", "86400000"),
    ///         NewTopic::new("payments", 6, 3),
    ///     ])
    ///     .await?;
    /// ```
    pub async fn create_topics(&self, topics: &[NewTopic]) -> Result<Vec<AdminTopicResult>> {
        if topics.is_empty() {
            return Ok(Vec::new());
        }

        let creatable: Vec<CreatableTopic> = topics.iter().map(creatable_topic).collect();

        let request = CreateTopicsRequest {
            topics: creatable,
            timeout_ms: 30_000,
            validate_only: false,
        };

        // CreateTopics must be sent to the controller. Only a non-empty
        // response in which *every* topic reported NOT_CONTROLLER is retried
        // (the broker rejected the whole request without applying it); a
        // mixed response is never replayed. Transport failures are returned
        // without replaying the request, after a best-effort metadata refresh.
        let response: CreateTopicsResponse = run_controller_mutation(
            CONTROLLER_TOPIC_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || self.send_to_controller(&request).await,
            create_topics_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_create_topics_response(topics, response))
    }

    /// Create a single topic. Convenience wrapper around
    /// [`AdminClient::create_topics`].
    pub async fn create_topic(&self, topic: &NewTopic) -> Result<AdminTopicResult> {
        let mut results = self.create_topics(std::slice::from_ref(topic)).await?;
        results
            .pop()
            .ok_or_else(|| KafkaError::InvalidConfiguration("no result returned".into()))
    }

    /// Delete one or more topics.
    ///
    /// The request is routed only to the current controller; see the
    /// module-level "Controller-routed mutations" documentation for the retry
    /// contract. Per-topic outcomes are returned in the `Ok` vector; `Err`
    /// means the request could not be delivered to the controller at all.
    pub async fn delete_topics(
        &self,
        topic_names: &[impl AsRef<str>],
    ) -> Result<Vec<AdminTopicResult>> {
        if topic_names.is_empty() {
            return Ok(Vec::new());
        }

        let topics: Vec<DeleteTopicState> = topic_names
            .iter()
            .map(|n| DeleteTopicState {
                name: Some(n.as_ref().to_string()),
                topic_id: uuid::Uuid::nil(),
            })
            .collect();

        let requested_names: Vec<String> =
            topic_names.iter().map(|n| n.as_ref().to_string()).collect();

        let request = DeleteTopicsRequest {
            topics: topics.clone(),
            topic_names: requested_names.clone(),
            timeout_ms: 30_000,
        };

        // Same routing/retry contract as create_topics: only an all-NOT_CONTROLLER
        // response is retried; mixed responses and transport failures are not
        // replayed.
        let response: DeleteTopicsResponse = run_controller_mutation(
            CONTROLLER_TOPIC_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || self.send_to_controller(&request).await,
            delete_topics_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_delete_topics_response(&requested_names, response))
    }

    /// Delete a single topic. Convenience wrapper around
    /// [`AdminClient::delete_topics`].
    pub async fn delete_topic(&self, name: &str) -> Result<AdminTopicResult> {
        let mut results = self.delete_topics(&[name]).await?;
        results
            .pop()
            .ok_or_else(|| KafkaError::InvalidConfiguration("no result returned".into()))
    }

    /// List all topics in the cluster.
    ///
    /// Returns basic metadata: name, internal flag, and partition count.
    /// The internal metadata cache is refreshed first.
    pub async fn list_topics(&self) -> Result<Vec<AdminTopic>> {
        self.cluster.refresh_metadata().await?;
        let topics = self.cluster.metadata().get_all_topics().await;
        Ok(topics
            .into_iter()
            .filter(|t| !t.is_internal) // internal topics are noise for most users
            .map(|t| AdminTopic {
                name: t.name.unwrap_or_default(),
                internal: t.is_internal,
                partitions: t.partitions.len(),
            })
            .collect())
    }

    /// Describe specific topics with full partition-level detail.
    ///
    /// One entry is returned per requested topic. A topic that does not exist
    /// (or cannot be described due to authorization) is reported in `Ok` with
    /// a non-`NONE` [`AdminTopicDescription::error_code`] instead of failing
    /// the whole call; `Err` means the metadata request itself failed.
    pub async fn describe_topics(
        &self,
        topic_names: &[impl AsRef<str>],
    ) -> Result<Vec<AdminTopicDescription>> {
        let name_list: Vec<String> = topic_names.iter().map(|s| s.as_ref().to_string()).collect();

        let request_topics: Vec<crate::protocol::MetadataRequestTopic> = name_list
            .iter()
            .map(|name| crate::protocol::MetadataRequestTopic {
                topic_id: uuid::Uuid::nil(),
                name: Some(name.clone()),
            })
            .collect();

        let request = MetadataRequest {
            topics: Some(request_topics),
            allow_auto_topic_creation: false,
            include_cluster_authorized_operations: false,
            include_topic_authorized_operations: false,
        };

        let response: MetadataResponse = self.cluster.send_to_any_broker(&request).await?;
        Ok(map_describe_topics_response(&name_list, response))
    }

    // ------------------------------------------------------------------
    // Cluster inspection
    // ------------------------------------------------------------------

    /// Describe the cluster: cluster ID, controller, and all brokers.
    ///
    /// Refreshes the metadata cache to ensure fresh results.
    pub async fn describe_cluster(&self) -> Result<AdminClusterInfo> {
        self.cluster.refresh_metadata().await?;
        let metadata = self.cluster.metadata();

        let brokers: Vec<AdminBroker> = metadata
            .get_all_brokers()
            .await
            .into_iter()
            .map(|b| {
                let host = b.host;
                let port = b.port;
                let addr_str = format!("{}:{}", host, port);
                AdminBroker {
                    id: b.node_id,
                    host: host.clone(),
                    port,
                    addr: addr_str.parse().ok(),
                }
            })
            .collect();

        Ok(AdminClusterInfo {
            cluster_id: metadata.get_cluster_id().await,
            controller_id: metadata.get_controller_id().await,
            brokers,
        })
    }

    // ------------------------------------------------------------------
    // Consumer group inspection
    // ------------------------------------------------------------------

    /// List all consumer groups in the cluster.
    ///
    /// `ListGroups` only returns the groups coordinated by the broker that
    /// answers, so every broker is queried and the results are merged.
    ///
    /// Partial failure is reported through [`GroupList::errors`] while the
    /// groups collected from the brokers that answered are still returned
    /// (`Ok` with `is_complete() == false`). If **every** broker fails, or no
    /// broker is known, `Err` is returned instead. The returned `GroupList`
    /// dereferences to `[AdminGroup]`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let groups = admin.list_groups().await?;
    /// for g in &groups { println!("{} ({})", g.group_id, g.state); }
    /// if !groups.is_complete() {
    ///     eprintln!("listing may be incomplete: {:?}", groups.errors);
    /// }
    /// ```
    pub async fn list_groups(&self) -> Result<GroupList> {
        let request = ListGroupsRequest {
            states_filter: vec![],
            types_filter: vec![],
        };

        self.cluster.refresh_metadata().await?;

        let mut groups: Vec<AdminGroup> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut errors: Vec<AdminBrokerError> = Vec::new();

        let addrs: Vec<SocketAddr> = self.cluster.all_broker_addresses();
        if addrs.is_empty() {
            return Err(KafkaError::BrokerError {
                operation: "list_groups".to_string(),
                code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
                message: "cluster metadata contains no broker addresses".to_string(),
            });
        }
        // Query every broker in parallel; ListGroups only returns groups
        // coordinated by the broker that answers.
        let futures: Vec<_> = addrs
            .iter()
            .map(|addr| {
                let addr = *addr;
                let value = request.clone();
                async move {
                    (
                        addr,
                        self.cluster
                            .send_to_broker::<ListGroupsRequest, ListGroupsResponse>(addr, &value)
                            .await,
                    )
                }
            })
            .collect();

        for (addr, outcome) in join_all(futures).await {
            match outcome {
                Ok(response) => {
                    let code = KafkaErrorCode::from_i16(response.error_code);
                    if !code.is_ok() {
                        tracing::warn!(%addr, %code, "ListGroups failed on broker");
                        errors.push(AdminBrokerError {
                            addr: addr.to_string(),
                            error: KafkaError::BrokerError {
                                operation: "list_groups".to_string(),
                                code,
                                message: format!("broker {addr} rejected ListGroups"),
                            },
                        });
                        continue;
                    }
                    for g in response.groups {
                        if seen.insert(g.group_id.clone()) {
                            groups.push(AdminGroup {
                                group_id: g.group_id,
                                protocol_type: g.protocol_type,
                                state: g.group_state,
                            });
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(%addr, error = %e, "ListGroups failed on broker");
                    errors.push(AdminBrokerError {
                        addr: addr.to_string(),
                        error: e,
                    });
                }
            }
        }

        // If every broker failed there is no trustworthy listing at all.
        if errors.len() == addrs.len() && groups.is_empty() {
            return Err(KafkaError::NoBrokerAvailable(BrokerConnErrors(
                errors
                    .into_iter()
                    .map(|failure| BrokerConnError {
                        addr: failure.addr,
                        error: failure.error,
                    })
                    .collect(),
            )));
        }

        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(GroupList { groups, errors })
    }

    /// Describe specific consumer groups.
    ///
    /// Returns detailed information including members and their state, one
    /// entry per requested group, sorted by group id.
    ///
    /// Every failure is reported per group in `Ok` through
    /// [`AdminGroupDescription::error_code`] and
    /// [`AdminGroupDescription::error_message`], so one bad group never hides
    /// the others:
    /// - a broker-reported group error (for example `GROUP_ID_NOT_FOUND`) is
    ///   reported with its original code and message;
    /// - a coordinator-lookup or coordinator-request failure is reported only
    ///   for the affected group(s), with a transport-derived error code and
    ///   the original error text;
    /// - a group omitted from a `DescribeGroups` response is reported as
    ///   `UNKNOWN_SERVER_ERROR`.
    ///
    /// The `Result` is kept for API consistency; every per-group failure
    /// (including coordinator lookup/request failures) is reported inside
    /// `Ok`, so callers should inspect each entry's `error_code`.
    pub async fn describe_groups(
        &self,
        group_ids: &[impl AsRef<str>],
    ) -> Result<Vec<AdminGroupDescription>> {
        let ids: Vec<String> = group_ids.iter().map(|s| s.as_ref().to_string()).collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        // DescribeGroups only returns member/state info for groups this
        // broker coordinates. Group the requested ids by their coordinator
        // (found via FindCoordinator) and send one request per coordinator.
        let coord_futures: Vec<_> = ids
            .iter()
            .map(|id| {
                let id = id.clone();
                async move { (id.clone(), self.find_group_coordinator(&id).await) }
            })
            .collect();
        let coord_results = join_all(coord_futures).await;

        let mut by_coordinator: std::collections::HashMap<SocketAddr, Vec<String>> =
            std::collections::HashMap::new();
        let mut descriptions = Vec::new();
        for (id, res) in coord_results {
            match res {
                Ok(coord) => by_coordinator.entry(coord).or_default().push(id),
                Err(error) => {
                    // Do not let one group's coordinator failure drop the
                    // other groups; report it as this group's error entry.
                    tracing::warn!(
                        group_id = %id,
                        %error,
                        "describe_groups: coordinator lookup failed"
                    );
                    descriptions.push(AdminGroupDescription {
                        group_id: id,
                        error_code: transport_failure_code(&error),
                        error_message: Some(error.to_string()),
                        state: String::new(),
                        protocol_type: String::new(),
                        members: Vec::new(),
                    });
                }
            }
        }

        let describe_futures: Vec<_> = by_coordinator
            .into_iter()
            .map(|(coord, coord_groups)| async move {
                let request = DescribeGroupsRequest {
                    groups: coord_groups.clone(),
                    include_authorized_operations: false,
                };

                let outcome = self
                    .cluster
                    .send_to_broker::<DescribeGroupsRequest, DescribeGroupsResponse>(
                        coord, &request,
                    )
                    .await;
                (coord_groups, outcome)
            })
            .collect();
        let describe_results = join_all(describe_futures).await;

        for (requested_groups, outcome) in describe_results {
            match outcome {
                Ok(response) => {
                    let mut reported = HashSet::new();
                    for g in response.groups {
                        reported.insert(g.group_id.clone());
                        let error_code = KafkaErrorCode::from_i16(g.error_code);
                        // Members are only meaningful for a successful
                        // description; drop any (typically empty) members on
                        // error.
                        let members = if error_code.is_ok() {
                            g.members
                                .into_iter()
                                .map(|m| AdminGroupMember {
                                    member_id: m.member_id,
                                    client_id: m.client_id,
                                    client_host: m.client_host,
                                })
                                .collect()
                        } else {
                            Vec::new()
                        };
                        descriptions.push(AdminGroupDescription {
                            group_id: g.group_id,
                            error_code,
                            error_message: g.error_message,
                            state: g.group_state,
                            protocol_type: g.protocol_type,
                            members,
                        });
                    }
                    // A response that omits a requested group must not make
                    // that group silently disappear from the result.
                    for group_id in requested_groups {
                        if !reported.contains(&group_id) {
                            tracing::warn!(
                                group_id = %group_id,
                                "DescribeGroups response omitted a requested group"
                            );
                            descriptions.push(AdminGroupDescription {
                                group_id,
                                error_code: UNKNOWN_SERVER_ERROR,
                                error_message: Some(
                                    "DescribeGroups response omitted this group".to_string(),
                                ),
                                state: String::new(),
                                protocol_type: String::new(),
                                members: Vec::new(),
                            });
                        }
                    }
                }
                Err(error) => {
                    // The coordinator request itself failed; report the
                    // failure for each group routed there, keeping the other
                    // coordinators' results.
                    tracing::warn!(
                        error = %error,
                        "describe_groups: coordinator request failed"
                    );
                    for group_id in requested_groups {
                        descriptions.push(AdminGroupDescription {
                            group_id,
                            error_code: transport_failure_code(&error),
                            error_message: Some(error.to_string()),
                            state: String::new(),
                            protocol_type: String::new(),
                            members: Vec::new(),
                        });
                    }
                }
            }
        }

        descriptions.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(descriptions)
    }

    /// Delete a consumer group.
    ///
    /// The request is sent to the group's coordinator **exactly once** (no
    /// transport replay). A broker error (for example `GROUP_ID_NOT_FOUND` or
    /// `NON_EMPTY_GROUP`) is returned as [`KafkaError::GroupError`] with the
    /// original code; a transport error is returned unchanged after a
    /// best-effort metadata refresh. If the response omits the group,
    /// [`KafkaError::BrokerError`] with `UNKNOWN_SERVER_ERROR` is returned.
    ///
    /// # Example
    ///
    /// ```ignore
    /// admin.delete_group("my-consumer-group").await?;
    /// ```
    pub async fn delete_group(&self, group_id: &str) -> Result<()> {
        let request = DeleteGroupsRequest {
            groups_names: vec![group_id.to_string()],
        };
        let coord = self.find_group_coordinator(group_id).await?;
        let response: DeleteGroupsResponse = self.send_mutation_once(coord, &request).await?;

        let mut matched = false;
        for r in response.results {
            if r.group_id == group_id {
                matched = true;
            }
            if r.error_code != 0 {
                return Err(KafkaError::GroupError {
                    group_id: r.group_id,
                    error: KafkaErrorCode::from_i16(r.error_code),
                });
            }
        }
        if matched {
            Ok(())
        } else {
            Err(KafkaError::BrokerError {
                operation: format!("delete_group({group_id})"),
                code: UNKNOWN_SERVER_ERROR,
                message: "DeleteGroups response omitted the requested group".to_string(),
            })
        }
    }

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

    /// Resolve the socket address of a consumer group's coordinator.
    ///
    /// `FindCoordinator` is retried for broker-reported retryable codes per the
    /// central policy ([`KafkaError::broker_code_is_retryable`]:
    /// `COORDINATOR_NOT_AVAILABLE`, `COORDINATOR_LOAD_IN_PROGRESS`,
    /// `UNKNOWN_SERVER_ERROR`, ...), which is common while
    /// `__consumer_offsets` is being created or reassigned. A non-retryable
    /// broker error is returned as [`KafkaError::GroupError`] with its original
    /// error code; transport errors are propagated unchanged (with their
    /// structured I/O kind/source, e.g. from coordinator DNS resolution).
    async fn find_group_coordinator(&self, group_id: &str) -> Result<SocketAddr> {
        let request = FindCoordinatorRequest {
            key: group_id.to_string(),
            key_type: 0,
            coordinator_keys: vec![group_id.to_string()],
        };

        const MAX_ATTEMPTS: u32 = 10;
        let mut last_code = KafkaErrorCode::NONE;
        for attempt in 1..=MAX_ATTEMPTS {
            let response: FindCoordinatorResponse =
                self.cluster.send_to_any_broker(&request).await?;

            let code = coordinator_error_code(&response);
            let error = KafkaErrorCode::from_i16(code);
            if error.is_ok() {
                let (host, port) =
                    coordinator_host_port(&response).ok_or_else(|| KafkaError::GroupError {
                        group_id: group_id.to_string(),
                        error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                    })?;
                return net::lookup_host(format!("{host}:{port}"))
                    .await
                    .map_err(|e| {
                        KafkaError::io_context(
                            format!("failed to resolve group coordinator {host}:{port}"),
                            e,
                        )
                    })?
                    .next()
                    .ok_or_else(|| KafkaError::GroupError {
                        group_id: group_id.to_string(),
                        error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                    });
            }

            last_code = error;
            // Central broker-code retry policy: protocol-retriable coordinator
            // codes, UNKNOWN_SERVER_ERROR(-1) and REBALANCE_IN_PROGRESS.
            if !KafkaError::broker_code_is_retryable(error) || attempt == MAX_ATTEMPTS {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        Err(KafkaError::GroupError {
            group_id: group_id.to_string(),
            error: last_code,
        })
    }

    /// Resolve the current controller's address.
    ///
    /// The cached controller is used when the metadata cache is fresh. When
    /// the cache is **expired** or does not know the controller, a metadata
    /// refresh is attempted:
    /// - refresh succeeds: return the refreshed controller, or
    ///   [`KafkaErrorCode::UNKNOWN_CONTROLLER_ID`] if metadata still has none;
    /// - refresh fails: reuse the cached controller address if there is one
    ///   (routing may still be valid; a stale controller answers
    ///   `NOT_CONTROLLER`, which the retry driver handles), otherwise
    ///   propagate the refresh error unchanged.
    async fn controller_addr(&self) -> Result<SocketAddr> {
        let expired = self.cluster.metadata().is_expired().await;
        if !expired && let Some(addr) = self.cached_controller_addr().await {
            return Ok(addr);
        }
        match self.cluster.refresh_metadata().await {
            Ok(()) => self
                .cached_controller_addr()
                .await
                .ok_or_else(|| KafkaError::BrokerError {
                    operation: "find_controller".to_string(),
                    code: KafkaErrorCode::UNKNOWN_CONTROLLER_ID,
                    message: "controller broker is missing from refreshed cluster metadata"
                        .to_string(),
                }),
            Err(error) => {
                if let Some(addr) = self.cached_controller_addr().await {
                    tracing::warn!(
                        %error,
                        "controller metadata refresh failed; using cached controller {}",
                        addr
                    );
                    Ok(addr)
                } else {
                    Err(error)
                }
            }
        }
    }

    /// Read the current controller address from the metadata cache, if known.
    async fn cached_controller_addr(&self) -> Option<SocketAddr> {
        let controller_id = self.cluster.metadata().get_controller_id().await?;
        self.cluster
            .metadata()
            .get_broker_address(controller_id)
            .await
    }

    /// Send a request to the current controller **exactly once**.
    ///
    /// Uses `send_to_broker_once`, so a transport, protocol or correlation
    /// error is never replayed (neither on the same broker/connection nor on
    /// another broker): the mutation may already have been applied. There is
    /// deliberately no fallback to an arbitrary broker. Callers that can
    /// safely retry go through [`run_controller_mutation`], which only retries
    /// an all-`NOT_CONTROLLER` response.
    async fn send_to_controller<Req, Resp>(&self, request: &Req) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        let addr = self.controller_addr().await?;
        self.cluster.send_to_broker_once(addr, request).await
    }

    /// Preferred target for controller-handled APIs that can be served by any
    /// broker (`CreateAcls`, `DeleteAcls`, `AlterConfigs`).
    ///
    /// Prefers the controller. If the controller cannot be resolved, falls
    /// back to one known broker address for the single initial attempt: a
    /// non-controller answers `NOT_CONTROLLER`, and the retry driver then
    /// refreshes metadata and retries against the controller once.
    async fn controller_preferred_addr(&self) -> Result<SocketAddr> {
        match self.controller_addr().await {
            Ok(addr) => Ok(addr),
            Err(error) => {
                if let Some(addr) = self.cluster.all_broker_addresses().first().copied() {
                    tracing::debug!(%error, "controller unknown; trying broker {} once", addr);
                    Ok(addr)
                } else {
                    Err(error)
                }
            }
        }
    }

    /// Send a mutation request to a specific broker **exactly once**.
    ///
    /// Uses `send_to_broker_once`: the request is never replayed on a
    /// transport, protocol or correlation error. On failure, cluster metadata
    /// is refreshed best-effort so a later call does not reuse stale routing;
    /// the original error is returned unchanged.
    async fn send_mutation_once<Req, Resp>(&self, addr: SocketAddr, request: &Req) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        match self.cluster.send_to_broker_once(addr, request).await {
            Ok(response) => Ok(response),
            Err(error) => {
                self.refresh_metadata_after_transport_failure().await;
                Err(error)
            }
        }
    }

    /// Best-effort metadata refresh after a mutation transport failure.
    ///
    /// Only the refresh error is swallowed (and logged): the caller must
    /// return the original mutation error unchanged.
    async fn refresh_metadata_after_transport_failure(&self) {
        if let Err(error) = self.cluster.refresh_metadata().await {
            tracing::warn!(
                %error,
                "best-effort metadata refresh after a failed mutation attempt failed"
            );
        }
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

    /// Commit offsets for a consumer group.
    ///
    /// This is a low-level administrative operation; for normal consumers,
    /// use [`Consumer::offsets()`](crate::Consumer::offsets) instead.
    ///
    /// Offsets are sent to the group's coordinator with generation `-1` (a
    /// "simple" commit that does not fence group members). Per-partition
    /// broker outcomes are returned in the `Ok` vector; `Err` means the
    /// request could not be routed to the coordinator or failed at the
    /// transport level. A non-`NONE` [`OffsetCommitResult::error_code`] means
    /// that partition's commit was rejected; other partitions may still have
    /// succeeded.
    ///
    /// OffsetCommit v10+ addresses topics by ID only. Topics whose ID cannot
    /// be resolved from the metadata cache (after one refresh) are **not**
    /// sent with a nil UUID: their partitions are reported locally with
    /// `error_code = UNKNOWN_TOPIC_ID`, the requested topic name preserved,
    /// and no broker request is issued for them. Results are sorted by
    /// (topic, partition); a partition omitted from the broker response is
    /// reported as `UNKNOWN_SERVER_ERROR`.
    ///
    /// Offset commits are value-idempotent (committing the same offset twice
    /// is a no-op), so when the broker reports `UNKNOWN_TOPIC_ID` (typically
    /// because a just-created topic is not in the metadata cache yet) the
    /// request is retried after refreshing metadata. Every retry re-sends the
    /// same offsets, so a commit is never applied twice with different values.
    /// Each attempt itself is sent exactly once (no transport replay).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let results = admin.commit_offsets("my-group", &[
    ///     OffsetCommitSpec { topic: "orders".into(), partition: 0, offset: 42, metadata: None },
    /// ]).await?;
    /// for r in &results {
    ///     if !r.error_code.is_ok() {
    ///         eprintln!("commit failed for {:?}:{}: {}", r.topic, r.partition, r.error_code);
    ///     }
    /// }
    /// ```
    pub async fn commit_offsets(
        &self,
        group_id: &str,
        offsets: &[OffsetCommitSpec],
    ) -> Result<Vec<OffsetCommitResult>> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }

        // Group offsets by topic; BTreeMap keeps request/result order stable.
        let mut topics: BTreeMap<String, Vec<OffsetCommitRequestPartition>> = BTreeMap::new();
        for spec in offsets {
            topics
                .entry(spec.topic.clone())
                .or_default()
                .push(OffsetCommitRequestPartition {
                    partition_index: spec.partition,
                    committed_offset: spec.offset,
                    committed_leader_epoch: -1,
                    committed_metadata: spec.metadata.clone(),
                });
        }

        const MAX_ATTEMPTS: u32 = 3;
        let mut last_results = Vec::new();
        for attempt in 1..=MAX_ATTEMPTS {
            let ids = self
                .resolve_topic_ids(topics.keys().map(String::as_str))
                .await?;
            // Unresolved topics are reported locally; only topics with a real
            // ID are sent to the broker.
            let (request_topics, name_by_id, local_results) =
                build_offset_commit_request(&topics, &ids);
            let mut results = Vec::new();
            let mut broker_unknown_topic = false;

            if !request_topics.is_empty() {
                let request = OffsetCommitRequest {
                    group_id: group_id.to_string(),
                    generation_id_or_member_epoch: -1,
                    member_id: String::new(),
                    group_instance_id: None,
                    retention_time_ms: -1,
                    topics: request_topics,
                };
                let coord = self.find_group_coordinator(group_id).await?;
                let response: OffsetCommitResponse =
                    self.send_mutation_once(coord, &request).await?;
                results.extend(map_offset_commit_response(&response, &name_by_id));
                broker_unknown_topic = results
                    .iter()
                    .any(|r| r.error_code == KafkaErrorCode::UNKNOWN_TOPIC_ID);
            }
            results.extend(local_results);
            last_results = results;

            // Only a broker-reported UNKNOWN_TOPIC_ID on a topic we resolved
            // triggers a retry (e.g. the cached topic ID was stale). Topics
            // reported locally are already final.
            if broker_unknown_topic && attempt < MAX_ATTEMPTS {
                // Refresh so the next attempt can carry a valid topic ID. A
                // refresh failure is propagated: without metadata the retry
                // cannot succeed and the caller must know the commit is
                // incomplete.
                self.cluster.refresh_metadata().await?;
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            break;
        }
        ensure_offset_commit_results(&topics, &mut last_results);
        Ok(last_results)
    }

    /// Resolve topic IDs for `names` from the metadata cache.
    ///
    /// Names missing from the cache trigger one metadata refresh. Names that
    /// are still unknown are omitted from the returned map (they are not an
    /// error here; callers surface them as per-partition broker errors).
    async fn resolve_topic_ids<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
    ) -> Result<HashMap<String, uuid::Uuid>> {
        let mut ids = HashMap::new();
        let mut missing = Vec::new();
        for name in names {
            match self.cluster.metadata().get_topic(name).await {
                Some(topic) if !topic.topic_id.is_nil() => {
                    ids.insert(name.to_string(), topic.topic_id);
                }
                _ => missing.push(name.to_string()),
            }
        }
        if !missing.is_empty() {
            self.cluster.refresh_metadata().await?;
            for name in missing {
                if let Some(topic) = self.cluster.metadata().get_topic(&name).await
                    && !topic.topic_id.is_nil()
                {
                    ids.insert(name, topic.topic_id);
                }
            }
        }
        Ok(ids)
    }

    /// Refresh the internal metadata cache (force refresh).
    pub async fn refresh_metadata(&self) -> Result<()> {
        self.cluster.refresh_metadata().await
    }

    // ------------------------------------------------------------------
    // Broker configuration
    // ------------------------------------------------------------------

    /// Query a numeric broker configuration value (e.g.
    /// `"offsets.topic.replication.factor"`).
    ///
    /// Uses the Kafka `DescribeConfigs` API (resource type `BROKER=4`) against
    /// each known broker (trying the broker-id resource name first, then the
    /// empty name as a fallback).
    ///
    /// Semantics of the three outcomes:
    /// - `Ok(Some(value))`: at least one broker answered cleanly and reported
    ///   the key with a numeric value. Failures on *other* brokers are logged
    ///   but do not hide the definitive value.
    /// - `Ok(None)`: **every** broker answered cleanly and none reported the
    ///   key with a value (KRaft only reports explicitly-set configs; a key
    ///   present with a null value also counts as no value). A single broker
    ///   reporting a null value never short-circuits the search.
    /// - `Err`: no definitive value was obtained. This covers:
    ///   - [`KafkaError::NoBrokerAvailable`] when at least one broker could not
    ///     be queried (transport error) or returned an unusable response
    ///     (non-zero resource error code / empty `results`), and no broker
    ///     exposed a value; each failure is listed in
    ///     [`KafkaError::NoBrokerAvailable`]'s `BrokerConnErrors` with its address;
    ///   - [`KafkaError::BrokerError`] when no broker is known at all;
    ///   - [`KafkaError::InvalidConfiguration`] when the key is present with a
    ///     value that is not a valid `usize` (e.g. a non-numeric config).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let rf = admin.get_broker_config("offsets.topic.replication.factor").await?;
    /// if let Some(rf) = rf {
    ///     println!("offsets topic replication factor: {rf}");
    /// }
    /// ```
    pub async fn get_broker_config(&self, key: &str) -> Result<Option<usize>> {
        let mut brokers = self.cluster.metadata().get_all_brokers().await;
        if brokers.is_empty() {
            self.cluster.refresh_metadata().await?;
            brokers = self.cluster.metadata().get_all_brokers().await;
            if brokers.is_empty() {
                return Err(KafkaError::BrokerError {
                    operation: format!("get_broker_config({key})"),
                    code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
                    message: "cluster metadata contains no brokers".to_string(),
                });
            }
        }

        let operation = format!("get_broker_config({key})");
        let mut outcomes: Vec<BrokerConfigOutcome> = Vec::with_capacity(brokers.len());

        for broker in brokers {
            let Some(addr) = self
                .cluster
                .metadata()
                .get_broker_address(broker.node_id)
                .await
            else {
                outcomes.push(BrokerConfigOutcome::Failed(BrokerConnError {
                    addr: format!("broker-{}", broker.node_id),
                    error: KafkaError::BrokerError {
                        operation: operation.clone(),
                        code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
                        message: format!(
                            "broker {}: address could not be resolved",
                            broker.node_id
                        ),
                    },
                }));
                continue;
            };

            // Start with the "no usable response" failure; the first clean
            // answer (absent or found) replaces it. KRaft accepts only the ID
            // of the broker handling the request (or an empty resource name),
            // so try the broker ID first and fall back to the empty name.
            let mut outcome = BrokerConfigOutcome::Failed(BrokerConnError {
                addr: addr.to_string(),
                error: KafkaError::BrokerError {
                    operation: operation.clone(),
                    code: UNKNOWN_SERVER_ERROR,
                    message: format!(
                        "broker {}: no usable DescribeConfigs response",
                        broker.node_id
                    ),
                },
            });
            for resource_name in [broker.node_id.to_string(), String::new()] {
                let request = DescribeConfigsRequest {
                    resources: vec![DescribeConfigsResource {
                        resource_type: 4, // broker
                        resource_name,
                        // No key filter: KRaft only reports explicitly-set
                        // broker configs, so search the returned entries.
                        configuration_keys: None,
                    }],
                    include_synonyms: false,
                    include_documentation: false,
                };
                let response: DescribeConfigsResponse =
                    match self.cluster.send_to_broker(addr, &request).await {
                        Ok(response) => response,
                        Err(error) => {
                            // A transport failure is not retried against the
                            // same broker with another resource name; record
                            // the failure and try the other brokers.
                            outcome = BrokerConfigOutcome::Failed(BrokerConnError {
                                addr: addr.to_string(),
                                error,
                            });
                            break;
                        }
                    };

                match probe_broker_config_response(key, &response)? {
                    BrokerConfigProbe::Found(value) => {
                        outcome = BrokerConfigOutcome::Found(value);
                        break;
                    }
                    BrokerConfigProbe::Absent => {
                        outcome = BrokerConfigOutcome::Absent;
                        break;
                    }
                    BrokerConfigProbe::ResponseError { code, message } => {
                        // Unusable answer for this resource name; record it and
                        // try the empty-name fallback once.
                        outcome = BrokerConfigOutcome::Failed(BrokerConnError {
                            addr: addr.to_string(),
                            error: KafkaError::BrokerError {
                                operation: operation.clone(),
                                code,
                                message: format!("broker {}: {message}", broker.node_id),
                            },
                        });
                    }
                }
            }
            outcomes.push(outcome);
        }

        merge_broker_config_outcomes(outcomes, &operation)
    }

    // ------------------------------------------------------------------
    // ACL management
    // ------------------------------------------------------------------

    /// Create one or more ACL bindings.
    ///
    /// This is a controller mutation: the request is sent exactly once to the
    /// controller (or, if the controller is unknown, to any known broker for
    /// the first attempt), and retried once after refreshing metadata only if
    /// **every** result reported `NOT_CONTROLLER`. A transport failure is
    /// returned without replaying the request. Per-ACL broker outcomes are
    /// returned in the `Ok` vector; a result omitted by the broker is reported
    /// as `UNKNOWN_SERVER_ERROR`.
    pub async fn create_acls(&self, acls: &[AclBinding]) -> Result<Vec<AclCreationResult>> {
        if acls.is_empty() {
            return Ok(Vec::new());
        }
        let request = CreateAclsRequest {
            creations: acls
                .iter()
                .map(|a| AclCreation {
                    resource_type: a.resource_type.as_i8(),
                    resource_name: a.resource_name.clone(),
                    resource_pattern_type: a.pattern_type.as_i8(),
                    principal: a.principal.clone(),
                    host: a.host.clone(),
                    operation: a.operation.as_i8(),
                    permission_type: a.permission_type.as_i8(),
                })
                .collect(),
        };
        let response: CreateAclsResponse = run_controller_mutation(
            CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || {
                let addr = self.controller_preferred_addr().await?;
                self.cluster.send_to_broker_once(addr, &request).await
            },
            create_acls_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_create_acls_response(acls.len(), response))
    }

    /// Describe ACLs matching a filter (an empty filter matches everything).
    pub async fn describe_acls(&self, filter: &AclBindingFilter) -> Result<Vec<AclBinding>> {
        let request = DescribeAclsRequest {
            resource_type_filter: filter
                .resource_type
                .map(|t| t.as_i8())
                .unwrap_or(AclResourceType::Any.as_i8()),
            resource_name_filter: filter.resource_name.clone(),
            pattern_type_filter: filter
                .pattern_type
                .map(|p| p.as_i8())
                .unwrap_or(AclPatternType::Any.as_i8()),
            principal_filter: filter.principal.clone(),
            host_filter: filter.host.clone(),
            operation: filter
                .operation
                .map(|o| o.as_i8())
                .unwrap_or(AclOperation::Any.as_i8()),
            permission_type: filter
                .permission_type
                .map(|p| p.as_i8())
                .unwrap_or(AclPermissionType::Any.as_i8()),
        };
        let response: DescribeAclsResponse = self.cluster.send_to_any_broker(&request).await?;
        if response.error_code != 0 {
            return Err(KafkaError::BrokerError {
                operation: "describe_acls".into(),
                code: KafkaErrorCode::from_i16(response.error_code),
                message: response.error_message.unwrap_or_default(),
            });
        }

        let mut bindings = Vec::new();
        for res in response.resources {
            let resource_type = AclResourceType::from_i8(res.resource_type);
            let resource_name = res.resource_name.clone();
            let pattern_type = AclPatternType::from_i8(res.pattern_type);
            for acl in res.acls {
                bindings.push(AclBinding {
                    resource_type,
                    resource_name: resource_name.clone(),
                    pattern_type,
                    principal: acl.principal,
                    host: acl.host,
                    operation: AclOperation::from_i8(acl.operation),
                    permission_type: AclPermissionType::from_i8(acl.permission_type),
                });
            }
        }
        Ok(bindings)
    }

    /// Delete ACLs matching the given filters.
    ///
    /// This is a controller mutation with the same routing/retry contract as
    /// [`AdminClient::create_acls`]: a single send (preferring the controller,
    /// falling back to any known broker for the first attempt when the
    /// controller is unknown), retried once only when every filter result
    /// reported `NOT_CONTROLLER`; transport failures are never replayed.
    /// Per-filter outcomes are returned in the `Ok` vector; a result omitted by
    /// the broker is reported as `UNKNOWN_SERVER_ERROR`.
    pub async fn delete_acls(&self, filters: &[AclBindingFilter]) -> Result<Vec<AclDeleteResult>> {
        if filters.is_empty() {
            return Ok(Vec::new());
        }
        let request = DeleteAclsRequest {
            filters: filters
                .iter()
                .map(|f| DeleteAclsFilter {
                    resource_type_filter: f
                        .resource_type
                        .map(|t| t.as_i8())
                        .unwrap_or(AclResourceType::Any.as_i8()),
                    resource_name_filter: f.resource_name.clone(),
                    pattern_type_filter: f
                        .pattern_type
                        .map(|p| p.as_i8())
                        .unwrap_or(AclPatternType::Any.as_i8()),
                    principal_filter: f.principal.clone(),
                    host_filter: f.host.clone(),
                    operation: f
                        .operation
                        .map(|o| o.as_i8())
                        .unwrap_or(AclOperation::Any.as_i8()),
                    permission_type: f
                        .permission_type
                        .map(|p| p.as_i8())
                        .unwrap_or(AclPermissionType::Any.as_i8()),
                })
                .collect(),
        };
        let response: DeleteAclsResponse = run_controller_mutation(
            CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || {
                let addr = self.controller_preferred_addr().await?;
                self.cluster.send_to_broker_once(addr, &request).await
            },
            delete_acls_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_delete_acls_response(filters.len(), response))
    }

    // ------------------------------------------------------------------
    // Configuration management
    // ------------------------------------------------------------------

    /// Alter the configuration of a broker/topic resource.
    ///
    /// `resource_type` is one of `2` (topic), `4` (broker), `3` (group), etc.
    ///
    /// This is a controller mutation: the request is sent exactly once to the
    /// controller (or to any known broker for the first attempt if the
    /// controller is unknown) and retried once after refreshing metadata only
    /// when **every** resource result reported `NOT_CONTROLLER`. A transport
    /// failure is returned without replaying the request. A broker error for
    /// the resource is returned as [`KafkaError::BrokerError`]; an empty
    /// response (resource omitted) is reported as `UNKNOWN_SERVER_ERROR`.
    pub async fn alter_configs(
        &self,
        resource_type: i8,
        resource_name: &str,
        configs: &[(String, String)],
    ) -> Result<()> {
        let request = AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type,
                resource_name: resource_name.to_string(),
                configs: configs
                    .iter()
                    .map(|(name, value)| AlterableConfig {
                        name: name.clone(),
                        value: Some(value.clone()),
                    })
                    .collect(),
            }],
            validate_only: false,
        };
        let response: AlterConfigsResponse = run_controller_mutation(
            CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || {
                let addr = self.controller_preferred_addr().await?;
                self.cluster.send_to_broker_once(addr, &request).await
            },
            alter_configs_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        if response.responses.is_empty() {
            return Err(KafkaError::BrokerError {
                operation: format!("alter_configs({resource_name})"),
                code: UNKNOWN_SERVER_ERROR,
                message: "AlterConfigs response omitted the resource".to_string(),
            });
        }
        for r in response.responses {
            if r.error_code != 0 {
                return Err(KafkaError::BrokerError {
                    operation: format!("alter_configs({resource_name})"),
                    code: KafkaErrorCode::from_i16(r.error_code),
                    message: r.error_message.unwrap_or_default(),
                });
            }
        }
        Ok(())
    }

    /// Convenience: alter a topic's configuration (e.g. `retention.ms`).
    pub async fn alter_topic_configs(
        &self,
        topic: &str,
        configs: &[(String, String)],
    ) -> Result<()> {
        self.alter_configs(2, topic, configs).await
    }

    /// Describe the configuration entries of a broker/topic resource.
    ///
    /// Read-only; may be served by any broker. Returns `Err` when the resource
    /// reports an error or the response omits it (`UNKNOWN_SERVER_ERROR`).
    pub async fn describe_configs(
        &self,
        resource_type: i8,
        resource_name: &str,
    ) -> Result<Vec<ConfigEntry>> {
        let request = DescribeConfigsRequest {
            resources: vec![DescribeConfigsResource {
                resource_type,
                resource_name: resource_name.to_string(),
                configuration_keys: None,
            }],
            include_synonyms: false,
            include_documentation: false,
        };
        let response: DescribeConfigsResponse = self.cluster.send_to_any_broker(&request).await?;
        if response.results.is_empty() {
            return Err(KafkaError::BrokerError {
                operation: format!("describe_configs({resource_name})"),
                code: UNKNOWN_SERVER_ERROR,
                message: "DescribeConfigs response omitted the resource".to_string(),
            });
        }
        let mut entries = Vec::new();
        for r in response.results {
            if r.error_code != 0 {
                return Err(KafkaError::BrokerError {
                    operation: format!("describe_configs({resource_name})"),
                    code: KafkaErrorCode::from_i16(r.error_code),
                    message: r.error_message.unwrap_or_default(),
                });
            }
            for c in r.configs {
                entries.push(ConfigEntry {
                    name: c.name,
                    value: c.value,
                });
            }
        }
        Ok(entries)
    }

    // ------------------------------------------------------------------
    // Records & offsets management
    // ------------------------------------------------------------------

    /// Delete records before the given offsets (sent to each partition
    /// leader). Returns one [`DeleteRecordsResult`] per requested partition,
    /// sorted by partition index.
    ///
    /// Each partition leader is sent exactly one mutation request (no
    /// transport replay); a failure on one leader never discards results from
    /// the other leaders:
    /// - unknown leader (after one best-effort metadata refresh) →
    ///   `LEADER_NOT_AVAILABLE` with `low_watermark = -1` and a message;
    /// - transport failure → `REQUEST_TIMED_OUT` / `NETWORK_EXCEPTION` with
    ///   `low_watermark = -1` and the original error text;
    /// - broker-reported error → its error code, `low_watermark = -1`, no
    ///   message (the response carries none);
    /// - partition omitted from the response → `UNKNOWN_SERVER_ERROR`.
    ///
    /// `Err` is reserved for request-level failures; currently every
    /// detectable failure (including "no leader known for any partition") is
    /// reported per partition inside `Ok`.
    pub async fn delete_records(
        &self,
        topic: &str,
        partitions: &[(i32, i64)],
    ) -> Result<Vec<DeleteRecordsResult>> {
        if partitions.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::with_capacity(partitions.len());
        let mut by_leader: HashMap<SocketAddr, Vec<(i32, i64)>> = HashMap::new();
        let mut unresolved: Vec<(i32, i64)> = Vec::new();
        for (partition, offset) in partitions {
            match self
                .cluster
                .metadata()
                .get_partition_leader(topic, *partition)
                .await
            {
                Some(leader) => by_leader
                    .entry(leader)
                    .or_default()
                    .push((*partition, *offset)),
                None => unresolved.push((*partition, *offset)),
            }
        }
        if !unresolved.is_empty() {
            // The metadata cache may be stale (leader moved / topic created
            // moments ago). Refresh once and retry only the unresolved ones;
            // a refresh failure is logged and the partitions are reported as
            // having no known leader.
            if let Err(error) = self.cluster.refresh_metadata().await {
                tracing::warn!(
                    %error,
                    topic,
                    "delete_records: metadata refresh for unknown partition leaders failed"
                );
            }
            for (partition, offset) in unresolved {
                match self
                    .cluster
                    .metadata()
                    .get_partition_leader(topic, partition)
                    .await
                {
                    Some(leader) => by_leader
                        .entry(leader)
                        .or_default()
                        .push((partition, offset)),
                    None => {
                        tracing::warn!(
                            topic,
                            partition,
                            "delete_records: no leader known for partition"
                        );
                        results.push(DeleteRecordsResult {
                            partition,
                            low_watermark: -1,
                            error_code: KafkaErrorCode::LEADER_NOT_AVAILABLE,
                            error_message: Some(format!("no leader known for {topic}:{partition}")),
                        });
                    }
                }
            }
        }

        for (leader, parts) in by_leader {
            let request = DeleteRecordsRequest {
                topics: vec![DeleteRecordsTopic {
                    name: topic.to_string(),
                    partitions: parts
                        .iter()
                        .map(|(partition_index, offset)| DeleteRecordsPartition {
                            partition_index: *partition_index,
                            offset: *offset,
                        })
                        .collect(),
                }],
                timeout_ms: 30_000,
            };
            let outcome: Result<DeleteRecordsResponse> =
                self.send_mutation_once(leader, &request).await;
            match outcome {
                Ok(response) => {
                    let mut reported: HashSet<i32> = HashSet::new();
                    for t in response.topics {
                        for p in t.partitions {
                            reported.insert(p.partition_index);
                            results.push(DeleteRecordsResult {
                                partition: p.partition_index,
                                low_watermark: p.low_watermark,
                                error_code: KafkaErrorCode::from_i16(p.error_code),
                                error_message: None,
                            });
                        }
                    }
                    for (partition, _) in &parts {
                        if !reported.contains(partition) {
                            tracing::warn!(
                                topic,
                                partition,
                                "DeleteRecords response omitted a requested partition"
                            );
                            results.push(DeleteRecordsResult {
                                partition: *partition,
                                low_watermark: -1,
                                error_code: UNKNOWN_SERVER_ERROR,
                                error_message: Some(
                                    "DeleteRecords response omitted this partition".to_string(),
                                ),
                            });
                        }
                    }
                }
                Err(error) => {
                    // Keep the results already collected from other leaders;
                    // report this leader's partitions individually.
                    let code = transport_failure_code(&error);
                    let message = error.to_string();
                    for (partition, _) in &parts {
                        results.push(DeleteRecordsResult {
                            partition: *partition,
                            low_watermark: -1,
                            error_code: code,
                            error_message: Some(message.clone()),
                        });
                    }
                }
            }
        }
        results.sort_by_key(|r| r.partition);
        Ok(results)
    }

    /// Reset a consumer group's committed offsets (simple commit with
    /// generation `-1`). Pass concrete offsets for "earliest"/"latest"
    /// semantics.
    ///
    /// This is a thin wrapper over [`AdminClient::commit_offsets`] and returns
    /// the same per-partition [`OffsetCommitResult`]s; `Err` has the same
    /// meaning as for `commit_offsets`.
    pub async fn reset_group_offsets(
        &self,
        group_id: &str,
        offsets: &[(String, i32, i64)],
    ) -> Result<Vec<OffsetCommitResult>> {
        let specs: Vec<OffsetCommitSpec> = offsets
            .iter()
            .map(|(topic, partition, offset)| OffsetCommitSpec {
                topic: topic.clone(),
                partition: *partition,
                offset: *offset,
                metadata: None,
            })
            .collect();
        self.commit_offsets(group_id, &specs).await
    }
}

// ===========================================================================
// Private helpers
// ===========================================================================

/// Maximum attempts for `CreateTopics`/`DeleteTopics` (one initial attempt
/// plus up to four retries after an all-`NOT_CONTROLLER` response).
const CONTROLLER_TOPIC_MAX_ATTEMPTS: u32 = 5;
/// Maximum attempts for the other controller-routed mutations (`CreateAcls`,
/// `DeleteAcls`, `AlterConfigs`): one initial attempt plus one retry after an
/// all-`NOT_CONTROLLER` response.
const CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS: u32 = 2;
/// Base backoff between `NOT_CONTROLLER` retries; multiplied by the attempt
/// number (100ms, 200ms, 300ms, ...).
const CONTROLLER_RETRY_BACKOFF: Duration = Duration::from_millis(100);
/// Drive a controller-routed mutation with bounded, safe retries.
///
/// `send` performs exactly one attempt against the target broker current for
/// that attempt (it must use `send_to_broker_once`, so the request itself is
/// never replayed by the transport). If `send` returns an error (transport,
/// protocol or correlation failure), the error is **not** retried: the
/// mutation may already have been applied, and replaying it could duplicate
/// it. Instead, `refresh_metadata` is invoked best-effort and the original
/// error is returned unchanged (so a later call — or an explicit caller retry
/// after inspecting cluster state — routes from fresh metadata). A refresh
/// failure in this recovery path is logged and never masks the original error.
///
/// `retryable` inspects a successful response and reports whether **every**
/// item in a non-empty response was explicitly rejected with `NOT_CONTROLLER`.
/// That is the only case in which a retry is safe: the addressed broker was
/// not the controller and rejected the whole request without applying any
/// item. Mixed responses are never retried because some items may have been
/// applied. This is a deliberate admin-specific refinement of the central
/// policy (which classifies `NOT_CONTROLLER` as retryable): replaying a
/// mutation must also prove that *no* item was applied. Before each retry, `refresh_metadata` updates routing state; a
/// refresh failure is returned to the caller (the operation is known not to
/// have been applied, and the routing error explains why it could not be
/// retried).
///
/// The helper is deliberately transport-agnostic so the retry policy can be
/// unit-tested without a broker.
async fn run_controller_mutation<Resp, Send, Retryable, Refresh>(
    max_attempts: u32,
    backoff: Duration,
    mut send: Send,
    mut retryable: Retryable,
    mut refresh_metadata: Refresh,
) -> Result<Resp>
where
    Send: AsyncFnMut() -> Result<Resp>,
    Retryable: FnMut(&Resp) -> bool,
    Refresh: AsyncFnMut() -> Result<()>,
{
    let max_attempts = max_attempts.max(1);
    let mut attempt = 1;
    let mut response = match send().await {
        Ok(response) => response,
        Err(error) => {
            refresh_after_failed_attempt(&mut refresh_metadata).await;
            return Err(error);
        }
    };
    while attempt < max_attempts && retryable(&response) {
        refresh_metadata().await?;
        tokio::time::sleep(backoff * attempt).await;
        attempt += 1;
        response = match send().await {
            Ok(response) => response,
            Err(error) => {
                refresh_after_failed_attempt(&mut refresh_metadata).await;
                return Err(error);
            }
        };
    }
    Ok(response)
}

/// Best-effort metadata refresh after a failed (never-replayed) mutation
/// attempt. Logs and swallows only the refresh error so the caller can return
/// the original failure unchanged.
async fn refresh_after_failed_attempt<Refresh>(refresh_metadata: &mut Refresh)
where
    Refresh: AsyncFnMut() -> Result<()>,
{
    if let Err(error) = refresh_metadata().await {
        tracing::warn!(
            %error,
            "best-effort metadata refresh after a failed mutation attempt failed"
        );
    }
}

/// Whether every item of a non-empty response reported `NOT_CONTROLLER`.
///
/// An empty response returns `false` (nothing proves the request was rejected
/// as a whole), and a mixed response returns `false` because at least one item
/// may have been applied by the broker.
fn all_items_not_controller(codes: impl Iterator<Item = i16>) -> bool {
    let mut seen = false;
    for code in codes {
        seen = true;
        if KafkaErrorCode::from_i16(code) != KafkaErrorCode::NOT_CONTROLLER {
            return false;
        }
    }
    seen
}

/// Map a `CreateTopicsResponse` into user-facing per-topic results in request
/// order.
///
/// A requested topic omitted from the response is reported as
/// `UNKNOWN_SERVER_ERROR` so it cannot silently disappear; unexpected extra
/// entries are appended after the requested ones.
fn map_create_topics_response(
    requested: &[NewTopic],
    response: CreateTopicsResponse,
) -> Vec<AdminTopicResult> {
    let mut by_name: HashMap<
        String,
        crate::protocol::create_topics_response::CreatableTopicResult,
    > = response
        .topics
        .into_iter()
        .map(|topic| (topic.name.clone(), topic))
        .collect();
    let mut results = Vec::with_capacity(requested.len());
    for topic in requested {
        match by_name.remove(&topic.name) {
            Some(t) => results.push(AdminTopicResult {
                name: t.name,
                error_code: KafkaErrorCode::from_i16(t.error_code),
                error_message: t.error_message,
            }),
            None => {
                tracing::warn!(
                    topic = %topic.name,
                    "CreateTopics response omitted a requested topic"
                );
                results.push(AdminTopicResult {
                    name: topic.name.clone(),
                    error_code: UNKNOWN_SERVER_ERROR,
                    error_message: Some("CreateTopics response omitted this topic".to_string()),
                });
            }
        }
    }
    for (_, t) in by_name {
        tracing::warn!(
            topic = %t.name,
            "CreateTopics response contained an unexpected topic"
        );
        results.push(AdminTopicResult {
            name: t.name,
            error_code: KafkaErrorCode::from_i16(t.error_code),
            error_message: t.error_message,
        });
    }
    results
}

/// Map a `DeleteTopicsResponse` into user-facing per-topic results in request
/// order.
///
/// A requested topic omitted from the response is reported as
/// `UNKNOWN_SERVER_ERROR`; entries without a topic name cannot be matched to
/// a request and are appended (with an empty name) after the requested ones.
fn map_delete_topics_response(
    requested: &[String],
    response: DeleteTopicsResponse,
) -> Vec<AdminTopicResult> {
    let mut by_name: HashMap<
        String,
        crate::protocol::delete_topics_response::DeletableTopicResult,
    > = HashMap::new();
    let mut unmatched = Vec::new();
    for r in response.responses {
        match r.name.clone() {
            Some(name) => {
                by_name.insert(name, r);
            }
            None => unmatched.push(r),
        }
    }
    let mut results = Vec::with_capacity(requested.len());
    for name in requested {
        match by_name.remove(name) {
            Some(r) => results.push(AdminTopicResult {
                name: name.clone(),
                error_code: KafkaErrorCode::from_i16(r.error_code),
                error_message: r.error_message,
            }),
            None => {
                tracing::warn!(
                    topic = %name,
                    "DeleteTopics response omitted a requested topic"
                );
                results.push(AdminTopicResult {
                    name: name.clone(),
                    error_code: UNKNOWN_SERVER_ERROR,
                    error_message: Some("DeleteTopics response omitted this topic".to_string()),
                });
            }
        }
    }
    for (_, r) in by_name {
        tracing::warn!(
            topic = %r.name.as_deref().unwrap_or(""),
            "DeleteTopics response contained an unexpected topic"
        );
        results.push(AdminTopicResult {
            name: r.name.unwrap_or_default(),
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
        });
    }
    for r in unmatched {
        tracing::warn!(
            topic_id = %r.topic_id,
            error_code = %KafkaErrorCode::from_i16(r.error_code),
            "DeleteTopics response omitted the topic name"
        );
        results.push(AdminTopicResult {
            name: String::new(),
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
        });
    }
    results
}

/// Whether a `CreateTopics` response is a non-empty all-`NOT_CONTROLLER`
/// response and is therefore safe to retry.
fn create_topics_needs_controller_retry(response: &CreateTopicsResponse) -> bool {
    all_items_not_controller(response.topics.iter().map(|t| t.error_code))
}

/// Whether a `DeleteTopics` response is a non-empty all-`NOT_CONTROLLER`
/// response and is therefore safe to retry.
fn delete_topics_needs_controller_retry(response: &DeleteTopicsResponse) -> bool {
    all_items_not_controller(response.responses.iter().map(|r| r.error_code))
}

/// Whether a `CreateAcls` response is a non-empty all-`NOT_CONTROLLER`
/// response and is therefore safe to retry.
fn create_acls_needs_controller_retry(response: &CreateAclsResponse) -> bool {
    all_items_not_controller(response.results.iter().map(|r| r.error_code))
}

/// Whether a `DeleteAcls` response is a non-empty all-`NOT_CONTROLLER`
/// response and is therefore safe to retry.
fn delete_acls_needs_controller_retry(response: &DeleteAclsResponse) -> bool {
    all_items_not_controller(response.filter_results.iter().map(|r| r.error_code))
}

/// Whether an `AlterConfigs` response is a non-empty all-`NOT_CONTROLLER`
/// response and is therefore safe to retry.
fn alter_configs_needs_controller_retry(response: &AlterConfigsResponse) -> bool {
    all_items_not_controller(response.responses.iter().map(|r| r.error_code))
}

/// Extract the error code from a `FindCoordinatorResponse`, checking both the
/// top-level (legacy) field and the per-coordinator entry.
fn coordinator_error_code(response: &FindCoordinatorResponse) -> i16 {
    if response.error_code != 0 {
        return response.error_code;
    }
    response
        .coordinators
        .first()
        .map(|c| c.error_code)
        .unwrap_or(0)
}

/// Extract `(host, port)` from a `FindCoordinatorResponse`, supporting both the
/// legacy top-level fields and the v4+ coordinator list. Returns `None` when
/// neither carries a host.
fn coordinator_host_port(response: &FindCoordinatorResponse) -> Option<(String, i32)> {
    if !response.host.is_empty() {
        return Some((response.host.clone(), response.port));
    }
    response
        .coordinators
        .first()
        .filter(|c| !c.host.is_empty())
        .map(|c| (c.host.clone(), c.port))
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

/// Map an `OffsetCommitResponse` into per-partition results.
///
/// `topic_names` maps the topic IDs sent in the request back to names, because
/// OffsetCommit v10+ responses omit the name.
fn map_offset_commit_response(
    response: &OffsetCommitResponse,
    topic_names: &HashMap<uuid::Uuid, String>,
) -> Vec<OffsetCommitResult> {
    let mut results = Vec::new();
    for topic in &response.topics {
        let name = if !topic.name.is_empty() {
            Some(topic.name.clone())
        } else {
            topic_names.get(&topic.topic_id).cloned()
        };
        let topic_id = (!topic.topic_id.is_nil()).then_some(topic.topic_id);
        for partition in &topic.partitions {
            results.push(OffsetCommitResult {
                topic: name.clone(),
                topic_id,
                partition: partition.partition_index,
                error_code: KafkaErrorCode::from_i16(partition.error_code),
            });
        }
    }
    results
}

/// Kafka error code used in per-partition/per-group results when an operation
/// failed before a broker could report an error code.
///
/// Uses the central classification: a broker-reported code is forwarded
/// as-is ([`KafkaError::broker_code`]); timeouts map to `REQUEST_TIMED_OUT`,
/// other connection errors ([`KafkaError::is_connection_error`]) map to
/// `NETWORK_EXCEPTION`, and anything else to `UNKNOWN_SERVER_ERROR`.
fn transport_failure_code(error: &KafkaError) -> KafkaErrorCode {
    if let Some(code) = error.broker_code() {
        return code;
    }
    if matches!(error, KafkaError::RequestTimeout) {
        return KafkaErrorCode::REQUEST_TIMED_OUT;
    }
    if error.is_connection_error() {
        return KafkaErrorCode::NETWORK_EXCEPTION;
    }
    UNKNOWN_SERVER_ERROR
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

/// Split offset-commit topics into resolvable topics to send and local
/// per-partition `UNKNOWN_TOPIC_ID` results for unresolvable ones.
///
/// OffsetCommit v10+ addresses topics only by topic ID. Sending unresolved
/// topics with a nil UUID would make multiple unknown topics indistinguishable
/// on the wire, so they are never sent: each requested partition is reported
/// locally with `UNKNOWN_TOPIC_ID` and the requested topic name preserved.
fn build_offset_commit_request(
    topics: &BTreeMap<String, Vec<OffsetCommitRequestPartition>>,
    ids: &HashMap<String, uuid::Uuid>,
) -> (
    Vec<OffsetCommitRequestTopic>,
    HashMap<uuid::Uuid, String>,
    Vec<OffsetCommitResult>,
) {
    let mut request_topics = Vec::new();
    let mut name_by_id: HashMap<uuid::Uuid, String> = HashMap::new();
    let mut local_results = Vec::new();
    for (name, partitions) in topics {
        match ids.get(name).copied().filter(|id| !id.is_nil()) {
            Some(topic_id) => {
                name_by_id.insert(topic_id, name.clone());
                request_topics.push(OffsetCommitRequestTopic {
                    name: name.clone(),
                    topic_id,
                    partitions: partitions.clone(),
                });
            }
            None => {
                for partition in partitions {
                    local_results.push(OffsetCommitResult {
                        topic: Some(name.clone()),
                        topic_id: None,
                        partition: partition.partition_index,
                        error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID,
                    });
                }
            }
        }
    }
    (request_topics, name_by_id, local_results)
}

/// Ensure every requested offset-commit partition has a result, appending a
/// synthetic `UNKNOWN_SERVER_ERROR` when the broker response omitted it, and
/// sort results by (topic, partition).
fn ensure_offset_commit_results(
    topics: &BTreeMap<String, Vec<OffsetCommitRequestPartition>>,
    results: &mut Vec<OffsetCommitResult>,
) {
    for (name, partitions) in topics {
        for partition in partitions {
            let present = results.iter().any(|r| {
                r.topic.as_deref() == Some(name.as_str())
                    && r.partition == partition.partition_index
            });
            if !present {
                tracing::warn!(
                    topic = %name,
                    partition = partition.partition_index,
                    "OffsetCommit response omitted a requested partition"
                );
                results.push(OffsetCommitResult {
                    topic: Some(name.clone()),
                    topic_id: None,
                    partition: partition.partition_index,
                    error_code: UNKNOWN_SERVER_ERROR,
                });
            }
        }
    }
    results.sort_by(|a, b| {
        a.topic
            .cmp(&b.topic)
            .then_with(|| a.partition.cmp(&b.partition))
    });
}

/// Map a `CreateAclsResponse` into user-facing per-ACL results.
///
/// The response has no resource identity, so missing entries can only be
/// detected by count: any requested ACL without a result is reported as
/// `UNKNOWN_SERVER_ERROR`.
fn map_create_acls_response(
    requested: usize,
    response: CreateAclsResponse,
) -> Vec<AclCreationResult> {
    let mut results: Vec<AclCreationResult> = response
        .results
        .into_iter()
        .map(|r| AclCreationResult {
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
        })
        .collect();
    if results.len() < requested {
        tracing::warn!(
            requested,
            got = results.len(),
            "CreateAcls response omitted results"
        );
        for _ in results.len()..requested {
            results.push(AclCreationResult {
                error_code: UNKNOWN_SERVER_ERROR,
                error_message: Some("CreateAcls response omitted this ACL".to_string()),
            });
        }
    }
    results
}

/// Map a `DeleteAclsResponse` into user-facing per-filter results.
///
/// The response has no filter identity, so missing entries can only be detected
/// by count: any requested filter without a result is reported as
/// `UNKNOWN_SERVER_ERROR`.
fn map_delete_acls_response(
    requested: usize,
    response: DeleteAclsResponse,
) -> Vec<AclDeleteResult> {
    let mut results: Vec<AclDeleteResult> = response
        .filter_results
        .into_iter()
        .map(|r| AclDeleteResult {
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
            matching_acls: r
                .matching_acls
                .into_iter()
                .map(|m| AclBinding {
                    resource_type: AclResourceType::from_i8(m.resource_type),
                    resource_name: m.resource_name,
                    pattern_type: AclPatternType::from_i8(m.pattern_type),
                    principal: m.principal,
                    host: m.host,
                    operation: AclOperation::from_i8(m.operation),
                    permission_type: AclPermissionType::from_i8(m.permission_type),
                })
                .collect(),
        })
        .collect();
    if results.len() < requested {
        tracing::warn!(
            requested,
            got = results.len(),
            "DeleteAcls response omitted results"
        );
        for _ in results.len()..requested {
            results.push(AclDeleteResult {
                error_code: UNKNOWN_SERVER_ERROR,
                error_message: Some("DeleteAcls response omitted this filter result".to_string()),
                matching_acls: Vec::new(),
            });
        }
    }
    results
}

/// Convert one `MetadataResponseTopic` into an [`AdminTopicDescription`].
fn topic_description(topic: MetadataResponseTopic) -> AdminTopicDescription {
    let partitions = topic
        .partitions
        .iter()
        .map(|p| AdminPartitionInfo {
            partition: p.partition_index,
            leader_id: p.leader_id,
            replicas: p.replica_nodes.clone(),
            isr: p.isr_nodes.clone(),
        })
        .collect();
    AdminTopicDescription {
        name: topic.name.unwrap_or_default(),
        error_code: KafkaErrorCode::from_i16(topic.error_code),
        internal: topic.is_internal,
        partitions,
    }
}

/// Map a `MetadataResponse` into per-topic descriptions in request order.
///
/// A requested topic omitted from the response is reported as
/// `UNKNOWN_SERVER_ERROR` so it cannot silently disappear; unexpected extra
/// entries are appended after the requested ones.
fn map_describe_topics_response(
    requested: &[String],
    response: MetadataResponse,
) -> Vec<AdminTopicDescription> {
    let mut by_name: HashMap<String, MetadataResponseTopic> = HashMap::new();
    let mut unnamed = Vec::new();
    for topic in response.topics {
        match topic.name.clone() {
            Some(name) => {
                by_name.insert(name, topic);
            }
            None => unnamed.push(topic),
        }
    }
    let mut descriptions = Vec::with_capacity(requested.len());
    for name in requested {
        match by_name.remove(name) {
            Some(topic) => descriptions.push(topic_description(topic)),
            None => {
                tracing::warn!(
                    topic = %name,
                    "Metadata response omitted a requested topic"
                );
                descriptions.push(AdminTopicDescription {
                    name: name.clone(),
                    error_code: UNKNOWN_SERVER_ERROR,
                    internal: false,
                    partitions: Vec::new(),
                });
            }
        }
    }
    for (name, topic) in by_name {
        tracing::warn!(
            topic = %name,
            "Metadata response contained an unexpected topic"
        );
        descriptions.push(topic_description(topic));
    }
    for topic in unnamed {
        descriptions.push(topic_description(topic));
    }
    descriptions
}

/// Result of inspecting one `DescribeConfigs` response for a numeric broker
/// config key.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BrokerConfigProbe {
    /// The key was present with a valid `usize` value.
    Found(usize),
    /// The broker answered cleanly; the key is absent or has no value.
    Absent,
    /// The broker answered, but the response was unusable: a non-zero resource
    /// error code or no result entries (empty `results`).
    ResponseError {
        code: KafkaErrorCode,
        message: String,
    },
}

/// Per-broker outcome of querying a broker config key.
#[derive(Debug, Clone)]
enum BrokerConfigOutcome {
    Found(usize),
    Absent,
    Failed(BrokerConnError),
}

/// Classify one `DescribeConfigs` response for `key`.
///
/// Returns `Err(InvalidConfiguration)` when the key is present with a value
/// that is not a valid `usize`.
fn probe_broker_config_response(
    key: &str,
    response: &DescribeConfigsResponse,
) -> Result<BrokerConfigProbe> {
    if response.results.is_empty() {
        return Ok(BrokerConfigProbe::ResponseError {
            code: UNKNOWN_SERVER_ERROR,
            message: "DescribeConfigs response contained no results".to_string(),
        });
    }
    for result in &response.results {
        let code = KafkaErrorCode::from_i16(result.error_code);
        if !code.is_ok() {
            let message = match result.error_message.as_deref() {
                Some(message) => format!("{code}: {message}"),
                None => code.to_string(),
            };
            return Ok(BrokerConfigProbe::ResponseError { code, message });
        }
        for config in &result.configs {
            if config.name != key {
                continue;
            }
            // Key present without a value: keep searching other results /
            // brokers; it does not short-circuit the lookup.
            if let Some(value) = config.value.as_deref() {
                return value
                    .parse::<usize>()
                    .map(BrokerConfigProbe::Found)
                    .map_err(|_| {
                        KafkaError::InvalidConfiguration(format!(
                            "broker config '{key}' has non-integer value '{value}'"
                        ))
                    });
            }
        }
    }
    Ok(BrokerConfigProbe::Absent)
}

/// Combine per-broker config probe outcomes.
///
/// - any `Found` value is a definitive answer (`Ok(Some(value))`); failures on
///   other brokers are logged and reported via `tracing` but do not hide it;
/// - if no value was found and any broker failed (transport error, unusable or
///   empty response), return `Err(NoBrokerAvailable)` listing every failure;
/// - only when every broker answered cleanly without exposing a value is
///   `Ok(None)` returned.
fn merge_broker_config_outcomes(
    outcomes: Vec<BrokerConfigOutcome>,
    operation: &str,
) -> Result<Option<usize>> {
    let mut found = None;
    let mut failures: Vec<BrokerConnError> = Vec::new();
    let mut absent = 0usize;
    for outcome in outcomes {
        match outcome {
            BrokerConfigOutcome::Found(value) => {
                if found.is_none() {
                    found = Some(value);
                }
            }
            BrokerConfigOutcome::Absent => absent += 1,
            BrokerConfigOutcome::Failed(failure) => failures.push(failure),
        }
    }

    if let Some(value) = found {
        if !failures.is_empty() {
            tracing::warn!(
                operation,
                failures = failures.len(),
                "broker config value found on one broker, but some broker queries failed: {}",
                failures
                    .iter()
                    .map(|failure| failure.to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            );
        }
        return Ok(Some(value));
    }

    if !failures.is_empty() {
        return Err(KafkaError::NoBrokerAvailable(BrokerConnErrors(failures)));
    }

    if absent > 0 {
        Ok(None)
    } else {
        Err(KafkaError::BrokerError {
            operation: operation.to_string(),
            code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
            message: "no broker answered the DescribeConfigs query".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::alter_configs_response::AlterConfigsResourceResponse;
    use crate::protocol::create_acls_response::AclCreationResult as ProtoAclCreationResult;
    use crate::protocol::create_topics_response::CreatableTopicResult;
    use crate::protocol::delete_acls_response::DeleteAclsFilterResult;
    use crate::protocol::delete_topics_response::DeletableTopicResult;
    use crate::protocol::describe_configs_response::{
        DescribeConfigsResourceResult, DescribeConfigsResult,
    };
    use crate::protocol::offset_commit_response::{
        OffsetCommitResponsePartition, OffsetCommitResponseTopic,
    };
    use crate::protocol::offset_fetch_response::{
        OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
    };
    use std::cell::Cell;

    #[derive(Debug, Clone, Copy)]
    struct FakeResponse {
        not_controller: bool,
    }

    #[tokio::test]
    async fn controller_transport_error_is_not_replayed() {
        let sends = Cell::new(0u32);
        let refreshes = Cell::new(0u32);

        let result: Result<FakeResponse> = run_controller_mutation(
            5,
            Duration::from_millis(1),
            async || {
                sends.set(sends.get() + 1);
                Err::<FakeResponse, KafkaError>(KafkaError::RequestTimeout)
            },
            |response: &FakeResponse| response.not_controller,
            async || {
                refreshes.set(refreshes.get() + 1);
                Ok::<(), KafkaError>(())
            },
        )
        .await;

        assert!(
            matches!(result, Err(KafkaError::RequestTimeout)),
            "transport error must be returned unchanged"
        );
        assert_eq!(
            sends.get(),
            1,
            "a mutation whose outcome is unknown must not be replayed"
        );
        assert_eq!(
            refreshes.get(),
            1,
            "metadata is refreshed best-effort after a failed attempt"
        );
    }

    #[tokio::test]
    async fn controller_transport_error_is_preserved_when_recovery_refresh_fails() {
        let sends = Cell::new(0u32);
        let refreshes = Cell::new(0u32);

        let result: Result<FakeResponse> = run_controller_mutation(
            5,
            Duration::from_millis(1),
            async || {
                sends.set(sends.get() + 1);
                Err::<FakeResponse, KafkaError>(KafkaError::RequestTimeout)
            },
            |response: &FakeResponse| response.not_controller,
            async || {
                refreshes.set(refreshes.get() + 1);
                Err::<(), KafkaError>(KafkaError::NoBrokerAvailable(BrokerConnErrors(Vec::new())))
            },
        )
        .await;

        assert!(
            matches!(result, Err(KafkaError::RequestTimeout)),
            "a failed recovery refresh must not mask the original error"
        );
        assert_eq!(sends.get(), 1, "still no replay");
        assert_eq!(refreshes.get(), 1, "recovery refresh was attempted");
    }

    #[tokio::test]
    async fn controller_not_controller_response_is_retried_after_refresh() {
        let sends = Cell::new(0u32);
        let refreshes = Cell::new(0u32);

        let response = run_controller_mutation(
            5,
            Duration::from_millis(1),
            async || {
                let attempt = sends.get() + 1;
                sends.set(attempt);
                Ok::<FakeResponse, KafkaError>(FakeResponse {
                    not_controller: attempt == 1,
                })
            },
            |response: &FakeResponse| response.not_controller,
            async || {
                refreshes.set(refreshes.get() + 1);
                Ok::<(), KafkaError>(())
            },
        )
        .await
        .expect("retry should succeed");

        assert!(!response.not_controller);
        assert_eq!(sends.get(), 2, "exactly one retry after NOT_CONTROLLER");
        assert_eq!(refreshes.get(), 1, "routing state is refreshed once");
    }

    #[tokio::test]
    async fn controller_retries_are_bounded() {
        let sends = Cell::new(0u32);
        let refreshes = Cell::new(0u32);

        let response = run_controller_mutation(
            3,
            Duration::from_millis(1),
            async || {
                sends.set(sends.get() + 1);
                Ok::<FakeResponse, KafkaError>(FakeResponse {
                    not_controller: true,
                })
            },
            |response: &FakeResponse| response.not_controller,
            async || {
                refreshes.set(refreshes.get() + 1);
                Ok::<(), KafkaError>(())
            },
        )
        .await
        .expect("last response is returned even when retries are exhausted");

        assert!(response.not_controller);
        assert_eq!(sends.get(), 3);
        assert_eq!(refreshes.get(), 2);
    }

    #[tokio::test]
    async fn controller_non_routing_response_is_not_retried() {
        let sends = Cell::new(0u32);
        let response = run_controller_mutation(
            5,
            Duration::from_millis(1),
            async || {
                sends.set(sends.get() + 1);
                Ok::<FakeResponse, KafkaError>(FakeResponse {
                    not_controller: false,
                })
            },
            |response: &FakeResponse| response.not_controller,
            async || Ok::<(), KafkaError>(()),
        )
        .await
        .expect("first response is returned");

        assert!(!response.not_controller);
        assert_eq!(sends.get(), 1, "non-routing responses are not retried");
    }

    #[test]
    fn controller_retry_requires_all_items_not_controller() {
        // CreateTopics: empty and mixed responses must not be replayed.
        let mut create = CreateTopicsResponse::default();
        assert!(
            !create_topics_needs_controller_retry(&create),
            "empty response is not retried"
        );
        create.topics.push(CreatableTopicResult {
            name: "a".to_string(),
            error_code: KafkaErrorCode::NOT_CONTROLLER.code(),
            ..Default::default()
        });
        create.topics.push(CreatableTopicResult {
            name: "b".to_string(),
            error_code: KafkaErrorCode::TOPIC_ALREADY_EXISTS.code(),
            ..Default::default()
        });
        assert!(
            !create_topics_needs_controller_retry(&create),
            "mixed response must not be replayed as a whole"
        );
        create.topics[1].error_code = KafkaErrorCode::NOT_CONTROLLER.code();
        assert!(
            create_topics_needs_controller_retry(&create),
            "all NOT_CONTROLLER is safe to retry"
        );

        // DeleteTopics.
        let mut delete = DeleteTopicsResponse::default();
        assert!(!delete_topics_needs_controller_retry(&delete));
        delete.responses.push(DeletableTopicResult {
            name: Some("a".to_string()),
            error_code: KafkaErrorCode::NOT_CONTROLLER.code(),
            ..Default::default()
        });
        delete.responses.push(DeletableTopicResult {
            name: Some("b".to_string()),
            error_code: KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION.code(),
            ..Default::default()
        });
        assert!(!delete_topics_needs_controller_retry(&delete));
        delete.responses[1].error_code = KafkaErrorCode::NOT_CONTROLLER.code();
        assert!(delete_topics_needs_controller_retry(&delete));

        // CreateAcls.
        let mut create_acls = CreateAclsResponse::default();
        assert!(!create_acls_needs_controller_retry(&create_acls));
        create_acls.results.push(ProtoAclCreationResult {
            error_code: KafkaErrorCode::NOT_CONTROLLER.code(),
            error_message: None,
        });
        create_acls.results.push(ProtoAclCreationResult {
            error_code: KafkaErrorCode::SECURITY_DISABLED.code(),
            error_message: None,
        });
        assert!(!create_acls_needs_controller_retry(&create_acls));
        create_acls.results[1].error_code = KafkaErrorCode::NOT_CONTROLLER.code();
        assert!(create_acls_needs_controller_retry(&create_acls));

        // DeleteAcls.
        let mut delete_acls = DeleteAclsResponse::default();
        assert!(!delete_acls_needs_controller_retry(&delete_acls));
        delete_acls.filter_results.push(DeleteAclsFilterResult {
            error_code: KafkaErrorCode::NOT_CONTROLLER.code(),
            error_message: None,
            matching_acls: Vec::new(),
        });
        delete_acls.filter_results.push(DeleteAclsFilterResult {
            error_code: UNKNOWN_SERVER_ERROR.code(),
            error_message: None,
            matching_acls: Vec::new(),
        });
        assert!(!delete_acls_needs_controller_retry(&delete_acls));
        delete_acls.filter_results[1].error_code = KafkaErrorCode::NOT_CONTROLLER.code();
        assert!(delete_acls_needs_controller_retry(&delete_acls));

        // AlterConfigs.
        let mut alter = AlterConfigsResponse::default();
        assert!(!alter_configs_needs_controller_retry(&alter));
        alter.responses.push(AlterConfigsResourceResponse {
            error_code: KafkaErrorCode::NOT_CONTROLLER.code(),
            error_message: None,
            resource_type: 2,
            resource_name: "a".to_string(),
        });
        alter.responses.push(AlterConfigsResourceResponse {
            error_code: KafkaErrorCode::INVALID_REQUEST.code(),
            error_message: None,
            resource_type: 2,
            resource_name: "b".to_string(),
        });
        assert!(!alter_configs_needs_controller_retry(&alter));
        alter.responses[1].error_code = KafkaErrorCode::NOT_CONTROLLER.code();
        assert!(alter_configs_needs_controller_retry(&alter));
    }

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
    fn offset_commit_response_maps_topic_ids_back_to_names() {
        let topic_id = uuid::Uuid::from_u128(7);
        let response = OffsetCommitResponse {
            topics: vec![OffsetCommitResponseTopic {
                name: String::new(),
                topic_id,
                partitions: vec![OffsetCommitResponsePartition {
                    partition_index: 3,
                    error_code: 0,
                }],
            }],
            ..Default::default()
        };
        let topic_names = HashMap::from([(topic_id, "orders".to_string())]);

        let results = map_offset_commit_response(&response, &topic_names);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].topic.as_deref(), Some("orders"));
        assert_eq!(results[0].topic_id, Some(topic_id));
        assert_eq!(results[0].partition, 3);
        assert!(results[0].error_code.is_ok());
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

    fn offset_commit_partition(partition_index: i32) -> OffsetCommitRequestPartition {
        OffsetCommitRequestPartition {
            partition_index,
            committed_offset: 42,
            committed_leader_epoch: -1,
            committed_metadata: None,
        }
    }

    #[test]
    fn offset_commit_unknown_topics_are_reported_locally_without_nil_ids() {
        // Single unknown topic with two partitions.
        let topics = BTreeMap::from([(
            "ghost".to_string(),
            vec![offset_commit_partition(0), offset_commit_partition(2)],
        )]);
        let (request_topics, name_by_id, local) =
            build_offset_commit_request(&topics, &HashMap::new());
        assert!(request_topics.is_empty(), "no nil-UUID topic may be sent");
        assert!(name_by_id.is_empty());
        assert_eq!(local.len(), 2);
        for (result, expected_partition) in local.iter().zip([0, 2]) {
            assert_eq!(result.topic.as_deref(), Some("ghost"));
            assert_eq!(result.topic_id, None);
            assert_eq!(result.partition, expected_partition);
            assert_eq!(result.error_code, KafkaErrorCode::UNKNOWN_TOPIC_ID);
        }

        // Multiple unknown topics keep their distinct names and are still not
        // sent (they cannot be distinguished on the wire by a nil ID).
        let topics = BTreeMap::from([
            ("alpha".to_string(), vec![offset_commit_partition(0)]),
            ("beta".to_string(), vec![offset_commit_partition(1)]),
        ]);
        let (request_topics, _, local) = build_offset_commit_request(&topics, &HashMap::new());
        assert!(request_topics.is_empty());
        let names: Vec<_> = local.iter().map(|r| r.topic.clone().unwrap()).collect();
        assert_eq!(names, vec!["alpha".to_string(), "beta".to_string()]);
        assert!(
            local
                .iter()
                .all(|r| r.error_code == KafkaErrorCode::UNKNOWN_TOPIC_ID && r.topic_id.is_none())
        );

        // Mixed: only the resolved topic is sent; the unknown topic is local.
        let topic_id = uuid::Uuid::from_u128(7);
        let topics = BTreeMap::from([
            ("ghost".to_string(), vec![offset_commit_partition(0)]),
            ("orders".to_string(), vec![offset_commit_partition(0)]),
        ]);
        let ids = HashMap::from([("orders".to_string(), topic_id)]);
        let (request_topics, name_by_id, local) = build_offset_commit_request(&topics, &ids);
        assert_eq!(request_topics.len(), 1);
        assert_eq!(request_topics[0].name, "orders");
        assert_eq!(request_topics[0].topic_id, topic_id);
        assert_eq!(
            name_by_id.get(&topic_id).map(String::as_str),
            Some("orders")
        );
        assert_eq!(local.len(), 1);
        assert_eq!(local[0].topic.as_deref(), Some("ghost"));
        assert_eq!(local[0].error_code, KafkaErrorCode::UNKNOWN_TOPIC_ID);

        // A nil UUID in the resolved map is treated as unresolved.
        let ids = HashMap::from([("orders".to_string(), uuid::Uuid::nil())]);
        let topics = BTreeMap::from([("orders".to_string(), vec![offset_commit_partition(0)])]);
        let (request_topics, _, local) = build_offset_commit_request(&topics, &ids);
        assert!(request_topics.is_empty());
        assert_eq!(local.len(), 1);
    }

    #[test]
    fn offset_commit_missing_response_partitions_are_reported_and_sorted() {
        let topics = BTreeMap::from([
            ("zeta".to_string(), vec![offset_commit_partition(1)]),
            (
                "alpha".to_string(),
                vec![offset_commit_partition(1), offset_commit_partition(0)],
            ),
        ]);
        // Broker only reported zeta:1 and alpha:1 — alpha:0 is missing.
        let mut results = vec![
            OffsetCommitResult {
                topic: Some("zeta".to_string()),
                topic_id: None,
                partition: 1,
                error_code: KafkaErrorCode::NONE,
            },
            OffsetCommitResult {
                topic: Some("alpha".to_string()),
                topic_id: None,
                partition: 1,
                error_code: KafkaErrorCode::NONE,
            },
        ];

        ensure_offset_commit_results(&topics, &mut results);

        assert_eq!(results.len(), 3);
        // Sorted by (topic, partition): alpha:0, alpha:1, zeta:1.
        assert_eq!(results[0].topic.as_deref(), Some("alpha"));
        assert_eq!(results[0].partition, 0);
        assert_eq!(results[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(results[1].topic.as_deref(), Some("alpha"));
        assert_eq!(results[1].partition, 1);
        assert!(results[1].error_code.is_ok());
        assert_eq!(results[2].topic.as_deref(), Some("zeta"));
        assert_eq!(results[2].partition, 1);
    }

    #[test]
    fn creatable_topic_forces_minus_one_for_replica_assignments() {
        let uniform = NewTopic::new("uniform", 3, 2).with_config("retention.ms", "1000");
        let spec = creatable_topic(&uniform);
        assert_eq!(spec.name, "uniform");
        assert_eq!(spec.num_partitions, 3);
        assert_eq!(spec.replication_factor, 2);
        assert!(spec.assignments.is_empty());
        assert_eq!(spec.configs.len(), 1);
        assert_eq!(spec.configs[0].name, "retention.ms");
        assert_eq!(spec.configs[0].value.as_deref(), Some("1000"));

        // Realistic (non -1) values must be ignored when assignments are given:
        // Kafka requires -1/-1 on the wire for manual replica assignments.
        let assigned =
            NewTopic::new("assigned", 4, 3).with_replica_assignments(vec![vec![1, 2], vec![2, 3]]);
        let spec = creatable_topic(&assigned);
        assert_eq!(spec.name, "assigned");
        assert_eq!(
            spec.num_partitions, -1,
            "assignments require num_partitions=-1"
        );
        assert_eq!(
            spec.replication_factor, -1,
            "assignments require replication_factor=-1"
        );
        assert_eq!(spec.assignments.len(), 2);
        assert_eq!(spec.assignments[0].partition_index, 0);
        assert_eq!(spec.assignments[0].broker_ids, vec![1, 2]);
        assert_eq!(spec.assignments[1].partition_index, 1);
        assert_eq!(spec.assignments[1].broker_ids, vec![2, 3]);

        // Passing -1 explicitly keeps working.
        let explicit = NewTopic::new("explicit", -1, -1).with_replica_assignments(vec![vec![0]]);
        let spec = creatable_topic(&explicit);
        assert_eq!(spec.num_partitions, -1);
        assert_eq!(spec.replication_factor, -1);
        assert_eq!(spec.assignments.len(), 1);
    }

    #[test]
    fn topic_response_mapping_reports_missing_entries() {
        let requested_topics = vec![NewTopic::new("a", 1, 1), NewTopic::new("b", 1, 1)];
        let create = CreateTopicsResponse {
            topics: vec![CreatableTopicResult {
                name: "b".to_string(),
                error_code: 0,
                ..Default::default()
            }],
            ..Default::default()
        };
        let results = map_create_topics_response(&requested_topics, create);
        assert_eq!(results.len(), 2, "missing topic must not disappear");
        assert_eq!(results[0].name, "a");
        assert_eq!(results[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(results[1].name, "b");
        assert!(results[1].error_code.is_ok());

        let requested = vec!["a".to_string(), "b".to_string()];
        let delete = DeleteTopicsResponse {
            responses: vec![
                DeletableTopicResult {
                    name: Some("b".to_string()),
                    error_code: 0,
                    ..Default::default()
                },
                DeletableTopicResult {
                    name: None,
                    error_code: KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION.code(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let results = map_delete_topics_response(&requested, delete);
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].name, "a");
        assert_eq!(results[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(results[1].name, "b");
        assert!(results[1].error_code.is_ok());
        // Unnamed entry cannot be matched; it is appended with an empty name.
        assert_eq!(results[2].name, "");
        assert_eq!(
            results[2].error_code,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
        );

        let requested = vec!["a".to_string(), "b".to_string()];
        let metadata = MetadataResponse {
            topics: vec![MetadataResponseTopic {
                name: Some("b".to_string()),
                error_code: 0,
                ..Default::default()
            }],
            ..Default::default()
        };
        let descriptions = map_describe_topics_response(&requested, metadata);
        assert_eq!(descriptions.len(), 2);
        assert_eq!(descriptions[0].name, "a");
        assert_eq!(descriptions[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(descriptions[1].name, "b");
        assert!(descriptions[1].error_code.is_ok());
    }

    #[test]
    fn acl_response_mapping_fills_missing_entries() {
        let response = CreateAclsResponse {
            results: vec![ProtoAclCreationResult {
                error_code: 0,
                error_message: None,
            }],
            ..Default::default()
        };
        let creation = map_create_acls_response(2, response);
        assert_eq!(creation.len(), 2);
        assert!(creation[0].error_code.is_ok());
        assert_eq!(creation[1].error_code, UNKNOWN_SERVER_ERROR);

        let deletion = map_delete_acls_response(1, DeleteAclsResponse::default());
        assert_eq!(deletion.len(), 1);
        assert_eq!(deletion[0].error_code, UNKNOWN_SERVER_ERROR);
        assert!(deletion[0].matching_acls.is_empty());
    }

    fn config_entry(name: &str, value: Option<&str>) -> DescribeConfigsResourceResult {
        DescribeConfigsResourceResult {
            name: name.to_string(),
            value: value.map(str::to_string),
            ..Default::default()
        }
    }

    fn config_result(
        error_code: i16,
        error_message: Option<&str>,
        configs: Vec<DescribeConfigsResourceResult>,
    ) -> DescribeConfigsResult {
        DescribeConfigsResult {
            error_code,
            error_message: error_message.map(str::to_string),
            resource_type: 4,
            resource_name: String::new(),
            configs,
        }
    }

    fn describe_configs_response(results: Vec<DescribeConfigsResult>) -> DescribeConfigsResponse {
        DescribeConfigsResponse {
            results,
            ..Default::default()
        }
    }

    #[test]
    fn broker_config_probe_classifies_responses() {
        let key = "offsets.topic.replication.factor";

        // Empty results is an unusable answer, not "key absent".
        assert_eq!(
            probe_broker_config_response(key, &describe_configs_response(Vec::new())).unwrap(),
            BrokerConfigProbe::ResponseError {
                code: UNKNOWN_SERVER_ERROR,
                message: "DescribeConfigs response contained no results".to_string(),
            }
        );

        // Resource-level error.
        let response = describe_configs_response(vec![config_result(
            KafkaErrorCode::UNSUPPORTED_VERSION.code(),
            Some("unsupported"),
            Vec::new(),
        )]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::ResponseError {
                code: KafkaErrorCode::UNSUPPORTED_VERSION,
                message: "UNSUPPORTED_VERSION (35): unsupported".to_string(),
            }
        );

        // Key with a numeric value.
        let response = describe_configs_response(vec![config_result(
            0,
            None,
            vec![config_entry(key, Some("3"))],
        )]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::Found(3)
        );

        // Key present with a non-numeric value is caller-visible invalid config.
        let response = describe_configs_response(vec![config_result(
            0,
            None,
            vec![config_entry(key, Some("three"))],
        )]);
        assert!(matches!(
            probe_broker_config_response(key, &response),
            Err(KafkaError::InvalidConfiguration(message)) if message.contains("three")
        ));

        // Key absent, or present without a value, is Absent (not an error).
        let response = describe_configs_response(vec![config_result(
            0,
            None,
            vec![config_entry("other.key", Some("1"))],
        )]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::Absent
        );
        let response =
            describe_configs_response(vec![config_result(0, None, vec![config_entry(key, None)])]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::Absent
        );
    }

    fn failed_outcome(addr: &str) -> BrokerConfigOutcome {
        BrokerConfigOutcome::Failed(BrokerConnError {
            addr: addr.to_string(),
            error: KafkaError::RequestTimeout,
        })
    }

    #[test]
    fn broker_config_merge_never_hides_failures() {
        let operation = "get_broker_config(test)";

        // Every broker answered cleanly without a value.
        assert_eq!(
            merge_broker_config_outcomes(
                vec![BrokerConfigOutcome::Absent, BrokerConfigOutcome::Absent],
                operation,
            )
            .unwrap(),
            None
        );

        // A null value on one broker does not short-circuit the value from
        // another broker.
        assert_eq!(
            merge_broker_config_outcomes(
                vec![BrokerConfigOutcome::Absent, BrokerConfigOutcome::Found(1),],
                operation,
            )
            .unwrap(),
            Some(1)
        );

        // A definitive value wins even if another broker failed (logged).
        assert_eq!(
            merge_broker_config_outcomes(
                vec![failed_outcome("b1:9092"), BrokerConfigOutcome::Found(3)],
                operation,
            )
            .unwrap(),
            Some(3)
        );

        // A transport failure must not be reported as Ok(None).
        match merge_broker_config_outcomes(
            vec![failed_outcome("b1:9092"), BrokerConfigOutcome::Absent],
            operation,
        ) {
            Err(KafkaError::NoBrokerAvailable(errors)) => {
                assert_eq!(errors.0.len(), 1);
                assert_eq!(errors.0[0].addr, "b1:9092");
            }
            other => panic!("expected NoBrokerAvailable, got {other:?}"),
        }

        // All brokers failed.
        assert!(matches!(
            merge_broker_config_outcomes(
                vec![failed_outcome("b1:9092"), failed_outcome("b2:9092")],
                operation,
            ),
            Err(KafkaError::NoBrokerAvailable(errors)) if errors.0.len() == 2
        ));

        // No outcomes at all is an error, never Ok(None).
        assert!(matches!(
            merge_broker_config_outcomes(Vec::new(), operation),
            Err(KafkaError::BrokerError { .. })
        ));
    }

    #[test]
    fn transport_failure_codes_are_stable() {
        assert_eq!(
            transport_failure_code(&KafkaError::RequestTimeout),
            KafkaErrorCode::REQUEST_TIMED_OUT
        );
        assert_eq!(
            transport_failure_code(&KafkaError::ConnectionClosed),
            KafkaErrorCode::NETWORK_EXCEPTION
        );
        assert_eq!(
            transport_failure_code(&KafkaError::GroupError {
                group_id: "g".to_string(),
                error: KafkaErrorCode::GROUP_ID_NOT_FOUND,
            }),
            KafkaErrorCode::GROUP_ID_NOT_FOUND
        );
        assert_eq!(
            transport_failure_code(&KafkaError::BrokerError {
                operation: "op".to_string(),
                code: KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
                message: String::new(),
            }),
            KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED
        );
    }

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
