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

mod acls;
mod configs;
mod groups;
mod offset_commit;
mod offset_fetch;
mod records;
mod topics;
mod types;

pub use acls::{
    AclBinding, AclBindingFilter, AclCreationResult, AclDeleteResult, AclOperation, AclPatternType,
    AclPermissionType, AclResourceType,
};
pub use types::{
    AdminBroker, AdminBrokerError, AdminClusterInfo, AdminGroup, AdminGroupDescription,
    AdminGroupMember, AdminPartitionInfo, AdminTopic, AdminTopicDescription, AdminTopicResult,
    ConfigEntry, DeleteRecordsResult, GroupList, GroupOffset, GroupOffsetError, GroupOffsets,
    NewTopic, OffsetCommitResult, OffsetCommitSpec,
};

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kafka_client_protocol::{Request, Response};

use crate::cluster::{ClusterClient, CoordinatorKind, CoordinatorLookup, find_coordinator};
use crate::error::{KafkaError, KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR};
use crate::protocol::alter_configs_response::AlterConfigsResponse;
use crate::protocol::create_acls_response::CreateAclsResponse;
use crate::protocol::delete_acls_response::DeleteAclsResponse;
use crate::protocol::{CreateTopicsResponse, DeleteTopicsResponse};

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

    /// Refresh the internal metadata cache (force refresh).
    pub async fn refresh_metadata(&self) -> Result<()> {
        self.cluster.refresh_metadata().await
    }

    /// Resolve the socket address of a consumer group's coordinator.
    ///
    /// Thin adapter over the shared `cluster::find_coordinator` lookup
    /// (`CoordinatorKind::Group`, `CoordinatorLookup::group_retry`):
    /// `FindCoordinator` is retried for broker-reported retryable codes per the
    /// central policy ([`KafkaError::broker_code_is_retryable`]:
    /// `COORDINATOR_NOT_AVAILABLE`, `COORDINATOR_LOAD_IN_PROGRESS`,
    /// `UNKNOWN_SERVER_ERROR`, ...), which is common while
    /// `__consumer_offsets` is being created or reassigned. A non-retryable
    /// broker error is returned as [`KafkaError::GroupError`] with its original
    /// error code; a response with no usable coordinator host/port is also
    /// `GroupError` with `COORDINATOR_NOT_AVAILABLE`. Transport errors —
    /// including coordinator DNS failures from the shared asynchronous resolver
    /// — are propagated unchanged (with their structured I/O kind/source).
    async fn find_group_coordinator(&self, group_id: &str) -> Result<SocketAddr> {
        find_coordinator(
            &self.cluster,
            group_id,
            CoordinatorKind::Group,
            CoordinatorLookup::group_retry(),
        )
        .await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::BrokerConnErrors;
    use crate::protocol::alter_configs_response::AlterConfigsResourceResponse;
    use crate::protocol::create_acls_response::AclCreationResult as ProtoAclCreationResult;
    use crate::protocol::create_topics_response::CreatableTopicResult;
    use crate::protocol::delete_acls_response::DeleteAclsFilterResult;
    use crate::protocol::delete_topics_response::DeletableTopicResult;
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
}
