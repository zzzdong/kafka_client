//! Coordinator discovery (`FindCoordinator`) shared by consumer, admin and
//! transactional producer code.
//!
//! D-06 convergence: the three former implementations (consumer
//! `find_coordinator_raw`, admin `find_group_coordinator`, producer
//! `find_coordinator`) are now thin adapters over [`find_coordinator`], which
//! owns the request shape, response parsing, asynchronous DNS resolution,
//! retry/deadline policy and error mapping.
//!
//! # Unified behaviour
//!
//! * **Request**: a single-key `FindCoordinator` request; `key_type` is derived
//!   from [`CoordinatorKind`] (`Group` = 0, `Transaction` = 1). The request is
//!   sent to any broker through `ClusterClient::send_to_any_broker`.
//! * **Response parsing**: the legacy top-level `error_code`/`host`/`port`
//!   fields (v0-v3) and the v4+ `coordinators` list are both understood in one
//!   place. The top-level error code wins when non-zero; otherwise the first
//!   coordinator entry's code is used. The legacy top-level host wins when
//!   non-empty; otherwise the first coordinator entry with a non-empty host
//!   (whitespace-only hosts count as absent) and a valid port (1-65535) is
//!   used.
//! * **DNS**: the coordinator host is resolved through the shared asynchronous
//!   `cluster::address::resolve` path. No caller uses blocking
//!   `ToSocketAddrs` or `tokio::net::lookup_host` directly any more.
//! * **Retries**: retryable broker codes follow the central
//!   [`KafkaError::broker_code_is_retryable`] policy; transport and DNS
//!   failures are retried only when the lookup opts in (`retry_transport`)
//!   **and** the central [`KafkaError::is_retryable`] classification considers
//!   them transient (TLS, authentication, configuration and protocol decode
//!   failures are terminal and returned immediately).
//!   Attempts are bounded by `max_attempts` (the first attempt always runs)
//!   and, when set, by `deadline`; each RPC wait is raced against the deadline
//!   and each backoff sleep is clamped to the remaining budget.
//! * **Deadline**: once the deadline has passed, or when an RPC is still
//!   waiting at the deadline, the lookup returns [`KafkaError::RequestTimeout`].
//!   If the attempt budget is exhausted before the deadline, the last
//!   retryable broker error is returned as the caller's structured broker
//!   error (see below) so the failure stays diagnosable.
//!
//! # Per-caller policies and error contracts
//!
//! All lookups take a [`CoordinatorLookup`] built by one of its factories:
//!
//! * **Consumer** (`CoordinatorLookup::group_once`, `CoordinatorKind::Group`):
//!   one request, no retries; the caller's state machine owns its retry loop.
//!   A broker error is [`KafkaError::GroupError`] carrying the targeted
//!   `group_id` and the original code; a missing host/port is
//!   [`KafkaError::GroupError`] with `COORDINATOR_NOT_AVAILABLE`; transport and
//!   DNS errors propagate unchanged.
//! * **Admin** (`CoordinatorLookup::group_retry`, `CoordinatorKind::Group`):
//!   up to 10 attempts with a 500 ms delay between retryable broker codes;
//!   transport and DNS errors are not retried and propagate unchanged (with
//!   their I/O kind/source). Non-retryable broker codes become
//!   [`KafkaError::GroupError`]; a missing host/port is `GroupError` with
//!   `COORDINATOR_NOT_AVAILABLE`.
//! * **Transactional producer** (`CoordinatorLookup::transaction`,
//!   `CoordinatorKind::Transaction`): up to 10 attempts, retrying retryable
//!   broker codes (500 ms) as well as transport and DNS failures (200 ms), all
//!   bounded by the caller's delivery deadline. Errors are
//!   [`KafkaError::BrokerError`] with `operation = "find_coordinator({key})"`
//!   and the broker's message retained (fallback: "broker rejected the
//!   coordinator lookup"); a missing host/port is [`KafkaError::NoCoordinator`];
//!   transport/DNS errors returned after retries keep their I/O kind/source.
//!
//! The pre-D-06 caller contracts are intentionally preserved: consumer and
//! admin keep their `GroupError` codes and the producer keeps the
//! `BrokerError`/`NoCoordinator`/`RequestTimeout` contract. The producer now
//! returns a structured broker error instead of `RequestTimeout` when retryable
//! coordinator codes exhaust all attempts before the deadline (more
//! diagnosable); a deadline that actually elapses still yields
//! `RequestTimeout`.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::time::{Instant, sleep, timeout_at};
use tracing::debug;

use super::ClusterClient;
use crate::cluster::resolve;
use crate::error::{KafkaError, Result};
use crate::protocol::{FindCoordinatorRequest, FindCoordinatorResponse};
use kafka_client_protocol::KafkaErrorCode;

/// Total attempts for the retrying coordinator lookups (admin, producer).
const RETRY_ATTEMPTS: u32 = 10;
/// Backoff between retryable broker coordinator error codes.
const BROKER_RETRY_DELAY: Duration = Duration::from_millis(500);
/// Backoff between transport/DNS failures for lookups that retry them.
const TRANSPORT_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Which coordinator namespace a `FindCoordinator` lookup targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CoordinatorKind {
    /// Consumer group coordinator (`key_type = 0`).
    Group,
    /// Transaction coordinator (`key_type = 1`).
    Transaction,
}

impl CoordinatorKind {
    /// The `key_type` value sent in the `FindCoordinator` request.
    fn key_type(self) -> i8 {
        match self {
            Self::Group => 0,
            Self::Transaction => 1,
        }
    }

    /// Short label for retry diagnostics.
    fn as_str(self) -> &'static str {
        match self {
            Self::Group => "group",
            Self::Transaction => "transaction",
        }
    }

    /// Map a broker-reported coordinator error to the caller's error contract.
    ///
    /// Group lookups keep the targeted group id and broker code in a
    /// [`KafkaError::GroupError`]. Transaction lookups return a structured
    /// [`KafkaError::BrokerError`] with `operation = "find_coordinator({key})"`
    /// and the broker's message when it sent one.
    fn broker_error(self, key: &str, error: &CoordinatorError) -> KafkaError {
        match self {
            Self::Group => KafkaError::GroupError {
                group_id: key.to_string(),
                error: error.code,
            },
            Self::Transaction => KafkaError::broker(
                format!("find_coordinator({key})"),
                error.code,
                error
                    .message
                    .clone()
                    .unwrap_or_else(|| "broker rejected the coordinator lookup".to_string()),
            ),
        }
    }

    /// Map a successful response that carried no usable host/port.
    ///
    /// Group lookups report `COORDINATOR_NOT_AVAILABLE` (the pre-D-06 admin
    /// contract, also a retryable broker code for the consumer retry loops);
    /// transaction lookups report [`KafkaError::NoCoordinator`] (the pre-D-06
    /// producer contract).
    fn missing_coordinator_error(self, key: &str) -> KafkaError {
        match self {
            Self::Group => KafkaError::GroupError {
                group_id: key.to_string(),
                error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
            },
            Self::Transaction => KafkaError::NoCoordinator,
        }
    }
}

/// Retry budget and deadline for one coordinator lookup.
///
/// Use one of the factories instead of constructing this directly; they pin
/// the three caller policies (consumer, admin, transactional producer).
#[derive(Debug, Clone, Copy)]
pub(crate) struct CoordinatorLookup {
    /// Total number of attempts, including the first one.
    pub(crate) max_attempts: u32,
    /// Sleep before retrying a retryable broker-reported error code.
    pub(crate) retry_delay: Duration,
    /// Whether transport and coordinator DNS failures are retried.
    pub(crate) retry_transport: bool,
    /// Sleep before retrying a transport or DNS failure.
    pub(crate) transport_retry_delay: Duration,
    /// Optional deadline; `None` means the lookup is attempt-bounded only.
    pub(crate) deadline: Option<Instant>,
}

impl CoordinatorLookup {
    /// Consumer group lookup: a single attempt, no retries of any kind.
    ///
    /// The consumer's join/commit state machines already own their retry loops,
    /// so a failed lookup (broker code, transport or DNS) is returned on the
    /// first attempt.
    pub(crate) fn group_once() -> Self {
        Self {
            max_attempts: 1,
            retry_delay: Duration::ZERO,
            retry_transport: false,
            transport_retry_delay: Duration::ZERO,
            deadline: None,
        }
    }

    /// Admin group lookup: up to 10 attempts, 500 ms between retryable broker
    /// codes; transport and DNS failures are returned immediately.
    pub(crate) fn group_retry() -> Self {
        Self {
            max_attempts: RETRY_ATTEMPTS,
            retry_delay: BROKER_RETRY_DELAY,
            retry_transport: false,
            transport_retry_delay: TRANSPORT_RETRY_DELAY,
            deadline: None,
        }
    }

    /// Transactional producer lookup: up to 10 attempts, retrying both
    /// retryable broker codes (500 ms) and transport/DNS failures (200 ms),
    /// with every wait and RPC bounded by `deadline`.
    pub(crate) fn transaction(deadline: Instant) -> Self {
        Self {
            max_attempts: RETRY_ATTEMPTS,
            retry_delay: BROKER_RETRY_DELAY,
            retry_transport: true,
            transport_retry_delay: TRANSPORT_RETRY_DELAY,
            deadline: Some(deadline),
        }
    }
}

/// A broker-reported error extracted from a `FindCoordinator` response.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CoordinatorError {
    /// The effective broker error code.
    code: KafkaErrorCode,
    /// The broker's error message, when the response carried one.
    message: Option<String>,
}

/// Resolve the socket address of the coordinator for `key`.
///
/// This is the single implementation of `FindCoordinator` for the crate.
/// `kind` selects the coordinator namespace (`key_type`) and the error
/// contract; `lookup` selects the retry/deadline policy. See the module docs
/// for the per-caller policies and error mapping.
pub(crate) async fn find_coordinator(
    cluster: &ClusterClient,
    key: &str,
    kind: CoordinatorKind,
    lookup: CoordinatorLookup,
) -> Result<SocketAddr> {
    let request = FindCoordinatorRequest {
        key: key.to_string(),
        key_type: kind.key_type(),
        coordinator_keys: vec![key.to_string()],
    };

    let mut attempt = 0u32;
    loop {
        attempt += 1;
        if deadline_expired(lookup.deadline) {
            return Err(KafkaError::RequestTimeout);
        }

        let response: Result<FindCoordinatorResponse> = match lookup.deadline {
            Some(deadline) => {
                match timeout_at(deadline, cluster.send_to_any_broker(&request)).await {
                    Ok(response) => response,
                    Err(_) => return Err(KafkaError::RequestTimeout),
                }
            }
            None => cluster.send_to_any_broker(&request).await,
        };
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                // Retry transport failures only when the policy opts in and the
                // central classification considers the error transient: TLS,
                // authentication, configuration and protocol decode failures
                // are terminal and must not be retried until the deadline.
                match retry_decision(
                    lookup.retry_transport && error.is_retryable(),
                    attempt,
                    lookup.max_attempts,
                    lookup.transport_retry_delay,
                    lookup.deadline,
                ) {
                    RetryDecision::Retry(delay) => {
                        debug!(
                            coordinator = kind.as_str(),
                            key = key,
                            attempt = attempt,
                            max_attempts = lookup.max_attempts,
                            error = %error,
                            "coordinator lookup failed; retrying"
                        );
                        sleep(delay).await;
                        continue;
                    }
                    RetryDecision::DeadlineExceeded => return Err(KafkaError::RequestTimeout),
                    RetryDecision::Stop => return Err(error),
                }
            }
        };

        if let Some(error) = coordinator_error(&response) {
            match retry_decision(
                KafkaError::broker_code_is_retryable(error.code),
                attempt,
                lookup.max_attempts,
                lookup.retry_delay,
                lookup.deadline,
            ) {
                RetryDecision::Retry(delay) => {
                    debug!(
                        coordinator = kind.as_str(),
                        key = key,
                        attempt = attempt,
                        max_attempts = lookup.max_attempts,
                        code = %error.code,
                        "coordinator lookup was rejected with a retryable broker error; retrying"
                    );
                    sleep(delay).await;
                    continue;
                }
                RetryDecision::DeadlineExceeded => return Err(KafkaError::RequestTimeout),
                RetryDecision::Stop => return Err(kind.broker_error(key, &error)),
            }
        }

        let Some((host, port)) = coordinator_host_port(&response) else {
            return Err(kind.missing_coordinator_error(key));
        };

        match resolve(&host, port).await {
            Ok(addr) => return Ok(addr),
            Err(error) => {
                match retry_decision(
                    lookup.retry_transport && error.is_retryable(),
                    attempt,
                    lookup.max_attempts,
                    lookup.transport_retry_delay,
                    lookup.deadline,
                ) {
                    RetryDecision::Retry(delay) => {
                        debug!(
                            coordinator = kind.as_str(),
                            key = key,
                            host = %host,
                            port = port,
                            attempt = attempt,
                            max_attempts = lookup.max_attempts,
                            error = %error,
                            "coordinator address resolution failed; retrying"
                        );
                        sleep(delay).await;
                        continue;
                    }
                    RetryDecision::DeadlineExceeded => return Err(KafkaError::RequestTimeout),
                    RetryDecision::Stop => return Err(error),
                }
            }
        }
    }
}

/// Extract the effective broker error from a `FindCoordinator` response.
///
/// Legacy responses (v0-v3) report the error in the top-level `error_code`
/// field; v4+ responses leave that field at its default and report per-key
/// status in `coordinators`. A non-zero top-level code wins (it is the only
/// error field a legacy broker fills in); otherwise the first coordinator
/// entry's code is used. `None` means the lookup succeeded.
fn coordinator_error(response: &FindCoordinatorResponse) -> Option<CoordinatorError> {
    let top_level = KafkaErrorCode::from_i16(response.error_code);
    if !top_level.is_ok() {
        return Some(CoordinatorError {
            code: top_level,
            message: response.error_message.clone(),
        });
    }
    let coordinator = response.coordinators.first()?;
    let code = KafkaErrorCode::from_i16(coordinator.error_code);
    if code.is_ok() {
        return None;
    }
    Some(CoordinatorError {
        code,
        message: coordinator.error_message.clone(),
    })
}

/// Extract `(host, port)` from a `FindCoordinator` response.
///
/// The legacy top-level fields win when the host is non-empty; otherwise the
/// first v4+ coordinator entry with a non-empty host and a valid port is used.
/// Hosts are trimmed and whitespace-only hosts count as absent. Returns `None`
/// when the response carries no usable coordinator address (empty host list,
/// empty host, or a port outside 1-65535).
fn coordinator_host_port(response: &FindCoordinatorResponse) -> Option<(String, i32)> {
    let (host, port) = if !response.host.trim().is_empty() {
        (&response.host, response.port)
    } else {
        let coordinator = response
            .coordinators
            .iter()
            .find(|coordinator| !coordinator.host.trim().is_empty())?;
        (&coordinator.host, coordinator.port)
    };
    is_valid_coordinator_port(port).then(|| (host.trim().to_string(), port))
}

/// A coordinator port must fit in `u16` and be a usable destination port.
///
/// Kafka's default/absent port is 0; zero and out-of-range values mean the
/// response carried no usable address.
fn is_valid_coordinator_port(port: i32) -> bool {
    matches!(u16::try_from(port), Ok(port) if port != 0)
}

/// Outcome of a retryability check for one failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryDecision {
    /// Retry after the given (deadline-clamped) delay.
    Retry(Duration),
    /// Do not retry: retries are disabled or the attempt budget is exhausted.
    Stop,
    /// Retries were still available, but the deadline has passed.
    DeadlineExceeded,
}

/// Decide whether a failed attempt should be retried.
///
/// `retry_enabled` is the class policy: central broker-code retryability for
/// broker errors, `CoordinatorLookup::retry_transport` for transport/DNS
/// errors. The first attempt always runs; `attempt` is one-based, so
/// `attempt >= max_attempts` means the budget is exhausted. The returned
/// delay is clamped to the remaining deadline budget.
fn retry_decision(
    retry_enabled: bool,
    attempt: u32,
    max_attempts: u32,
    delay: Duration,
    deadline: Option<Instant>,
) -> RetryDecision {
    if !retry_enabled || attempt >= max_attempts {
        return RetryDecision::Stop;
    }
    match deadline {
        None => RetryDecision::Retry(delay),
        Some(deadline) => match remaining_until(deadline) {
            Some(remaining) => RetryDecision::Retry(delay.min(remaining)),
            None => RetryDecision::DeadlineExceeded,
        },
    }
}

/// Remaining time until `deadline`, or `None` when it has passed.
fn remaining_until(deadline: Instant) -> Option<Duration> {
    let now = Instant::now();
    (now < deadline).then(|| deadline.saturating_duration_since(now))
}

/// Whether `deadline` is set and has already passed.
fn deadline_expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| remaining_until(deadline).is_none())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorLayer;
    use crate::protocol::find_coordinator_response::Coordinator;

    fn coordinator(
        error_code: i16,
        error_message: Option<&str>,
        host: &str,
        port: i32,
    ) -> Coordinator {
        Coordinator {
            key: "key".to_string(),
            error_code,
            error_message: error_message.map(str::to_string),
            host: host.to_string(),
            port,
            ..Default::default()
        }
    }

    fn legacy(
        error_code: i16,
        error_message: Option<&str>,
        host: &str,
        port: i32,
    ) -> FindCoordinatorResponse {
        FindCoordinatorResponse {
            error_code,
            error_message: error_message.map(str::to_string),
            host: host.to_string(),
            port,
            ..Default::default()
        }
    }

    fn v4(coordinator: Coordinator) -> FindCoordinatorResponse {
        FindCoordinatorResponse {
            coordinators: vec![coordinator],
            ..Default::default()
        }
    }

    #[test]
    fn kinds_select_the_protocol_key_type() {
        assert_eq!(CoordinatorKind::Group.key_type(), 0);
        assert_eq!(CoordinatorKind::Transaction.key_type(), 1);
    }

    #[test]
    fn legacy_top_level_host_and_port_are_extracted() {
        let response = legacy(0, None, "broker-1.example", 9092);
        assert_eq!(
            coordinator_host_port(&response),
            Some(("broker-1.example".to_string(), 9092))
        );
    }

    #[test]
    fn v4_coordinators_list_is_extracted() {
        let response = v4(coordinator(0, None, "broker-2.example", 19092));
        assert_eq!(
            coordinator_host_port(&response),
            Some(("broker-2.example".to_string(), 19092))
        );
    }

    #[test]
    fn legacy_host_wins_over_coordinators_list() {
        let mut response = v4(coordinator(0, None, "broker-2.example", 19092));
        response.host = "broker-1.example".to_string();
        response.port = 9092;
        assert_eq!(
            coordinator_host_port(&response),
            Some(("broker-1.example".to_string(), 9092))
        );
    }

    #[test]
    fn empty_or_invalid_coordinator_lists_have_no_address() {
        // Empty v4+ list and no legacy host.
        assert_eq!(
            coordinator_host_port(&FindCoordinatorResponse::default()),
            None
        );
        // v4+ entry with an empty host.
        assert_eq!(
            coordinator_host_port(&v4(coordinator(0, None, "", 9092))),
            None
        );
        // Whitespace-only hosts count as absent too.
        assert_eq!(coordinator_host_port(&legacy(0, None, "   ", 9092)), None);
        assert_eq!(
            coordinator_host_port(&v4(coordinator(0, None, "   ", 9092))),
            None
        );
        // Missing/zero port (Kafka's default for "no coordinator").
        assert_eq!(
            coordinator_host_port(&legacy(0, None, "broker-1.example", 0)),
            None
        );
        assert_eq!(
            coordinator_host_port(&v4(coordinator(0, None, "broker-1.example", 0))),
            None
        );
        // Negative and out-of-u16 ports.
        for port in [-1, 70000] {
            assert_eq!(
                coordinator_host_port(&legacy(0, None, "broker-1.example", port)),
                None
            );
            assert_eq!(
                coordinator_host_port(&v4(coordinator(0, None, "broker-1.example", port))),
                None
            );
        }
    }

    #[test]
    fn first_coordinator_with_a_usable_host_is_used() {
        // Only one key is requested per lookup; if a response carries more
        // entries, skip empty hosts instead of failing on the first entry.
        let response = FindCoordinatorResponse {
            coordinators: vec![
                coordinator(0, None, "", 0),
                coordinator(0, None, "broker-2.example", 19092),
            ],
            ..Default::default()
        };
        assert_eq!(
            coordinator_host_port(&response),
            Some(("broker-2.example".to_string(), 19092))
        );
    }

    #[test]
    fn ok_response_has_no_broker_error() {
        assert_eq!(coordinator_error(&FindCoordinatorResponse::default()), None);
        assert_eq!(
            coordinator_error(&legacy(0, None, "broker-1.example", 9092)),
            None
        );
        assert_eq!(
            coordinator_error(&v4(coordinator(0, None, "broker-1.example", 9092))),
            None
        );
    }

    #[test]
    fn legacy_top_level_error_and_message_are_extracted() {
        let response = legacy(
            KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS.code(),
            Some("coordinator is loading"),
            "",
            0,
        );
        let error = coordinator_error(&response).expect("top-level error");
        assert_eq!(error.code, KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS);
        assert_eq!(error.message.as_deref(), Some("coordinator is loading"));
    }

    #[test]
    fn v4_coordinator_error_and_message_are_extracted() {
        let response = v4(coordinator(
            KafkaErrorCode::GROUP_AUTHORIZATION_FAILED.code(),
            Some("not authorized"),
            "",
            0,
        ));
        let error = coordinator_error(&response).expect("coordinator list error");
        assert_eq!(error.code, KafkaErrorCode::GROUP_AUTHORIZATION_FAILED);
        assert_eq!(error.message.as_deref(), Some("not authorized"));
    }

    #[test]
    fn top_level_error_wins_over_coordinator_list_error() {
        let response = FindCoordinatorResponse {
            error_code: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE.code(),
            error_message: Some("top-level error".to_string()),
            coordinators: vec![coordinator(
                KafkaErrorCode::GROUP_AUTHORIZATION_FAILED.code(),
                Some("entry error"),
                "",
                0,
            )],
            ..Default::default()
        };
        let error = coordinator_error(&response).expect("top-level error wins");
        assert_eq!(error.code, KafkaErrorCode::COORDINATOR_NOT_AVAILABLE);
        assert_eq!(error.message.as_deref(), Some("top-level error"));
    }

    #[test]
    fn group_broker_error_keeps_group_id_and_code() {
        let error = CoordinatorKind::Group.broker_error(
            "orders-group",
            &CoordinatorError {
                code: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
                message: Some("not authorized".to_string()),
            },
        );
        match error {
            KafkaError::GroupError { group_id, error } => {
                assert_eq!(group_id, "orders-group");
                assert_eq!(error, KafkaErrorCode::GROUP_AUTHORIZATION_FAILED);
            }
            other => panic!("expected GroupError, got {other:?}"),
        }
    }

    #[test]
    fn transaction_broker_error_is_structured_and_keeps_broker_message() {
        let error = CoordinatorKind::Transaction.broker_error(
            "txn-1",
            &CoordinatorError {
                code: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                message: Some("transaction coordinator unavailable".to_string()),
            },
        );
        match error {
            KafkaError::BrokerError {
                operation,
                code,
                message,
            } => {
                assert_eq!(operation, "find_coordinator(txn-1)");
                assert_eq!(code, KafkaErrorCode::COORDINATOR_NOT_AVAILABLE);
                assert_eq!(message, "transaction coordinator unavailable");
            }
            other => panic!("expected BrokerError, got {other:?}"),
        }
    }

    #[test]
    fn transaction_broker_error_falls_back_when_broker_sent_no_message() {
        let error = CoordinatorKind::Transaction.broker_error(
            "txn-1",
            &CoordinatorError {
                code: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
                message: None,
            },
        );
        match error {
            KafkaError::BrokerError { message, .. } => {
                assert_eq!(message, "broker rejected the coordinator lookup");
            }
            other => panic!("expected BrokerError, got {other:?}"),
        }
    }

    #[test]
    fn missing_coordinator_maps_to_group_error_or_no_coordinator() {
        match CoordinatorKind::Group.missing_coordinator_error("orders-group") {
            KafkaError::GroupError { group_id, error } => {
                assert_eq!(group_id, "orders-group");
                assert_eq!(error, KafkaErrorCode::COORDINATOR_NOT_AVAILABLE);
            }
            other => panic!("expected GroupError, got {other:?}"),
        }
        assert!(matches!(
            CoordinatorKind::Transaction.missing_coordinator_error("txn-1"),
            KafkaError::NoCoordinator
        ));
    }

    #[test]
    fn error_contracts_keep_their_architectural_layers() {
        let group = CoordinatorKind::Group.broker_error(
            "g",
            &CoordinatorError {
                code: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                message: None,
            },
        );
        assert_eq!(group.layer(), ErrorLayer::Broker);
        assert_eq!(
            group.broker_code(),
            Some(KafkaErrorCode::COORDINATOR_NOT_AVAILABLE)
        );

        let txn = CoordinatorKind::Transaction.broker_error(
            "t",
            &CoordinatorError {
                code: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                message: None,
            },
        );
        assert_eq!(txn.layer(), ErrorLayer::Broker);
        assert_eq!(
            txn.broker_code(),
            Some(KafkaErrorCode::COORDINATOR_NOT_AVAILABLE)
        );
        assert!(
            KafkaError::broker_code_is_retryable(KafkaErrorCode::COORDINATOR_NOT_AVAILABLE),
            "missing coordinator must remain retryable for callers"
        );
    }

    #[test]
    fn retry_decision_stops_when_disabled_or_exhausted() {
        let deadline = Instant::now() + Duration::from_secs(60);
        assert_eq!(
            retry_decision(false, 1, 10, BROKER_RETRY_DELAY, None),
            RetryDecision::Stop
        );
        assert_eq!(
            retry_decision(true, 10, 10, BROKER_RETRY_DELAY, None),
            RetryDecision::Stop
        );
        // The one-shot consumer lookup has max_attempts = 1.
        assert_eq!(
            retry_decision(true, 1, 1, BROKER_RETRY_DELAY, None),
            RetryDecision::Stop
        );
        assert_eq!(
            retry_decision(true, 3, 10, BROKER_RETRY_DELAY, Some(deadline)),
            RetryDecision::Retry(BROKER_RETRY_DELAY)
        );
        assert_eq!(
            retry_decision(true, 1, 10, TRANSPORT_RETRY_DELAY, None),
            RetryDecision::Retry(TRANSPORT_RETRY_DELAY)
        );
    }

    #[test]
    fn retry_delay_is_clamped_to_the_remaining_deadline() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let delay = Duration::from_secs(3600);
        match retry_decision(true, 1, 10, delay, Some(deadline)) {
            RetryDecision::Retry(actual) => {
                assert!(actual > Duration::ZERO);
                assert!(actual <= Duration::from_secs(5), "actual: {actual:?}");
            }
            other => panic!("expected clamped retry, got {other:?}"),
        }
    }

    #[test]
    fn expired_deadline_requests_a_timeout() {
        let past = Instant::now() - Duration::from_secs(1);
        assert_eq!(
            retry_decision(true, 1, 10, BROKER_RETRY_DELAY, Some(past)),
            RetryDecision::DeadlineExceeded
        );
        // Exhausted attempts are an ordinary stop even if the deadline passed:
        // the caller receives the last structured broker error, not a timeout.
        assert_eq!(
            retry_decision(true, 10, 10, BROKER_RETRY_DELAY, Some(past)),
            RetryDecision::Stop
        );
        assert!(deadline_expired(Some(past)));
        assert!(!deadline_expired(None));
        assert!(!deadline_expired(Some(
            Instant::now() + Duration::from_secs(60)
        )));
    }

    #[test]
    fn lookup_factories_pin_caller_policies() {
        let once = CoordinatorLookup::group_once();
        assert_eq!(once.max_attempts, 1);
        assert!(!once.retry_transport);
        assert!(once.deadline.is_none());

        let group = CoordinatorLookup::group_retry();
        assert_eq!(group.max_attempts, 10);
        assert_eq!(group.retry_delay, Duration::from_millis(500));
        assert!(!group.retry_transport);
        assert!(group.deadline.is_none());

        let deadline = Instant::now() + Duration::from_secs(30);
        let txn = CoordinatorLookup::transaction(deadline);
        assert_eq!(txn.max_attempts, 10);
        assert_eq!(txn.retry_delay, Duration::from_millis(500));
        assert_eq!(txn.transport_retry_delay, Duration::from_millis(200));
        assert!(txn.retry_transport);
        assert_eq!(txn.deadline, Some(deadline));
    }
}
