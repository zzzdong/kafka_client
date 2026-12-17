//! Layered error model for the Kafka client.
//!
//! [`KafkaError`] is the single public error type; its documentation carries
//! the full layer map, retryability table, source-chain guarantees and the
//! list of 0.11 breaking changes. The public error types are re-exported from
//! the crate root.

use std::fmt;
use std::io;
use std::sync::Arc;

use thiserror::Error;

// Re-export error types from the protocol module.
pub use kafka_client_protocol::{KafkaErrorCode, ProtocolError};

/// Kafka's generic `UNKNOWN_SERVER_ERROR` (`-1`).
///
/// It is not part of the protocol's retriable table but is commonly transient
/// (leader election, coordinator movement), so the central retry policy treats
/// it as retryable under a bounded deadline.
pub(crate) const UNKNOWN_SERVER_ERROR: KafkaErrorCode = KafkaErrorCode::from_i16(-1);

// ===========================================================================
// Error layers
// ===========================================================================

/// Broad architectural layer that produced a [`KafkaError`].
///
/// Returned by [`KafkaError::layer`]. Every [`KafkaError`] variant belongs to
/// exactly one layer; see [`KafkaError`] for the complete mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorLayer {
    /// Transport/connection layer: socket and TLS I/O, timeouts, connection
    /// lifecycle and cluster connectivity/coordinator routing.
    Transport,
    /// Protocol layer: Kafka wire framing, request encoding/response decoding,
    /// response validation, correlation and API version negotiation.
    Protocol,
    /// Broker layer: broker-reported Kafka error codes, plus cluster
    /// metadata/routing misses.
    Broker,
    /// Authentication layer: credentials, SASL mechanism exchange and
    /// authentication identity failures (TLS handshake/certificate failures
    /// belong to [`ErrorLayer::Transport`]).
    Authentication,
    /// Configuration layer: invalid client configuration or caller input
    /// rejected before reaching a broker.
    Configuration,
    /// Client-state layer: local state-machine conditions (group membership,
    /// offset positions, transaction state).
    ClientState,
}

impl fmt::Display for ErrorLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ErrorLayer::Transport => "transport",
            ErrorLayer::Protocol => "protocol",
            ErrorLayer::Broker => "broker",
            ErrorLayer::Authentication => "authentication",
            ErrorLayer::Configuration => "configuration",
            ErrorLayer::ClientState => "client state",
        })
    }
}

// ===========================================================================
// Shared error source
// ===========================================================================

/// A cloneable, type-erased source error.
///
/// [`KafkaError`] must stay `Clone + Send + Sync + 'static` (it crosses
/// `tokio::spawn` and `oneshot` boundaries), which means it cannot own a
/// non-cloneable error such as [`std::io::Error`] or [`ProtocolError`] by
/// value. `ErrorSource` keeps the original error behind an `Arc` and exposes
/// it through [`std::error::Error::source`], so the chain remains traversable
/// and the error can still be cloned.
#[derive(Clone)]
pub struct ErrorSource(Arc<dyn std::error::Error + Send + Sync + 'static>);

impl ErrorSource {
    /// Wrap an owned error.
    pub fn new<E>(error: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        Self(Arc::new(error))
    }

    /// Wrap an error that is already boxed (for example the inner error
    /// returned by `std::io::Error::into_inner`).
    pub fn from_boxed(error: Box<dyn std::error::Error + Send + Sync + 'static>) -> Self {
        Self(Arc::from(error))
    }

    /// Borrow the wrapped error.
    pub fn as_error(&self) -> &(dyn std::error::Error + 'static) {
        &*self.0
    }

    /// The wrapped error's message (`Display`).
    pub fn message(&self) -> String {
        self.0.to_string()
    }
}

impl fmt::Debug for ErrorSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}

impl fmt::Display for ErrorSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&*self.0, f)
    }
}

impl std::error::Error for ErrorSource {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

// ===========================================================================
// Broker connection failures
// ===========================================================================

/// Error connecting to a specific broker.
#[derive(Debug, Clone)]
pub struct BrokerConnError {
    /// Broker address (host:port).
    pub addr: String,
    /// The underlying error.
    pub error: KafkaError,
}

impl fmt::Display for BrokerConnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.addr, self.error)
    }
}

impl std::error::Error for BrokerConnError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// A list of broker connection errors, displayed as a semicolon-separated list.
///
/// Used by [`KafkaError::NoBootstrapBrokerAvailable`] and
/// [`KafkaError::NoBrokerAvailable`]. Formerly named `BrokerErrors`; renamed
/// in 0.11 to keep it distinct from the broker-reported
/// [`KafkaError::BrokerError`].
#[derive(Debug, Clone)]
pub struct BrokerConnErrors(pub Vec<BrokerConnError>);

impl BrokerConnErrors {
    /// Whether at least one recorded failure is retryable.
    ///
    /// An empty list counts as retryable: no permanent cause is known. A list
    /// containing only terminal causes (TLS, authentication, invalid
    /// configuration, ...) is terminal so the aggregated error does not hide
    /// them behind an endless retry.
    pub fn is_retryable(&self) -> bool {
        self.0.is_empty() || self.0.iter().any(|failure| failure.error.is_retryable())
    }
}

impl fmt::Display for BrokerConnErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, e) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, "; ")?;
            }
            write!(f, "{}", e)?;
        }
        Ok(())
    }
}

impl std::error::Error for BrokerConnErrors {}

// ===========================================================================
// Protocol failures
// ===========================================================================

/// Machine-readable classification of a protocol-layer failure.
///
/// Mirrors the variants of [`ProtocolError`] (with exact payloads for the
/// structural errors) and adds [`ProtocolFailureKind::Framing`] for a raw
/// frame that is malformed on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProtocolFailureKind {
    /// A frame or payload ended before the expected number of bytes.
    InsufficientData {
        /// Bytes required to make progress.
        expected: usize,
        /// Bytes actually available.
        actual: usize,
    },
    /// A frame or payload exceeded the configured maximum size.
    DataTooLarge {
        /// Maximum accepted size.
        max: usize,
        /// Actual size.
        actual: usize,
    },
    /// A record batch failed its CRC check.
    CrcMismatch {
        /// Checksum stored in the batch.
        expected: u32,
        /// Checksum computed over the batch.
        actual: u32,
    },
    /// Malformed or unexpected data in a request or response.
    InvalidData,
    /// An API version is not supported for the given API key.
    UnsupportedVersion {
        /// Kafka API key.
        api_key: i16,
        /// Requested API version.
        version: i16,
    },
    /// An API key is unknown to the protocol codec.
    UnsupportedApiKey {
        /// Kafka API key.
        api_key: i16,
    },
    /// API version negotiation failed.
    VersionNegotiationFailed,
    /// Request encoding failed.
    Encode,
    /// Response or payload decoding failed.
    Decode,
    /// An unknown tagged field tag was encountered.
    UnknownTag {
        /// The unknown tag.
        tag: u32,
    },
    /// A UTF-8 string could not be decoded.
    Utf8,
    /// A base64 payload could not be decoded.
    Base64,
    /// A string contained a NUL character.
    StringContainsNul,
    /// A raw frame lacked the structure the protocol requires (for example a
    /// response frame too short to carry a correlation id). The peer or
    /// connection stream is out of sync, so this is the one retryable protocol
    /// failure.
    Framing,
    /// Any other protocol failure.
    Other,
}

impl From<&ProtocolError> for ProtocolFailureKind {
    fn from(error: &ProtocolError) -> Self {
        match error {
            // `ProtocolError::Io` is mapped to `KafkaError::Io` (Transport)
            // before this conversion is used; classify it as `Other` if it
            // ever reaches here as a borrowed value.
            ProtocolError::Io(_) => ProtocolFailureKind::Other,
            ProtocolError::InsufficientData { expected, actual } => {
                ProtocolFailureKind::InsufficientData {
                    expected: *expected,
                    actual: *actual,
                }
            }
            ProtocolError::DataTooLarge { max, actual } => ProtocolFailureKind::DataTooLarge {
                max: *max,
                actual: *actual,
            },
            ProtocolError::CrcMismatch { expected, actual } => ProtocolFailureKind::CrcMismatch {
                expected: *expected,
                actual: *actual,
            },
            ProtocolError::InvalidData(_) => ProtocolFailureKind::InvalidData,
            ProtocolError::UnsupportedVersion { api_key, version } => {
                ProtocolFailureKind::UnsupportedVersion {
                    api_key: *api_key,
                    version: *version,
                }
            }
            ProtocolError::UnsupportedApiKey(api_key) => {
                ProtocolFailureKind::UnsupportedApiKey { api_key: *api_key }
            }
            ProtocolError::VersionNegotiationFailed(_) => {
                ProtocolFailureKind::VersionNegotiationFailed
            }
            ProtocolError::Encode(_) => ProtocolFailureKind::Encode,
            ProtocolError::Decode(_) => ProtocolFailureKind::Decode,
            ProtocolError::UnknownTag(tag) => ProtocolFailureKind::UnknownTag { tag: *tag },
            ProtocolError::Utf8(_) => ProtocolFailureKind::Utf8,
            ProtocolError::StringContainsNul(_) => ProtocolFailureKind::StringContainsNul,
            ProtocolError::Other(_) => ProtocolFailureKind::Other,
        }
    }
}

/// Structured protocol-layer failure, carried by [`KafkaError::Protocol`].
///
/// Merges the former `Protocol(String)` and `ProtocolError(String)` variants
/// into one cloneable representation that keeps the failure class, a readable
/// message, the operation context (when known) and the original error as
/// [`source`](Self::source).
#[derive(Debug, Clone)]
pub struct ProtocolFailure {
    /// Classification of the protocol failure.
    pub kind: ProtocolFailureKind,
    /// Human-readable description of the failure.
    pub message: String,
    /// What the client was doing when the failure occurred (for example
    /// `"decoding ConsumerProtocolAssignment"`), when known.
    pub context: Option<String>,
    /// The original error behind this failure, if any.
    pub source: Option<ErrorSource>,
}

impl ProtocolFailure {
    /// Create a protocol failure with a classification and message.
    pub fn new(kind: ProtocolFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            context: None,
            source: None,
        }
    }

    /// Attach an operation context.
    pub fn with_context(mut self, context: impl Into<String>) -> Self {
        self.context = Some(context.into());
        self
    }

    /// Attach the original error as source.
    pub fn with_source<E>(mut self, source: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        self.source = Some(ErrorSource::new(source));
        self
    }

    /// Whether this protocol failure is retryable under the central policy.
    ///
    /// Only [`ProtocolFailureKind::Framing`] qualifies: the connection's
    /// framing is corrupted, so the cluster layer discards the connection and
    /// retries once on a fresh one. Encode/decode/validation/version failures
    /// are terminal.
    pub fn is_retryable(&self) -> bool {
        matches!(self.kind, ProtocolFailureKind::Framing)
    }
}

impl fmt::Display for ProtocolFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Protocol error")?;
        if let Some(context) = &self.context {
            write!(f, " ({context})")?;
        }
        write!(f, ": {}", self.message)
    }
}

// ===========================================================================
// Producer buffer resource
// ===========================================================================

/// Which producer buffer budget was exceeded by
/// [`KafkaError::BufferLimitExceeded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BufferResource {
    /// `ProducerConfig::buffer_memory` (bytes).
    Memory,
    /// `ProducerConfig::buffer_records` (records).
    Records,
}

impl fmt::Display for BufferResource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            BufferResource::Memory => "buffer_memory",
            BufferResource::Records => "buffer_records",
        })
    }
}

// ===========================================================================
// KafkaError
// ===========================================================================

/// Layered error model for the Kafka client.
///
/// [`KafkaError`] is the single error type returned by every public API
/// (`Result<T> = std::result::Result<T, KafkaError>`). It is deliberately
/// structured: every failure carries enough information to decide *where* it
/// happened, *whether retrying can help* and *what the broker reported*,
/// without losing the underlying `std::error::Error::source` chain.
///
/// # Layers
///
/// Every variant belongs to exactly one [`ErrorLayer`] ([`KafkaError::layer`]):
///
/// | Layer | Variants | Meaning |
/// |---|---|---|
/// | [`ErrorLayer::Transport`] | [`KafkaError::Io`], [`KafkaError::TlsError`], [`KafkaError::ConnectionClosed`], [`KafkaError::RequestTimeout`], [`KafkaError::NoBootstrapBrokerAvailable`], [`KafkaError::NoBrokerAvailable`], [`KafkaError::NoCoordinator`] | Socket/TLS/connection lifecycle and cluster connectivity |
/// | [`ErrorLayer::Protocol`] | [`KafkaError::Protocol`], [`KafkaError::UnsupportedApi`], [`KafkaError::CorrelationIdMismatch`] | Kafka wire framing, encoding/decoding, response validation and version negotiation |
/// | [`ErrorLayer::Broker`] | [`KafkaError::ProduceError`], [`KafkaError::TransactionError`], [`KafkaError::OffsetCommitError`], [`KafkaError::GroupError`], [`KafkaError::BrokerError`], [`KafkaError::TopicNotFound`], [`KafkaError::PartitionNotFound`], [`KafkaError::OffsetNotFound`] | Broker-reported Kafka error codes and cluster metadata/routing misses |
/// | [`ErrorLayer::Authentication`] | [`KafkaError::AuthenticationFailed`], [`KafkaError::MechanismNotSupported`], [`KafkaError::SaslError`] | Credentials, SASL mechanism and authentication identity failures |
/// | [`ErrorLayer::Configuration`] | [`KafkaError::InvalidConfiguration`], [`KafkaError::BufferLimitExceeded`] | Invalid client configuration or caller input rejected before reaching a broker |
/// | [`ErrorLayer::ClientState`] | [`KafkaError::RebalanceRequired`], [`KafkaError::IllegalGeneration`], [`KafkaError::UnknownMemberId`], [`KafkaError::NoOffsetStored`], [`KafkaError::InvalidTransactionState`] | Client-side state-machine conditions (group membership, offsets, transactions) |
///
/// # Retryability
///
/// Retryability is decided in **one place**, [`KafkaError::is_retryable`];
/// callers must not open-code their own variant lists. The rules are:
///
/// | Error | Retryable? | Rule |
/// |---|---|---|
/// | [`KafkaError::Io`] | depends on `kind` | Only transient transport kinds (`ConnectionRefused`, `ConnectionReset`, `ConnectionAborted`, `NotConnected`, `BrokenPipe`, `TimedOut`, `WouldBlock`, `Interrupted`, `UnexpectedEof`, `HostUnreachable`, `NetworkUnreachable`, `NetworkDown`, `AddrNotAvailable`). Decode/config kinds (`InvalidData`, `InvalidInput`, `NotFound`, ...) are terminal. |
/// | [`KafkaError::TlsError`] | no | A TLS/configuration/security failure will not fix itself. |
/// | [`KafkaError::ConnectionClosed`], [`KafkaError::RequestTimeout`], [`KafkaError::NoCoordinator`] | yes | Transport conditions a fresh attempt can recover from. |
/// | [`KafkaError::NoBootstrapBrokerAvailable`], [`KafkaError::NoBrokerAvailable`] | aggregated | Retryable when at least one recorded [`BrokerConnError`] is retryable (or the list is empty); permanent causes (TLS, auth, config) make it terminal. |
/// | [`KafkaError::CorrelationIdMismatch`], [`KafkaError::Protocol`] with [`ProtocolFailureKind::Framing`] | yes | The connection's request/response stream is out of sync; the cluster layer recreates the connection and retries once. |
/// | [`KafkaError::Protocol`] (decode/validation/encode/version) | no | Decoding and validation failures are terminal. |
/// | [`KafkaError::UnsupportedApi`] | no | The API was not negotiated with the broker. |
/// | [`KafkaError::ProduceError`], [`KafkaError::TransactionError`], [`KafkaError::OffsetCommitError`], [`KafkaError::GroupError`], [`KafkaError::BrokerError`] | broker code | [`KafkaError::broker_code_is_retryable`]: `KafkaErrorCode::is_retriable()`, plus `UNKNOWN_SERVER_ERROR` (`-1`, commonly transient during leader/coordinator movement) and `REBALANCE_IN_PROGRESS` (retryable once the client rejoins). |
/// | [`KafkaError::TopicNotFound`], [`KafkaError::PartitionNotFound`], [`KafkaError::OffsetNotFound`] | yes | Stale cluster metadata; a refresh can resolve the miss. |
/// | [`KafkaError::AuthenticationFailed`], [`KafkaError::MechanismNotSupported`], [`KafkaError::SaslError`] | no | Authentication/authorization failures are terminal. |
/// | [`KafkaError::InvalidConfiguration`], [`KafkaError::BufferLimitExceeded`] | no | Configuration/input errors are terminal. |
/// | [`KafkaError::RebalanceRequired`] | yes | Recovery signal: the group coordinator rejoins; polling again can succeed. |
/// | [`KafkaError::IllegalGeneration`], [`KafkaError::UnknownMemberId`] | no | The group state machine must rejoin/re-register; replaying the failed RPC with the same state cannot succeed. |
/// | [`KafkaError::NoOffsetStored`], [`KafkaError::InvalidTransactionState`] | no | Caller action is required (seek/commit, or fix the transaction state machine). |
///
/// [`KafkaError::is_terminal`] is the exact complement of `is_retryable`;
/// [`KafkaError::is_connection_error`] and
/// [`KafkaError::is_connection_corrupted`] expose narrower transport/corruption
/// predicates. Context-specific callers may refine the central decision, and
/// document the refinement at the call site:
///
/// * the cluster layer forces a reconnect and retries once only for
///   [`KafkaError::is_connection_corrupted`], not for every retryable error;
/// * the admin controller-mutation driver retries only an all-`NOT_CONTROLLER`
///   response (a mixed response may have applied some items);
/// * the producer retries `MESSAGE_TOO_LARGE` by splitting the batch, and
///   treats transport failures as potentially accepted (ambiguous) rather than
///   immediately safe to replay;
/// * the consumer fetch pipeline handles `OFFSET_OUT_OF_RANGE` by resetting
///   the position, and `REBALANCE_IN_PROGRESS` by waiting for the rejoin;
/// * [`ConsumerStream`](crate::ConsumerStream) keeps waiting on
///   [`KafkaError::NoOffsetStored`] so a missing position does not end the
///   stream as if it were EOF.
///
/// # Source chains
///
/// [`KafkaError`] is `Clone + Send + Sync + 'static` (required by spawned tasks
/// and `oneshot` channels), so it cannot directly own non-cloneable errors
/// such as [`std::io::Error`] or [`ProtocolError`]. Those are stored as an
/// [`ErrorSource`] (`Arc<dyn Error + Send + Sync>`), and
/// [`std::error::Error::source`] exposes the original error so the chain stays
/// traversable. [`KafkaError::io`] / `From<std::io::Error>` preserve the
/// [`std::io::ErrorKind`], the message and the inner error (if any);
/// [`From<ProtocolError>`] preserves the protocol failure class, message and
/// source.
///
/// # Breaking changes in 0.11
///
/// The 0.11 release replaces the stringly-typed error variants with the
/// structured model above:
///
/// * `Io(String)` → [`KafkaError::Io`] `{ kind, message, source }`; build it
///   with [`KafkaError::io`], [`KafkaError::io_context`] or
///   [`KafkaError::io_message`], or convert from [`std::io::Error`].
/// * `Protocol(String)` and `ProtocolError(String)` → [`KafkaError::Protocol`]
///   wrapping [`ProtocolFailure`] (classification, message, context, source);
///   build it with [`KafkaError::protocol`], [`KafkaError::protocol_kind`] or
///   [`KafkaError::protocol_error`], or convert from [`ProtocolError`].
/// * `InsufficientData { .. }`, `CrcMismatch { .. }` and the protocol decode
///   meaning of `DataTooLarge { .. }` are now
///   [`ProtocolFailureKind::InsufficientData`],
///   [`ProtocolFailureKind::CrcMismatch`] and
///   [`ProtocolFailureKind::DataTooLarge`] inside [`KafkaError::Protocol`]
///   (the exact fields are preserved).
/// * The producer buffer-budget error previously named `DataTooLarge { max,
///   actual }` is now [`KafkaError::BufferLimitExceeded`] `{ resource, limit,
///   requested }` — it is a local configuration limit, not a protocol decode
///   failure.
/// * `Utf8(String)` and `Base64(String)` are now [`KafkaError::Protocol`]
///   failures with [`ProtocolFailureKind::Utf8`] /
///   [`ProtocolFailureKind::Base64`] and the original error as source.
/// * `TlsError { addr, details }` → [`KafkaError::TlsError`] `{ addr, kind,
///   message, source }`; build it with [`KafkaError::tls`].
/// * `AdminError { operation, code, message }` is unified into the generic
///   broker-layer [`KafkaError::BrokerError`] `{ operation, code, message }`
///   (admin operations, handshake rejections and terminal fetch errors all use
///   it). The per-broker connection-failure list `BrokerErrors` was renamed to
///   [`BrokerConnErrors`] to keep the names distinct.
/// * New public API: [`ErrorLayer`] + [`KafkaError::layer`],
///   [`ErrorSource`], [`ProtocolFailure`], [`ProtocolFailureKind`],
///   [`BufferResource`], [`KafkaError::broker_code`],
///   [`KafkaError::is_retryable`], [`KafkaError::is_terminal`],
///   [`KafkaError::is_connection_error`],
///   [`KafkaError::is_connection_corrupted`], [`KafkaError::io_kind`], and the
///   associated policy helpers [`KafkaError::broker_code_is_retryable`] /
///   [`KafkaError::broker_code_needs_metadata_refresh`].
/// * [`KafkaError`], [`ErrorLayer`], [`ProtocolFailureKind`] and
///   [`BufferResource`] are `#[non_exhaustive]`: match with a wildcard arm.
/// * `Display` output changed for the restructured variants (it now includes
///   the structured details).
///
/// Every variant's documentation states its layer and retryability.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum KafkaError {
    // =======================================================================
    // Transport layer
    // =======================================================================
    /// Structured I/O failure from the transport or wire layer.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Retryable only for transient
    /// [`io::ErrorKind`]s (see [`KafkaError::is_retryable`]).
    ///
    /// `kind` is the original [`io::ErrorKind`], `message` is the original
    /// error message (optionally with caller context from
    /// [`KafkaError::io_context`]), and `source` holds the original inner
    /// error when the [`io::Error`] had one, preserving its source chain.
    /// Construct with [`KafkaError::io`], [`KafkaError::io_context`],
    /// [`KafkaError::io_message`] or `From<std::io::Error>`.
    Io {
        /// The original [`io::ErrorKind`].
        kind: io::ErrorKind,
        /// Human-readable message (includes caller context when provided).
        message: String,
        /// Original inner error, when the [`io::Error`] carried one.
        source: Option<ErrorSource>,
    },

    /// TLS handshake or TLS transport-setup failure.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Not retryable: a TLS failure
    /// indicates a certificate, security or configuration problem that a
    /// retry will not fix.
    ///
    /// Preserves the address, the original [`io::ErrorKind`], message and
    /// source chain of the underlying [`io::Error`]. Construct with
    /// [`KafkaError::tls`].
    TlsError {
        /// Broker address (host:port) whose TLS handshake failed.
        addr: String,
        /// The original [`io::ErrorKind`].
        kind: io::ErrorKind,
        /// Human-readable message.
        message: String,
        /// Original inner error, when the [`io::Error`] carried one.
        source: Option<ErrorSource>,
    },

    /// The connection (or its reactor task) is closed.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Retryable: a fresh connection may
    /// succeed.
    ConnectionClosed,

    /// The request exceeded the configured request timeout.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Retryable, but the outcome may be
    /// ambiguous (the broker may have applied the request); callers that
    /// cannot replay safely must treat it as a possible success.
    RequestTimeout,

    /// Every bootstrap broker failed.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Retryable when at least one recorded
    /// [`BrokerConnError`] is retryable (or the list is empty); permanent
    /// causes make it terminal.
    NoBootstrapBrokerAvailable(BrokerConnErrors),

    /// No broker could serve the request.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Retryable under the same aggregation
    /// rule as [`KafkaError::NoBootstrapBrokerAvailable`].
    NoBrokerAvailable(BrokerConnErrors),

    /// A coordinator lookup succeeded but carried no usable host/port
    /// (transaction-coordinator lookups; group lookups report
    /// [`KafkaError::GroupError`] with `COORDINATOR_NOT_AVAILABLE` instead).
    ///
    /// DNS resolution failures are reported as [`KafkaError::Io`] with their
    /// original [`std::io::ErrorKind`] and source.
    ///
    /// Layer: [`ErrorLayer::Transport`]. Retryable: a coordinator may become
    /// available.
    NoCoordinator,

    // =======================================================================
    // Protocol layer
    // =======================================================================
    /// Structured protocol-layer failure (framing, encoding/decoding, response
    /// validation, version negotiation, ...).
    ///
    /// Layer: [`ErrorLayer::Protocol`]. Retryable only for
    /// [`ProtocolFailureKind::Framing`] (connection corruption); decode and
    /// validation failures are terminal. See [`ProtocolFailure`].
    Protocol(ProtocolFailure),

    /// An API key was not negotiated with the broker.
    ///
    /// Layer: [`ErrorLayer::Protocol`]. Not retryable.
    UnsupportedApi(i16),

    /// A response carried an unexpected correlation ID; the connection's
    /// request/response stream is out of sync.
    ///
    /// Layer: [`ErrorLayer::Protocol`]. Retryable: the cluster layer discards
    /// the connection and retries the request once on a fresh connection.
    CorrelationIdMismatch {
        /// Correlation ID the client sent.
        expected: i32,
        /// Correlation ID the broker's response carried.
        actual: i32,
    },

    // =======================================================================
    // Broker layer
    // =======================================================================
    /// A `Produce` request was rejected by the broker.
    ///
    /// Layer: [`ErrorLayer::Broker`]. Retryable per the broker-code policy
    /// ([`KafkaError::broker_code_is_retryable`]); inspect or construct the
    /// [`KafkaErrorCode`] via [`KafkaError::broker_code`].
    ProduceError(KafkaErrorCode),

    /// A transaction API was rejected by the broker.
    ///
    /// Layer: [`ErrorLayer::Broker`]. Retryable per the broker-code policy.
    TransactionError(KafkaErrorCode),

    /// An `OffsetCommit` request was rejected by the broker.
    ///
    /// Layer: [`ErrorLayer::Broker`]. Retryable per the broker-code policy.
    OffsetCommitError(KafkaErrorCode),

    /// A consumer-group operation failed with a broker error code.
    ///
    /// Layer: [`ErrorLayer::Broker`]. Preserves the targeted `group_id`;
    /// retryable per the broker-code policy.
    GroupError {
        /// The consumer group id the operation targeted.
        group_id: String,
        /// The broker-reported error code.
        error: KafkaErrorCode,
    },

    /// A broker operation failed with a Kafka error code and operation
    /// context.
    ///
    /// Layer: [`ErrorLayer::Broker`]. This is the generic broker-layer error
    /// used by admin operations, handshake rejections (`ApiVersions`) and
    /// terminal fetch errors; it replaces the former `AdminError` variant.
    /// Retryable per the broker-code policy.
    BrokerError {
        /// The operation that failed (for example `"create_topics"`,
        /// `"fetch(t/0)"`).
        operation: String,
        /// The broker-reported error code.
        code: KafkaErrorCode,
        /// Optional details; displayed after the code when non-empty.
        message: String,
    },

    /// The topic is absent from the cached cluster metadata.
    ///
    /// Layer: [`ErrorLayer::Broker`] (metadata/routing). Retryable: a metadata
    /// refresh may discover it.
    TopicNotFound(String),

    /// The partition leader is absent from the cached cluster metadata.
    ///
    /// Layer: [`ErrorLayer::Broker`] (metadata/routing). Retryable: a metadata
    /// refresh may discover it.
    PartitionNotFound(String, i32),

    /// `ListOffsets` did not return an offset for the partition.
    ///
    /// Layer: [`ErrorLayer::Broker`] (metadata/routing). Retryable: the
    /// partition metadata may still be propagating.
    OffsetNotFound(String, i32),

    // =======================================================================
    // Authentication layer
    // =======================================================================
    /// Invalid credentials, or authentication was rejected by the broker.
    ///
    /// Layer: [`ErrorLayer::Authentication`]. Not retryable.
    AuthenticationFailed(String),

    /// The requested SASL mechanism is not supported or cannot be used.
    ///
    /// Layer: [`ErrorLayer::Authentication`]. Not retryable.
    MechanismNotSupported(String),

    /// A SASL mechanism exchange failed.
    ///
    /// Layer: [`ErrorLayer::Authentication`]. Not retryable.
    SaslError(SaslError),

    // =======================================================================
    // Configuration layer
    // =======================================================================
    /// Invalid client configuration or caller input.
    ///
    /// Layer: [`ErrorLayer::Configuration`]. Not retryable; the caller must
    /// fix the configuration/input.
    InvalidConfiguration(String),

    /// A single submission can never fit in the producer's configured buffer
    /// budget (`buffer_memory` / `buffer_records`).
    ///
    /// Layer: [`ErrorLayer::Configuration`]. Not retryable: split the input or
    /// raise the configured limit. Replaces the producer-side use of the
    /// former `DataTooLarge { max, actual }` variant.
    BufferLimitExceeded {
        /// Which configured budget was exceeded.
        resource: BufferResource,
        /// Configured limit (`buffer_memory` bytes or `buffer_records`
        /// records).
        limit: usize,
        /// Amount requested by the submission.
        requested: usize,
    },

    // =======================================================================
    // Client-state layer
    // =======================================================================
    /// The consumer group must rebalance/rejoin before progress can be made.
    ///
    /// Layer: [`ErrorLayer::ClientState`]. Retryable: the group coordinator
    /// rejoins and the next poll can succeed; the consumer stream retries
    /// immediately without backoff.
    RebalanceRequired,

    /// The group generation is no longer valid; the member must rejoin.
    ///
    /// Layer: [`ErrorLayer::ClientState`]. Not retryable as-is: replaying the
    /// failed RPC with the same generation cannot succeed; the group state
    /// machine handles recovery by rejoining.
    IllegalGeneration(i32),

    /// The member id is unknown to the coordinator; the member must rejoin.
    ///
    /// Layer: [`ErrorLayer::ClientState`]. Not retryable as-is (same reasoning
    /// as [`KafkaError::IllegalGeneration`]).
    UnknownMemberId(String),

    /// No committed offset exists and `auto.offset.reset = none`.
    ///
    /// Layer: [`ErrorLayer::ClientState`]. Not retryable: the caller must seek
    /// or commit a position. [`ConsumerStream`](crate::ConsumerStream) keeps
    /// waiting briefly instead of ending the stream (documented exception).
    NoOffsetStored,

    /// A transactional producer API was called in an invalid state.
    ///
    /// Layer: [`ErrorLayer::ClientState`]. Not retryable (programming error:
    /// the caller must fix the transaction state machine).
    InvalidTransactionState(String),
}

impl KafkaError {
    // -----------------------------------------------------------------------
    // Constructors
    // -----------------------------------------------------------------------

    /// Build a transport-layer [`KafkaError::Io`] from an [`io::Error`],
    /// preserving its [`io::ErrorKind`], message and inner source (if any).
    pub fn io(error: io::Error) -> Self {
        let kind = error.kind();
        let message = error.to_string();
        let source = error.into_inner().map(ErrorSource::from_boxed);
        KafkaError::Io {
            kind,
            message,
            source,
        }
    }

    /// Like [`KafkaError::io`], prefixing the message with caller `context`.
    pub fn io_context(context: impl Into<String>, error: io::Error) -> Self {
        let kind = error.kind();
        let message = format!("{}: {}", context.into(), error);
        let source = error.into_inner().map(ErrorSource::from_boxed);
        KafkaError::Io {
            kind,
            message,
            source,
        }
    }

    /// Build a transport-layer [`KafkaError::Io`] from a kind and message
    /// without an inner error.
    pub fn io_message(kind: io::ErrorKind, message: impl Into<String>) -> Self {
        KafkaError::Io {
            kind,
            message: message.into(),
            source: None,
        }
    }

    /// Build a transport-layer [`KafkaError::TlsError`] from the broker
    /// address and the underlying [`io::Error`], preserving its kind, message
    /// and inner source (if any).
    pub fn tls(addr: impl Into<String>, error: io::Error) -> Self {
        let kind = error.kind();
        let message = error.to_string();
        let source = error.into_inner().map(ErrorSource::from_boxed);
        KafkaError::TlsError {
            addr: addr.into(),
            kind,
            message,
            source,
        }
    }

    /// Build an ad-hoc protocol-layer failure with
    /// [`ProtocolFailureKind::Other`].
    pub fn protocol(message: impl Into<String>) -> Self {
        KafkaError::Protocol(ProtocolFailure::new(ProtocolFailureKind::Other, message))
    }

    /// Build a protocol-layer failure with an explicit classification.
    pub fn protocol_kind(kind: ProtocolFailureKind, message: impl Into<String>) -> Self {
        KafkaError::Protocol(ProtocolFailure::new(kind, message))
    }

    /// Convert a [`ProtocolError`] while recording what the client was doing
    /// (`context`).
    ///
    /// The failure classification and the original error (source chain) are
    /// preserved. A [`ProtocolError::Io`] is a transport failure and becomes
    /// [`KafkaError::Io`] with the context in its message.
    pub fn protocol_error(context: impl Into<String>, error: ProtocolError) -> Self {
        let context = context.into();
        match error {
            ProtocolError::Io(io) => KafkaError::io_context(context, io),
            other => {
                let kind = ProtocolFailureKind::from(&other);
                let source = ErrorSource::new(other);
                let message = source.to_string();
                KafkaError::Protocol(ProtocolFailure {
                    kind,
                    message,
                    context: Some(context),
                    source: Some(source),
                })
            }
        }
    }

    /// Build a generic broker-layer [`KafkaError::BrokerError`].
    pub fn broker(
        operation: impl Into<String>,
        code: KafkaErrorCode,
        message: impl Into<String>,
    ) -> Self {
        KafkaError::BrokerError {
            operation: operation.into(),
            code,
            message: message.into(),
        }
    }

    // -----------------------------------------------------------------------
    // Classification
    // -----------------------------------------------------------------------

    /// The architectural layer this error originated from.
    ///
    /// See [`KafkaError`] for the complete variant-to-layer table.
    pub fn layer(&self) -> ErrorLayer {
        match self {
            KafkaError::Io { .. }
            | KafkaError::TlsError { .. }
            | KafkaError::ConnectionClosed
            | KafkaError::RequestTimeout
            | KafkaError::NoBootstrapBrokerAvailable(_)
            | KafkaError::NoBrokerAvailable(_)
            | KafkaError::NoCoordinator => ErrorLayer::Transport,

            KafkaError::Protocol(_)
            | KafkaError::UnsupportedApi(_)
            | KafkaError::CorrelationIdMismatch { .. } => ErrorLayer::Protocol,

            KafkaError::ProduceError(_)
            | KafkaError::TransactionError(_)
            | KafkaError::OffsetCommitError(_)
            | KafkaError::GroupError { .. }
            | KafkaError::BrokerError { .. }
            | KafkaError::TopicNotFound(_)
            | KafkaError::PartitionNotFound(_, _)
            | KafkaError::OffsetNotFound(_, _) => ErrorLayer::Broker,

            KafkaError::AuthenticationFailed(_)
            | KafkaError::MechanismNotSupported(_)
            | KafkaError::SaslError(_) => ErrorLayer::Authentication,

            KafkaError::InvalidConfiguration(_) | KafkaError::BufferLimitExceeded { .. } => {
                ErrorLayer::Configuration
            }

            KafkaError::RebalanceRequired
            | KafkaError::IllegalGeneration(_)
            | KafkaError::UnknownMemberId(_)
            | KafkaError::NoOffsetStored
            | KafkaError::InvalidTransactionState(_) => ErrorLayer::ClientState,
        }
    }

    /// The broker-reported error code, if this error carries one.
    ///
    /// Returns `Some` for the broker-code variants: [`KafkaError::ProduceError`],
    /// [`KafkaError::TransactionError`], [`KafkaError::OffsetCommitError`],
    /// [`KafkaError::GroupError`] and [`KafkaError::BrokerError`]. Transport,
    /// protocol, authentication, configuration and client-state variants
    /// return `None`; so do the metadata/routing misses
    /// ([`KafkaError::TopicNotFound`], [`KafkaError::PartitionNotFound`],
    /// [`KafkaError::OffsetNotFound`]), which are detected client-side rather
    /// than reported by a broker.
    pub fn broker_code(&self) -> Option<KafkaErrorCode> {
        match self {
            KafkaError::ProduceError(code)
            | KafkaError::TransactionError(code)
            | KafkaError::OffsetCommitError(code) => Some(*code),
            KafkaError::GroupError { error, .. } => Some(*error),
            KafkaError::BrokerError { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// The [`io::ErrorKind`] of a transport I/O or TLS failure, if any.
    pub fn io_kind(&self) -> Option<io::ErrorKind> {
        match self {
            KafkaError::Io { kind, .. } | KafkaError::TlsError { kind, .. } => Some(*kind),
            _ => None,
        }
    }

    /// Whether a broker-reported error code is retryable under the central
    /// policy.
    ///
    /// Rule: [`KafkaErrorCode::is_retriable`], plus:
    ///
    /// * `UNKNOWN_SERVER_ERROR` (`-1`): not in the protocol's retriable table
    ///   but commonly transient during leader/coordinator movement, and safe
    ///   to retry within a bounded delivery deadline;
    /// * `REBALANCE_IN_PROGRESS`: not in the protocol's retriable table
    ///   because the client must rejoin, but the operation itself can be
    ///   retried once the rebalance completes.
    pub fn broker_code_is_retryable(code: KafkaErrorCode) -> bool {
        code.is_retriable()
            || code == UNKNOWN_SERVER_ERROR
            || code == KafkaErrorCode::REBALANCE_IN_PROGRESS
    }

    /// Whether a broker-reported error code indicates stale cluster metadata
    /// (leader moved/not yet elected, topic/partition metadata not yet
    /// propagated, storage temporarily unavailable) so callers should refresh
    /// metadata before retrying.
    ///
    /// This is a supplement to [`KafkaError::broker_code_is_retryable`], not a
    /// retryability predicate: only some retryable codes benefit from a
    /// metadata refresh.
    pub fn broker_code_needs_metadata_refresh(code: KafkaErrorCode) -> bool {
        matches!(
            code,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
                | KafkaErrorCode::LEADER_NOT_AVAILABLE
                | KafkaErrorCode::NOT_LEADER_OR_FOLLOWER
                | KafkaErrorCode::REPLICA_NOT_AVAILABLE
                | KafkaErrorCode::FENCED_LEADER_EPOCH
                | KafkaErrorCode::UNKNOWN_LEADER_EPOCH
                | KafkaErrorCode::UNKNOWN_TOPIC_ID
                | KafkaErrorCode::INCONSISTENT_TOPIC_ID
                | KafkaErrorCode::KAFKA_STORAGE_ERROR
                | KafkaErrorCode::OFFSET_NOT_AVAILABLE
                | KafkaErrorCode::PREFERRED_LEADER_NOT_AVAILABLE
                | KafkaErrorCode::ELIGIBLE_LEADERS_NOT_AVAILABLE
                | KafkaErrorCode::ELECTION_NOT_NEEDED
                | KafkaErrorCode::REQUEST_TIMED_OUT
                | KafkaErrorCode::NETWORK_EXCEPTION
        )
    }

    /// Whether retrying the operation may succeed.
    ///
    /// This is the single centralized retryability policy; see [`KafkaError`]
    /// for the full rule table and the small set of documented caller-specific
    /// refinements.
    pub fn is_retryable(&self) -> bool {
        match self {
            // Transport: only transient I/O kinds; TLS failures are terminal.
            KafkaError::Io { kind, .. } => KafkaError::is_retryable_io_kind(*kind),
            KafkaError::TlsError { .. } => false,
            KafkaError::ConnectionClosed
            | KafkaError::RequestTimeout
            | KafkaError::NoCoordinator => true,
            KafkaError::NoBootstrapBrokerAvailable(errors)
            | KafkaError::NoBrokerAvailable(errors) => errors.is_retryable(),

            // Protocol: connection corruption only.
            KafkaError::CorrelationIdMismatch { .. } => true,
            KafkaError::Protocol(failure) => failure.is_retryable(),
            KafkaError::UnsupportedApi(_) => false,

            // Broker: code-driven policy; metadata misses are stale-cache
            // conditions that a refresh can resolve.
            KafkaError::ProduceError(code)
            | KafkaError::TransactionError(code)
            | KafkaError::OffsetCommitError(code) => KafkaError::broker_code_is_retryable(*code),
            KafkaError::GroupError { error, .. } => KafkaError::broker_code_is_retryable(*error),
            KafkaError::BrokerError { code, .. } => KafkaError::broker_code_is_retryable(*code),
            KafkaError::TopicNotFound(_)
            | KafkaError::PartitionNotFound(_, _)
            | KafkaError::OffsetNotFound(_, _) => true,

            // Authentication, configuration and client-state misuse are
            // terminal; only the rebalance recovery signal is retryable.
            KafkaError::AuthenticationFailed(_)
            | KafkaError::MechanismNotSupported(_)
            | KafkaError::SaslError(_)
            | KafkaError::InvalidConfiguration(_)
            | KafkaError::BufferLimitExceeded { .. }
            | KafkaError::IllegalGeneration(_)
            | KafkaError::UnknownMemberId(_)
            | KafkaError::NoOffsetStored
            | KafkaError::InvalidTransactionState(_) => false,
            KafkaError::RebalanceRequired => true,
        }
    }

    /// Whether this error is terminal, i.e. retrying the same operation will
    /// not succeed. Exact complement of [`KafkaError::is_retryable`].
    ///
    /// A caller may still apply a documented context-specific refinement (for
    /// example [`ConsumerStream`](crate::ConsumerStream) waiting on
    /// [`KafkaError::NoOffsetStored`] instead of ending).
    pub fn is_terminal(&self) -> bool {
        !self.is_retryable()
    }

    /// Whether this error originated from the transport/connection layer or
    /// from corruption of the connection's protocol stream.
    ///
    /// True for [`KafkaError::Io`], [`KafkaError::TlsError`],
    /// [`KafkaError::ConnectionClosed`], [`KafkaError::RequestTimeout`],
    /// [`KafkaError::NoBootstrapBrokerAvailable`],
    /// [`KafkaError::NoBrokerAvailable`], [`KafkaError::NoCoordinator`],
    /// [`KafkaError::CorrelationIdMismatch`] and [`KafkaError::Protocol`]
    /// failures of kind [`ProtocolFailureKind::Framing`].
    pub fn is_connection_error(&self) -> bool {
        matches!(
            self,
            KafkaError::Io { .. }
                | KafkaError::TlsError { .. }
                | KafkaError::ConnectionClosed
                | KafkaError::RequestTimeout
                | KafkaError::NoBootstrapBrokerAvailable(_)
                | KafkaError::NoBrokerAvailable(_)
                | KafkaError::NoCoordinator
                | KafkaError::CorrelationIdMismatch { .. }
        ) || self.is_connection_corrupted()
    }

    /// Whether the connection's request/response stream is out of sync and
    /// the socket must be discarded before any retry.
    ///
    /// True for [`KafkaError::CorrelationIdMismatch`] and
    /// [`KafkaError::Protocol`] failures of kind
    /// [`ProtocolFailureKind::Framing`]. The cluster layer uses this to
    /// force-close and recreate the connection and retry a request once; it is
    /// narrower than [`KafkaError::is_retryable`] (a decode failure or a
    /// timeout does not imply the stream is corrupt).
    pub fn is_connection_corrupted(&self) -> bool {
        matches!(self, KafkaError::CorrelationIdMismatch { .. })
            || matches!(
                self,
                KafkaError::Protocol(failure)
                    if matches!(failure.kind, ProtocolFailureKind::Framing)
            )
    }

    /// Whether an [`io::ErrorKind`] represents a transient transport failure
    /// that is worth retrying.
    ///
    /// Only connection/network conditions qualify. Data/configuration kinds
    /// (`InvalidData`, `InvalidInput`, `NotFound`, `PermissionDenied`,
    /// `Unsupported`, ...) — such as a frame rejected by the wire codec or a
    /// TLS configuration error — are terminal.
    pub fn is_retryable_io_kind(kind: io::ErrorKind) -> bool {
        matches!(
            kind,
            io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::NotConnected
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::TimedOut
                | io::ErrorKind::WouldBlock
                | io::ErrorKind::Interrupted
                | io::ErrorKind::UnexpectedEof
                | io::ErrorKind::HostUnreachable
                | io::ErrorKind::NetworkUnreachable
                | io::ErrorKind::NetworkDown
                | io::ErrorKind::AddrNotAvailable
        )
    }
}

impl fmt::Display for KafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KafkaError::Io { kind, message, .. } => write!(f, "I/O error ({kind:?}): {message}"),
            KafkaError::TlsError {
                addr,
                kind,
                message,
                ..
            } => write!(f, "TLS handshake failed for {addr} ({kind:?}): {message}"),
            KafkaError::ConnectionClosed => f.write_str("Connection closed"),
            KafkaError::RequestTimeout => f.write_str("Request timeout"),
            KafkaError::NoBootstrapBrokerAvailable(errors) => {
                write!(f, "No bootstrap broker available: {errors}")
            }
            KafkaError::NoBrokerAvailable(errors) => write!(f, "No broker available: {errors}"),
            KafkaError::NoCoordinator => f.write_str("No coordinator available"),
            KafkaError::Protocol(failure) => write!(f, "{failure}"),
            KafkaError::UnsupportedApi(api_key) => write!(f, "Unsupported API: {api_key}"),
            KafkaError::CorrelationIdMismatch { expected, actual } => {
                write!(
                    f,
                    "Correlation ID mismatch: expected {expected}, actual {actual}"
                )
            }
            KafkaError::ProduceError(code) => write!(f, "Produce error: {code}"),
            KafkaError::TransactionError(code) => write!(f, "Transaction error: {code}"),
            KafkaError::OffsetCommitError(code) => write!(f, "Offset commit error: {code}"),
            KafkaError::GroupError { group_id, error } => {
                write!(f, "Group '{group_id}' operation failed: {error}")
            }
            KafkaError::BrokerError {
                operation,
                code,
                message,
            } => {
                write!(f, "Broker operation '{operation}' failed: {code}")?;
                if !message.is_empty() {
                    write!(f, ": {message}")?;
                }
                Ok(())
            }
            KafkaError::TopicNotFound(topic) => write!(f, "Topic not found: {topic}"),
            KafkaError::PartitionNotFound(topic, partition) => {
                write!(f, "Partition not found: {topic}, partition {partition}")
            }
            KafkaError::OffsetNotFound(topic, partition) => {
                write!(f, "Offset not found: {topic}, partition {partition}")
            }
            KafkaError::AuthenticationFailed(message) => {
                write!(f, "Authentication failed: {message}")
            }
            KafkaError::MechanismNotSupported(message) => {
                write!(f, "Mechanism not supported: {message}")
            }
            KafkaError::SaslError(error) => write!(f, "SASL error: {error}"),
            KafkaError::InvalidConfiguration(message) => {
                write!(f, "Invalid configuration: {message}")
            }
            KafkaError::BufferLimitExceeded {
                resource,
                limit,
                requested,
            } => write!(
                f,
                "Buffer limit exceeded: {resource} allows {limit}, requested {requested}"
            ),
            KafkaError::RebalanceRequired => f.write_str("Group rebalance required"),
            KafkaError::IllegalGeneration(generation) => {
                write!(f, "Illegal group generation: {generation}")
            }
            KafkaError::UnknownMemberId(member_id) => {
                write!(f, "Unknown member id: {member_id}")
            }
            KafkaError::NoOffsetStored => f.write_str("No offset stored"),
            KafkaError::InvalidTransactionState(message) => {
                write!(f, "Invalid transaction state: {message}")
            }
        }
    }
}

impl std::error::Error for KafkaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            KafkaError::Io { source, .. } | KafkaError::TlsError { source, .. } => {
                source.as_ref().map(ErrorSource::as_error)
            }
            KafkaError::Protocol(failure) => failure.source.as_ref().map(ErrorSource::as_error),
            KafkaError::NoBootstrapBrokerAvailable(errors)
            | KafkaError::NoBrokerAvailable(errors) => Some(errors),
            KafkaError::SaslError(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for KafkaError {
    fn from(error: io::Error) -> Self {
        KafkaError::io(error)
    }
}

impl From<std::string::FromUtf8Error> for KafkaError {
    fn from(error: std::string::FromUtf8Error) -> Self {
        let message = error.to_string();
        KafkaError::Protocol(ProtocolFailure {
            kind: ProtocolFailureKind::Utf8,
            message,
            context: None,
            source: Some(ErrorSource::new(error)),
        })
    }
}

impl From<base64::DecodeError> for KafkaError {
    fn from(error: base64::DecodeError) -> Self {
        let message = error.to_string();
        KafkaError::Protocol(ProtocolFailure {
            kind: ProtocolFailureKind::Base64,
            message,
            context: None,
            source: Some(ErrorSource::new(error)),
        })
    }
}

impl From<ProtocolError> for KafkaError {
    fn from(error: ProtocolError) -> Self {
        match error {
            // I/O failures inside the protocol codec are transport failures:
            // keep the io kind and inner source chain.
            ProtocolError::Io(io) => KafkaError::io(io),
            other => {
                let kind = ProtocolFailureKind::from(&other);
                let source = ErrorSource::new(other);
                let message = source.to_string();
                KafkaError::Protocol(ProtocolFailure {
                    kind,
                    message,
                    context: None,
                    source: Some(source),
                })
            }
        }
    }
}

// ===========================================================================
// SaslError
// ===========================================================================

/// SASL mechanism exchange error.
///
/// Layer: [`ErrorLayer::Authentication`] (via [`KafkaError::SaslError`]).
/// Never retryable.
#[derive(Debug, Error, Clone)]
pub enum SaslError {
    /// The peer's SASL message did not follow the mechanism's protocol.
    #[error("Protocol error: {0}")]
    ProtocolError(String),

    /// The server challenge was malformed or invalid.
    #[error("Invalid challenge: {0}")]
    InvalidChallenge(String),

    /// Authentication was rejected (bad credentials or server error).
    #[error("Authentication failed: {0}")]
    AuthenticationFailed(String),

    /// The selected mechanism is unsupported.
    #[error("Mechanism not supported: {0}")]
    MechanismNotSupported(String),

    /// The mechanism state machine was driven out of order.
    #[error("Invalid state")]
    InvalidState,

    /// A derived key/signature was invalid.
    #[error("Invalid key: {0}")]
    InvalidKey(String),

    /// The selected mechanism requires channel binding that is unavailable.
    #[error("Channel binding required by the selected mechanism but unavailable")]
    ChannelBindingRequired,

    /// A SASL message was not valid UTF-8.
    #[error("UTF-8 error: {0}")]
    Utf8(#[from] std::string::FromUtf8Error),
}

/// Convenience result alias used across the crate.
pub type Result<T> = std::result::Result<T, KafkaError>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    /// A minimal source at the bottom of a test source chain.
    #[derive(Debug)]
    struct RootCause;

    impl fmt::Display for RootCause {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("root cause")
        }
    }

    impl std::error::Error for RootCause {}

    /// A middle error that wraps [`RootCause`].
    #[derive(Debug)]
    struct MidCause {
        source: RootCause,
    }

    impl fmt::Display for MidCause {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("middle layer")
        }
    }

    impl std::error::Error for MidCause {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.source)
        }
    }

    /// Collect `error.source()` messages from the first source down to the root.
    fn source_chain(error: &(dyn std::error::Error + 'static)) -> Vec<String> {
        let mut chain = Vec::new();
        let mut current = error.source();
        while let Some(source) = current {
            chain.push(source.to_string());
            current = source.source();
        }
        chain
    }

    fn io_error(kind: io::ErrorKind, message: &str) -> KafkaError {
        KafkaError::io(io::Error::new(kind, message.to_string()))
    }

    fn broker_conn_failures(errors: Vec<KafkaError>) -> BrokerConnErrors {
        BrokerConnErrors(
            errors
                .into_iter()
                .enumerate()
                .map(|(i, error)| BrokerConnError {
                    addr: format!("broker-{i}:9092"),
                    error,
                })
                .collect(),
        )
    }

    // -----------------------------------------------------------------------
    // Trait bounds
    // -----------------------------------------------------------------------

    #[test]
    fn kafka_error_is_clone_send_sync_static() {
        fn assert_bounds<T: Clone + Send + Sync + 'static + std::error::Error>() {}
        assert_bounds::<KafkaError>();
        // The error is moved across spawned tasks and oneshot channels; a
        // clone must exist and keep its source chain.
        let error = KafkaError::io(io::Error::new(
            io::ErrorKind::ConnectionReset,
            MidCause { source: RootCause },
        ));
        let cloned = error.clone();
        assert_eq!(source_chain(&cloned), vec!["middle layer", "root cause"]);
    }

    // -----------------------------------------------------------------------
    // Source chains
    // -----------------------------------------------------------------------

    #[test]
    fn io_error_preserves_kind_message_and_source_chain() {
        let make_raw = || {
            io::Error::new(
                io::ErrorKind::ConnectionReset,
                MidCause { source: RootCause },
            )
        };

        // Both the constructor and the `From` impl must preserve structure.
        for error in [KafkaError::io(make_raw()), KafkaError::from(make_raw())] {
            assert_eq!(error.layer(), ErrorLayer::Transport);
            assert_eq!(error.io_kind(), Some(io::ErrorKind::ConnectionReset));
            assert!(error.is_retryable());
            assert!(!error.is_terminal());
            assert!(error.is_connection_error());
            assert!(!error.is_connection_corrupted());
            assert_eq!(error.broker_code(), None);

            let text = error.to_string();
            assert!(text.contains("ConnectionReset"), "kind in display: {text}");
            assert!(text.contains("middle layer"), "message in display: {text}");
            assert_eq!(source_chain(&error), vec!["middle layer", "root cause"]);
        }
    }

    #[test]
    fn io_error_from_os_style_error_keeps_kind_without_inner_source() {
        // `io::Error::from(ErrorKind)` has no inner error to preserve: the
        // kind and message are still kept, and traversal is safely empty.
        let error = KafkaError::from(io::Error::from(io::ErrorKind::TimedOut));
        assert_eq!(error.io_kind(), Some(io::ErrorKind::TimedOut));
        assert!(error.is_retryable());
        assert!(error.source().is_none());
        assert!(error.to_string().contains("TimedOut"));
        assert!(source_chain(&error).is_empty());
    }

    #[test]
    fn io_error_kind_drives_retryability() {
        assert!(io_error(io::ErrorKind::ConnectionReset, "reset").is_retryable());
        assert!(io_error(io::ErrorKind::BrokenPipe, "pipe").is_retryable());
        assert!(io_error(io::ErrorKind::TimedOut, "timeout").is_retryable());
        assert!(io_error(io::ErrorKind::ConnectionRefused, "refused").is_retryable());

        // Decode/config kinds are terminal even though they arrive as I/O.
        assert!(!io_error(io::ErrorKind::InvalidData, "frame too large").is_retryable());
        assert!(!io_error(io::ErrorKind::InvalidInput, "bad config").is_retryable());
        assert!(!io_error(io::ErrorKind::NotFound, "missing file").is_retryable());
        assert!(!io_error(io::ErrorKind::PermissionDenied, "denied").is_retryable());
        assert!(!io_error(io::ErrorKind::Unsupported, "unsupported").is_retryable());
    }

    #[test]
    fn io_context_prefixes_message_but_keeps_kind_and_source() {
        let error = KafkaError::io_context(
            "failed to resolve bootstrap server 'b:9092'",
            io::Error::new(io::ErrorKind::TimedOut, MidCause { source: RootCause }),
        );
        assert_eq!(error.io_kind(), Some(io::ErrorKind::TimedOut));
        assert!(error.is_retryable());
        let text = error.to_string();
        assert!(text.contains("failed to resolve bootstrap server 'b:9092'"));
        assert!(text.contains("middle layer"));
        assert_eq!(source_chain(&error), vec!["middle layer", "root cause"]);
    }

    #[test]
    fn tls_error_preserves_kind_and_source_chain() {
        let error = KafkaError::tls(
            "broker-1:9092",
            io::Error::new(io::ErrorKind::InvalidData, MidCause { source: RootCause }),
        );
        assert_eq!(error.layer(), ErrorLayer::Transport);
        assert_eq!(error.io_kind(), Some(io::ErrorKind::InvalidData));
        assert!(!error.is_retryable(), "TLS failures are terminal");
        assert!(error.is_connection_error());
        let text = error.to_string();
        assert!(text.contains("broker-1:9092"), "{text}");
        assert!(text.contains("InvalidData"), "{text}");
        assert!(text.contains("middle layer"), "{text}");
        assert_eq!(source_chain(&error), vec!["middle layer", "root cause"]);
    }

    #[test]
    fn protocol_error_conversion_preserves_classification_and_source() {
        // Structural decode errors keep their exact payload in `kind` and the
        // original `ProtocolError` as a traversable source.
        let error = KafkaError::from(ProtocolError::CrcMismatch {
            expected: 0xdead,
            actual: 0xbeef,
        });
        assert_eq!(error.layer(), ErrorLayer::Protocol);
        assert!(!error.is_retryable());
        assert!(!error.is_connection_error());
        match &error {
            KafkaError::Protocol(failure) => {
                assert_eq!(
                    failure.kind,
                    ProtocolFailureKind::CrcMismatch {
                        expected: 0xdead,
                        actual: 0xbeef
                    }
                );
                assert!(failure.source.is_some(), "original error kept as source");
                assert!(failure.context.is_none());
            }
            other => panic!("expected Protocol failure, got {other:?}"),
        }
        let chain = source_chain(&error);
        assert_eq!(chain.len(), 1);
        assert!(chain[0].contains("CRC"), "chain: {chain:?}");
        let text = error.to_string();
        assert!(text.contains("CRC"), "{text}");

        let error = KafkaError::from(ProtocolError::InsufficientData {
            expected: 16,
            actual: 4,
        });
        assert!(matches!(
            &error,
            KafkaError::Protocol(ProtocolFailure {
                kind: ProtocolFailureKind::InsufficientData {
                    expected: 16,
                    actual: 4
                },
                ..
            })
        ));
        assert!(!error.is_retryable());

        let error = KafkaError::from(ProtocolError::DataTooLarge {
            max: 1024,
            actual: 2048,
        });
        assert!(matches!(
            &error,
            KafkaError::Protocol(ProtocolFailure {
                kind: ProtocolFailureKind::DataTooLarge {
                    max: 1024,
                    actual: 2048
                },
                ..
            })
        ));
        assert!(!error.is_retryable());
    }

    #[test]
    fn protocol_error_io_maps_to_structured_transport_error() {
        // I/O inside the protocol codec is a transport failure: it must keep
        // the io kind/source and the transport retryability, not become a
        // stringly protocol error.
        let error = KafkaError::from(ProtocolError::Io(io::Error::new(
            io::ErrorKind::ConnectionReset,
            MidCause { source: RootCause },
        )));
        assert!(matches!(error, KafkaError::Io { .. }));
        assert_eq!(error.layer(), ErrorLayer::Transport);
        assert_eq!(error.io_kind(), Some(io::ErrorKind::ConnectionReset));
        assert!(error.is_retryable());
        assert_eq!(source_chain(&error), vec!["middle layer", "root cause"]);
    }

    #[test]
    fn protocol_error_context_is_attached_and_source_preserved() {
        let error = KafkaError::protocol_error(
            "decoding ConsumerProtocolAssignment",
            ProtocolError::Decode("truncated assignment".into()),
        );
        assert_eq!(error.layer(), ErrorLayer::Protocol);
        assert!(!error.is_retryable());
        match &error {
            KafkaError::Protocol(failure) => {
                assert_eq!(failure.kind, ProtocolFailureKind::Decode);
                assert_eq!(
                    failure.context.as_deref(),
                    Some("decoding ConsumerProtocolAssignment")
                );
                assert!(failure.source.is_some());
            }
            other => panic!("expected Protocol failure, got {other:?}"),
        }
        let text = error.to_string();
        assert!(
            text.contains("decoding ConsumerProtocolAssignment"),
            "{text}"
        );
        assert!(text.contains("truncated assignment"), "{text}");
        assert_eq!(
            source_chain(&error),
            vec!["Decode error: truncated assignment"]
        );

        // A protocol I/O error keeps its transport structure and gains the
        // context in the message.
        let error = KafkaError::protocol_error(
            "sending SaslAuthenticate",
            ProtocolError::Io(io::Error::new(io::ErrorKind::BrokenPipe, "closed")),
        );
        assert!(matches!(error, KafkaError::Io { .. }));
        assert_eq!(error.io_kind(), Some(io::ErrorKind::BrokenPipe));
        assert!(error.is_retryable());
        assert!(error.to_string().contains("sending SaslAuthenticate"));
    }

    #[test]
    fn framing_corruption_is_retryable_and_marks_connection_corrupted() {
        let error = KafkaError::protocol_kind(
            ProtocolFailureKind::Framing,
            "response frame too short to contain a correlation id",
        );
        assert_eq!(error.layer(), ErrorLayer::Protocol);
        assert!(error.is_retryable());
        assert!(error.is_connection_error());
        assert!(error.is_connection_corrupted());

        let decode = KafkaError::protocol_kind(ProtocolFailureKind::Decode, "bad payload");
        assert!(!decode.is_retryable());
        assert!(!decode.is_connection_error());
        assert!(!decode.is_connection_corrupted());
    }

    #[test]
    fn correlation_mismatch_is_retryable_connection_corruption() {
        let error = KafkaError::CorrelationIdMismatch {
            expected: 7,
            actual: 8,
        };
        assert_eq!(error.layer(), ErrorLayer::Protocol);
        assert!(error.is_retryable());
        assert!(error.is_connection_error());
        assert!(error.is_connection_corrupted());
        assert!(error.to_string().contains("expected 7"));
    }

    #[test]
    fn utf8_and_base64_conversions_are_structured_protocol_failures() {
        let utf8 = KafkaError::from(String::from_utf8(vec![0xff, 0xfe]).unwrap_err());
        assert_eq!(utf8.layer(), ErrorLayer::Protocol);
        assert!(!utf8.is_retryable());
        assert!(matches!(
            &utf8,
            KafkaError::Protocol(ProtocolFailure {
                kind: ProtocolFailureKind::Utf8,
                source: Some(_),
                ..
            })
        ));
        assert!(!source_chain(&utf8).is_empty());

        let base64 = KafkaError::from(base64::DecodeError::InvalidByte(0, b'!'));
        assert_eq!(base64.layer(), ErrorLayer::Protocol);
        assert!(!base64.is_retryable());
        assert!(matches!(
            &base64,
            KafkaError::Protocol(ProtocolFailure {
                kind: ProtocolFailureKind::Base64,
                source: Some(_),
                ..
            })
        ));
    }

    #[test]
    fn broker_connection_errors_aggregate_retryability() {
        let retryable = KafkaError::NoBrokerAvailable(broker_conn_failures(vec![
            KafkaError::TlsError {
                addr: "b:9092".into(),
                kind: io::ErrorKind::InvalidData,
                message: "bad cert".into(),
                source: None,
            },
            KafkaError::RequestTimeout,
        ]));
        assert_eq!(retryable.layer(), ErrorLayer::Transport);
        assert!(
            retryable.is_retryable(),
            "one retryable cause keeps it retryable"
        );
        assert!(retryable.is_connection_error());
        assert!(
            retryable.source().is_some(),
            "aggregated failures are a source node"
        );

        let permanent = KafkaError::NoBootstrapBrokerAvailable(broker_conn_failures(vec![
            KafkaError::TlsError {
                addr: "b:9092".into(),
                kind: io::ErrorKind::InvalidData,
                message: "bad cert".into(),
                source: None,
            },
            KafkaError::AuthenticationFailed("bad credentials".into()),
        ]));
        assert!(
            !permanent.is_retryable(),
            "only permanent causes make the aggregate terminal"
        );
        assert!(permanent.is_terminal());

        let empty = KafkaError::NoBrokerAvailable(BrokerConnErrors(Vec::new()));
        assert!(empty.is_retryable(), "no known permanent cause");
    }

    // -----------------------------------------------------------------------
    // Classification table
    // -----------------------------------------------------------------------

    /// One row of the central classification table: the error, its layer, its
    /// retryability and the broker code it exposes.
    type Case = (KafkaError, ErrorLayer, bool, Option<KafkaErrorCode>);

    fn classification_table() -> Vec<Case> {
        vec![
            // ---- Transport ----
            (
                io_error(io::ErrorKind::ConnectionReset, "reset"),
                ErrorLayer::Transport,
                true,
                None,
            ),
            (
                io_error(io::ErrorKind::InvalidData, "bad frame"),
                ErrorLayer::Transport,
                false,
                None,
            ),
            (
                KafkaError::tls("b:9092", io::Error::new(io::ErrorKind::InvalidData, "cert")),
                ErrorLayer::Transport,
                false,
                None,
            ),
            (
                KafkaError::ConnectionClosed,
                ErrorLayer::Transport,
                true,
                None,
            ),
            (
                KafkaError::RequestTimeout,
                ErrorLayer::Transport,
                true,
                None,
            ),
            (
                KafkaError::NoBootstrapBrokerAvailable(broker_conn_failures(vec![
                    KafkaError::RequestTimeout,
                ])),
                ErrorLayer::Transport,
                true,
                None,
            ),
            (
                KafkaError::NoBootstrapBrokerAvailable(broker_conn_failures(vec![
                    KafkaError::AuthenticationFailed("no".into()),
                ])),
                ErrorLayer::Transport,
                false,
                None,
            ),
            (
                KafkaError::NoBrokerAvailable(BrokerConnErrors(Vec::new())),
                ErrorLayer::Transport,
                true,
                None,
            ),
            (KafkaError::NoCoordinator, ErrorLayer::Transport, true, None),
            // ---- Protocol ----
            (
                KafkaError::protocol_kind(ProtocolFailureKind::Framing, "short frame"),
                ErrorLayer::Protocol,
                true,
                None,
            ),
            (
                KafkaError::from(ProtocolError::Decode("bad".into())),
                ErrorLayer::Protocol,
                false,
                None,
            ),
            (
                KafkaError::from(ProtocolError::InsufficientData {
                    expected: 8,
                    actual: 2,
                }),
                ErrorLayer::Protocol,
                false,
                None,
            ),
            (
                KafkaError::from(ProtocolError::DataTooLarge {
                    max: 10,
                    actual: 20,
                }),
                ErrorLayer::Protocol,
                false,
                None,
            ),
            (
                KafkaError::from(ProtocolError::CrcMismatch {
                    expected: 1,
                    actual: 2,
                }),
                ErrorLayer::Protocol,
                false,
                None,
            ),
            (
                KafkaError::UnsupportedApi(42),
                ErrorLayer::Protocol,
                false,
                None,
            ),
            (
                KafkaError::CorrelationIdMismatch {
                    expected: 1,
                    actual: 2,
                },
                ErrorLayer::Protocol,
                true,
                None,
            ),
            // ---- Broker (code-driven) ----
            (
                KafkaError::ProduceError(KafkaErrorCode::NOT_LEADER_OR_FOLLOWER),
                ErrorLayer::Broker,
                true,
                Some(KafkaErrorCode::NOT_LEADER_OR_FOLLOWER),
            ),
            (
                KafkaError::ProduceError(KafkaErrorCode::MESSAGE_TOO_LARGE),
                ErrorLayer::Broker,
                false,
                Some(KafkaErrorCode::MESSAGE_TOO_LARGE),
            ),
            (
                KafkaError::ProduceError(UNKNOWN_SERVER_ERROR),
                ErrorLayer::Broker,
                true,
                Some(UNKNOWN_SERVER_ERROR),
            ),
            (
                KafkaError::TransactionError(KafkaErrorCode::CONCURRENT_TRANSACTIONS),
                ErrorLayer::Broker,
                true,
                Some(KafkaErrorCode::CONCURRENT_TRANSACTIONS),
            ),
            (
                KafkaError::TransactionError(KafkaErrorCode::PRODUCER_FENCED),
                ErrorLayer::Broker,
                false,
                Some(KafkaErrorCode::PRODUCER_FENCED),
            ),
            (
                KafkaError::OffsetCommitError(KafkaErrorCode::UNSTABLE_OFFSET_COMMIT),
                ErrorLayer::Broker,
                true,
                Some(KafkaErrorCode::UNSTABLE_OFFSET_COMMIT),
            ),
            (
                KafkaError::OffsetCommitError(KafkaErrorCode::INVALID_GROUP_ID),
                ErrorLayer::Broker,
                false,
                Some(KafkaErrorCode::INVALID_GROUP_ID),
            ),
            (
                KafkaError::GroupError {
                    group_id: "g".into(),
                    error: KafkaErrorCode::REBALANCE_IN_PROGRESS,
                },
                ErrorLayer::Broker,
                true,
                Some(KafkaErrorCode::REBALANCE_IN_PROGRESS),
            ),
            (
                KafkaError::GroupError {
                    group_id: "g".into(),
                    error: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
                },
                ErrorLayer::Broker,
                false,
                Some(KafkaErrorCode::GROUP_AUTHORIZATION_FAILED),
            ),
            (
                KafkaError::broker(
                    "create_topics",
                    KafkaErrorCode::NOT_CONTROLLER,
                    "not the controller",
                ),
                ErrorLayer::Broker,
                true,
                Some(KafkaErrorCode::NOT_CONTROLLER),
            ),
            (
                KafkaError::broker(
                    "fetch(t/0)",
                    KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
                    "terminal fetch error",
                ),
                ErrorLayer::Broker,
                false,
                Some(KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED),
            ),
            // ---- Broker (metadata/routing) ----
            (
                KafkaError::TopicNotFound("t".into()),
                ErrorLayer::Broker,
                true,
                None,
            ),
            (
                KafkaError::PartitionNotFound("t".into(), 0),
                ErrorLayer::Broker,
                true,
                None,
            ),
            (
                KafkaError::OffsetNotFound("t".into(), 0),
                ErrorLayer::Broker,
                true,
                None,
            ),
            // ---- Authentication ----
            (
                KafkaError::AuthenticationFailed("bad".into()),
                ErrorLayer::Authentication,
                false,
                None,
            ),
            (
                KafkaError::MechanismNotSupported("SCRAM".into()),
                ErrorLayer::Authentication,
                false,
                None,
            ),
            (
                KafkaError::SaslError(SaslError::AuthenticationFailed("bad".into())),
                ErrorLayer::Authentication,
                false,
                None,
            ),
            // ---- Configuration ----
            (
                KafkaError::InvalidConfiguration("bad".into()),
                ErrorLayer::Configuration,
                false,
                None,
            ),
            (
                KafkaError::BufferLimitExceeded {
                    resource: BufferResource::Memory,
                    limit: 4096,
                    requested: 8192,
                },
                ErrorLayer::Configuration,
                false,
                None,
            ),
            // ---- Client state ----
            (
                KafkaError::RebalanceRequired,
                ErrorLayer::ClientState,
                true,
                None,
            ),
            (
                KafkaError::IllegalGeneration(3),
                ErrorLayer::ClientState,
                false,
                None,
            ),
            (
                KafkaError::UnknownMemberId("m-1".into()),
                ErrorLayer::ClientState,
                false,
                None,
            ),
            (
                KafkaError::NoOffsetStored,
                ErrorLayer::ClientState,
                false,
                None,
            ),
            (
                KafkaError::InvalidTransactionState("already open".into()),
                ErrorLayer::ClientState,
                false,
                None,
            ),
        ]
    }

    #[test]
    fn classification_table_covers_every_layer_and_retryability_rule() {
        let table = classification_table();
        let mut covered = std::collections::HashSet::new();
        for (error, layer, retryable, broker_code) in &table {
            assert_eq!(error.layer(), *layer, "layer for {error:?}");
            assert_eq!(error.is_retryable(), *retryable, "retryable for {error:?}");
            assert_eq!(
                error.is_terminal(),
                !*retryable,
                "is_terminal is the complement for {error:?}"
            );
            assert_eq!(
                error.broker_code(),
                *broker_code,
                "broker_code for {error:?}"
            );
            for candidate in [
                ErrorLayer::Transport,
                ErrorLayer::Protocol,
                ErrorLayer::Broker,
                ErrorLayer::Authentication,
                ErrorLayer::Configuration,
                ErrorLayer::ClientState,
            ] {
                if candidate == *layer {
                    covered.insert(candidate);
                }
            }
            // Every error renders and clones without losing classification.
            assert!(!error.to_string().is_empty(), "display for {error:?}");
            assert!(!format!("{error:?}").is_empty(), "debug for {error:?}");
            let cloned = error.clone();
            assert_eq!(cloned.layer(), *layer);
            assert_eq!(cloned.is_retryable(), *retryable);
            assert_eq!(cloned.broker_code(), *broker_code);
        }
        assert_eq!(
            covered.len(),
            6,
            "the table must cover all six error layers"
        );
    }

    #[test]
    fn connection_predicates_match_the_documented_sets() {
        // Transport connectivity failures are connection errors but not
        // corruption.
        for error in [
            io_error(io::ErrorKind::ConnectionReset, "reset"),
            KafkaError::tls("b:9092", io::Error::new(io::ErrorKind::InvalidData, "cert")),
            KafkaError::ConnectionClosed,
            KafkaError::RequestTimeout,
            KafkaError::NoBootstrapBrokerAvailable(BrokerConnErrors(Vec::new())),
            KafkaError::NoBrokerAvailable(BrokerConnErrors(Vec::new())),
            KafkaError::NoCoordinator,
        ] {
            assert!(error.is_connection_error(), "{error:?}");
            assert!(!error.is_connection_corrupted(), "{error:?}");
        }

        // Stream corruption is both a connection error and corrupted.
        for error in [
            KafkaError::CorrelationIdMismatch {
                expected: 1,
                actual: 2,
            },
            KafkaError::protocol_kind(ProtocolFailureKind::Framing, "short frame"),
        ] {
            assert!(error.is_connection_error(), "{error:?}");
            assert!(error.is_connection_corrupted(), "{error:?}");
        }

        // Decode errors, broker errors and the rest are neither.
        for error in [
            KafkaError::from(ProtocolError::Decode("bad".into())),
            KafkaError::protocol_kind(ProtocolFailureKind::InvalidData, "invalid"),
            KafkaError::ProduceError(KafkaErrorCode::NOT_LEADER_OR_FOLLOWER),
            KafkaError::GroupError {
                group_id: "g".into(),
                error: KafkaErrorCode::NOT_COORDINATOR,
            },
            KafkaError::broker("op", KafkaErrorCode::NOT_CONTROLLER, ""),
            KafkaError::TopicNotFound("t".into()),
            KafkaError::PartitionNotFound("t".into(), 0),
            KafkaError::AuthenticationFailed("bad".into()),
            KafkaError::InvalidConfiguration("bad".into()),
            KafkaError::BufferLimitExceeded {
                resource: BufferResource::Records,
                limit: 1,
                requested: 2,
            },
            KafkaError::InvalidTransactionState("bad".into()),
            KafkaError::NoOffsetStored,
        ] {
            assert!(!error.is_connection_error(), "{error:?}");
            assert!(!error.is_connection_corrupted(), "{error:?}");
        }
    }

    #[test]
    fn broker_code_policy_table() {
        // Retriable: protocol table + UNKNOWN_SERVER_ERROR(-1) + REBALANCE_IN_PROGRESS.
        for code in [
            KafkaErrorCode::CORRUPT_MESSAGE,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            KafkaErrorCode::LEADER_NOT_AVAILABLE,
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER,
            KafkaErrorCode::REQUEST_TIMED_OUT,
            KafkaErrorCode::REPLICA_NOT_AVAILABLE,
            KafkaErrorCode::NETWORK_EXCEPTION,
            KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS,
            KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
            KafkaErrorCode::NOT_COORDINATOR,
            KafkaErrorCode::NOT_ENOUGH_REPLICAS,
            KafkaErrorCode::NOT_CONTROLLER,
            KafkaErrorCode::CONCURRENT_TRANSACTIONS,
            KafkaErrorCode::KAFKA_STORAGE_ERROR,
            KafkaErrorCode::FETCH_SESSION_ID_NOT_FOUND,
            KafkaErrorCode::INVALID_FETCH_SESSION_EPOCH,
            KafkaErrorCode::FENCED_LEADER_EPOCH,
            KafkaErrorCode::UNKNOWN_LEADER_EPOCH,
            KafkaErrorCode::OFFSET_NOT_AVAILABLE,
            KafkaErrorCode::UNSTABLE_OFFSET_COMMIT,
            KafkaErrorCode::THROTTLING_QUOTA_EXCEEDED,
            KafkaErrorCode::UNKNOWN_TOPIC_ID,
            KafkaErrorCode::INCONSISTENT_TOPIC_ID,
            KafkaErrorCode::REBALANCE_IN_PROGRESS,
            UNKNOWN_SERVER_ERROR,
        ] {
            assert!(
                KafkaError::broker_code_is_retryable(code),
                "{code:?} must be retryable"
            );
            assert!(
                KafkaError::ProduceError(code).is_retryable(),
                "{code:?} must be retryable through a broker variant"
            );
        }

        // Terminal: permissions/authorization, invalid/unsupported requests,
        // decode/record corruption, configuration and identity errors.
        for code in [
            KafkaErrorCode::NONE,
            KafkaErrorCode::OFFSET_OUT_OF_RANGE,
            KafkaErrorCode::INVALID_FETCH_SIZE,
            KafkaErrorCode::MESSAGE_TOO_LARGE,
            KafkaErrorCode::INVALID_REQUIRED_ACKS,
            KafkaErrorCode::ILLEGAL_GENERATION,
            KafkaErrorCode::UNKNOWN_MEMBER_ID,
            KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
            KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
            KafkaErrorCode::CLUSTER_AUTHORIZATION_FAILED,
            KafkaErrorCode::UNSUPPORTED_VERSION,
            KafkaErrorCode::INVALID_REQUEST,
            KafkaErrorCode::UNSUPPORTED_FOR_MESSAGE_FORMAT,
            KafkaErrorCode::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
            KafkaErrorCode::SECURITY_DISABLED,
            KafkaErrorCode::SASL_AUTHENTICATION_FAILED,
            KafkaErrorCode::PRODUCER_FENCED,
            KafkaErrorCode::UNSUPPORTED_COMPRESSION_TYPE,
            KafkaErrorCode::INVALID_RECORD,
        ] {
            assert!(
                !KafkaError::broker_code_is_retryable(code),
                "{code:?} must be terminal"
            );
            assert!(
                !KafkaError::ProduceError(code).is_retryable(),
                "{code:?} must be terminal through a broker variant"
            );
        }
    }

    #[test]
    fn metadata_refresh_codes_are_retryable_leader_errors() {
        for code in [
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            KafkaErrorCode::LEADER_NOT_AVAILABLE,
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER,
            KafkaErrorCode::REPLICA_NOT_AVAILABLE,
            KafkaErrorCode::FENCED_LEADER_EPOCH,
            KafkaErrorCode::UNKNOWN_LEADER_EPOCH,
            KafkaErrorCode::UNKNOWN_TOPIC_ID,
            KafkaErrorCode::INCONSISTENT_TOPIC_ID,
            KafkaErrorCode::KAFKA_STORAGE_ERROR,
        ] {
            assert!(
                KafkaError::broker_code_needs_metadata_refresh(code),
                "{code:?} should trigger a metadata refresh"
            );
            assert!(
                KafkaError::broker_code_is_retryable(code),
                "{code:?} is also retryable"
            );
        }
        for code in [
            KafkaErrorCode::MESSAGE_TOO_LARGE,
            KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
            KafkaErrorCode::INVALID_RECORD,
            KafkaErrorCode::PRODUCER_FENCED,
            UNKNOWN_SERVER_ERROR,
        ] {
            assert!(
                !KafkaError::broker_code_needs_metadata_refresh(code),
                "{code:?} is not a metadata-refresh condition"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Display / behavior compatibility
    // -----------------------------------------------------------------------

    #[test]
    fn display_for_common_errors() {
        assert!(
            KafkaError::RequestTimeout
                .to_string()
                .contains("Request timeout")
        );
        assert!(
            KafkaError::NoCoordinator
                .to_string()
                .contains("No coordinator")
        );
        assert!(
            KafkaError::ConnectionClosed
                .to_string()
                .contains("Connection closed")
        );
        assert!(
            KafkaError::TransactionError(KafkaErrorCode::PRODUCER_FENCED)
                .to_string()
                .contains("Transaction error")
        );
        let group_err = KafkaError::GroupError {
            group_id: "my-group".into(),
            error: KafkaErrorCode::NOT_COORDINATOR,
        };
        let s = group_err.to_string();
        assert!(s.contains("my-group"));
        assert!(s.contains("NOT_COORDINATOR"));

        let broker = KafkaError::broker(
            "create_topics",
            KafkaErrorCode::TOPIC_ALREADY_EXISTS,
            "already there",
        );
        let s = broker.to_string();
        assert!(s.contains("create_topics"), "{s}");
        assert!(s.contains("TOPIC_ALREADY_EXISTS"), "{s}");
        assert!(s.contains("already there"), "{s}");
        let no_details = KafkaError::broker("op", UNKNOWN_SERVER_ERROR, "");
        assert!(!no_details.to_string().ends_with(": "));

        let protocol = KafkaError::protocol("raw frame too short");
        assert_eq!(protocol.to_string(), "Protocol error: raw frame too short");
        let protocol = KafkaError::protocol_error(
            "decoding assignment",
            ProtocolError::InvalidData("bad".into()),
        );
        let s = protocol.to_string();
        assert!(
            s.starts_with("Protocol error (decoding assignment):"),
            "{s}"
        );

        let buffer = KafkaError::BufferLimitExceeded {
            resource: BufferResource::Memory,
            limit: 4096,
            requested: 8192,
        };
        let s = buffer.to_string();
        assert!(s.contains("buffer_memory"), "{s}");
        assert!(s.contains("4096"), "{s}");
        assert!(s.contains("8192"), "{s}");
    }

    #[test]
    fn broker_errors_display() {
        let err = KafkaError::NoBrokerAvailable(BrokerConnErrors(vec![BrokerConnError {
            addr: "broker-1:9092".into(),
            error: KafkaError::RequestTimeout,
        }]));
        let s = err.to_string();
        assert!(s.contains("broker-1:9092"));
        assert!(s.contains("Request timeout"));
    }

    #[test]
    fn error_layer_display() {
        assert_eq!(ErrorLayer::Transport.to_string(), "transport");
        assert_eq!(ErrorLayer::Protocol.to_string(), "protocol");
        assert_eq!(ErrorLayer::Broker.to_string(), "broker");
        assert_eq!(ErrorLayer::Authentication.to_string(), "authentication");
        assert_eq!(ErrorLayer::Configuration.to_string(), "configuration");
        assert_eq!(ErrorLayer::ClientState.to_string(), "client state");
    }

    #[test]
    fn sasl_error_source_chain_is_preserved() {
        let error = KafkaError::SaslError(SaslError::InvalidChallenge("bad nonce".into()));
        assert_eq!(error.layer(), ErrorLayer::Authentication);
        assert!(!error.is_retryable());
        let chain = source_chain(&error);
        assert_eq!(chain, vec!["Invalid challenge: bad nonce"]);
    }
}
