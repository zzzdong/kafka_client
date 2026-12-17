//! Connection layer — TCP/TLS connection management with Kafka protocol
//!
//! Architecture:
//!
//! ```text
//! ConnectionHandle (Clone, no lock)
//!   │ cmd_tx: mpsc::UnboundedSender
//!   │
//!   └─→ ConnectionReactor (spawned task)
//!          │ framed.send / framed.next
//!          │ pending: HashMap<cid, oneshot::Sender>
//!          │
//!          └─→ TCP
//! ```
//!
//! Multiple [`ConnectionHandle`]s to the same broker share one reactor.
//! Each handle can dispatch requests concurrently — the reactor matches
//! responses to callers via correlation_id, allowing true pipelining.
//!
//! # Module layout
//!
//! The layer is split by responsibility:
//!
//! - `builder`: [`Builder`], which runs TCP → TLS → `ApiVersions` → SASL and
//!   turns the result into a pipelining handle, a sequential connection, or a
//!   raw framed stream.
//! - `handle`: [`ConnectionHandle`], the cloneable, lock-free request API
//!   (typed requests, raw frames, structured header + raw body, `acks=0`
//!   sends, graceful close).
//! - `handshake`: [`Handshake`], `ApiVersions` version negotiation and SASL
//!   authentication (PLAIN, SCRAM, SCRAM-PLUS, GSSAPI/Kerberos).
//! - `reactor`: the background task that owns the socket, the command channel
//!   fed by handles, and the response correlation-ID helper used to route
//!   responses back to callers.
//! - `sequential`: [`SequentialConnection`], the strict one-request-at-a-time
//!   connection used during connection establishment.
//! - `versions`: [`NegotiatedVersions`], the per-API version map produced by
//!   the handshake.

mod builder;
mod handle;
mod handshake;
mod reactor;
mod sequential;
mod versions;

pub use builder::Builder;
pub use handle::ConnectionHandle;
pub use handshake::Handshake;
pub use sequential::SequentialConnection;
pub use versions::NegotiatedVersions;
