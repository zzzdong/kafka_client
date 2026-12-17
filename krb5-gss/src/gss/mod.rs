//! GSS-API layer (krb5 mechanism): SASL/GSSAPI client authentication based on Kerberos service tickets.
//!
//! This module provides a pure-Rust krb5 GSS mechanism initiator that can interop with any
//! server-first multi-round SASL/GSSAPI service (e.g. Kafka, LDAP over GSSAPI),
//! and is not tied to any specific service.
//!
//! # 架构
//!
//! - [`GssContext`] trait: interaction interface aligned with SASL/GSSAPI server-first multi-round exchange
//! - [`NativeGssContext`]: implementation based on `krb5-gss` KDC tickets
//! - [`acquire_gss_context`]: async factory: KDC ticket acquisition → context creation
//!
//! Source layout: `token` (GSS InitialContextToken OID wrapper), `ap` (AP-REQ / AP-REP),
//! `wrap` (RFC 4121 per-message WRAP / MIC tokens), `context` ([`GssContext`] /
//! [`NativeGssContext`]), and `client` ([`GssClient`] / [`acquire_gss_context`]).
//! All public items are re-exported here so `krb5_gss::gss::*` stays the public API.
//!
//! # Handshake flow (Kafka example)
//!
//! ```text
//! Client                                      Acceptor (e.g. Kafka Broker)
//!   │                                              │
//!   │── SaslHandshakeRequest("GSSAPI") ───────────→│
//!   │←── SaslHandshakeResponse(OK) ───────────────│
//!   │── SaslAuthenticateRequest(AP-REQ) ──────────→│   ← initial_token()
//!   │←── SaslAuthenticateResponse(AP-REP) ────────│   ← handle_challenge()
//!   │── SaslAuthenticateRequest(empty) ───────────→│   ← 收尾确认
//!   │←── SaslAuthenticateResponse(OK) ────────────│
//! ```
//!
//! GSS 令牌格式 (RFC 1964 / RFC 4121)：
//! ```text
//! GSS-API InitialContextToken ::=
//!   [APPLICATION 0] IMPLICIT SEQUENCE {
//!     thisMech  OID (krb5 = 1.2.840.113554.1.2.2),
//!     innerToken AP-REQ / AP-REP DER
//!   }
//! ```

mod ap;
mod client;
mod context;
mod token;
mod wrap;

pub use ap::{ApReqOptions, build_ap_req_token, unwrap_ap_req_token, verify_ap_rep_token};
pub use client::{GssClient, acquire_gss_context};
pub use context::{GssContext, NativeGssContext};
pub use token::{KRB5_OID, unwrap_gss_token, wrap_gss_initial_token};
pub use wrap::{
    gss_mic_token, gss_unwrap_wrap_token, gss_wrap_size_limit, gss_wrap_token,
    gss_wrap_token_confidential, verify_gss_mic_token,
};

#[cfg(test)]
mod tests;
