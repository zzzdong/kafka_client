//! SASL authentication types — credentials and mechanism identifiers.
//!
//! Actual authentication logic is in [`scram::ScramMechanism`] (SCRAM)
//! and inline in the connection handshake (PLAIN).

pub mod scram;

use std::fmt;

use zeroize::Zeroize;

// ===========================================================================
// SaslCredentials
// ===========================================================================

/// SASL credentials.
///
/// Construct via the named constructors:
/// - [`SaslCredentials::plain`] — PLAIN (SASL/PLAIN)
/// - [`SaslCredentials::scram_sha256`] — SCRAM-SHA-256
/// - [`SaslCredentials::scram_sha512`] — SCRAM-SHA-512
/// - [`SaslCredentials::scram_sha256_plus`] — SCRAM-SHA-256-PLUS (TLS channel binding)
/// - [`SaslCredentials::scram_sha512_plus`] — SCRAM-SHA-512-PLUS (TLS channel binding)
/// - [`SaslCredentials::new`] — custom mechanism
#[derive(Clone)]
pub struct SaslCredentials {
    mechanism: SaslMechanismType,
    username: String,
    password: String,
    /// Authorisation identity (used by PLAIN).
    authzid: Option<String>,
}

// Never print the password (or authorisation identity) through `Debug`; this
// type ends up inside `ClientConfig`/`ClusterConfig` debug output and in user
// logs.
impl fmt::Debug for SaslCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SaslCredentials")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("authzid", &self.authzid.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

// Best-effort scrubbing of the secret material on drop. `Zeroize` uses
// volatile writes so the compiler cannot elide the overwrite.
impl Drop for SaslCredentials {
    fn drop(&mut self) {
        self.password.zeroize();
        if let Some(authzid) = &mut self.authzid {
            authzid.zeroize();
        }
    }
}

impl SaslCredentials {
    /// Create credentials with an arbitrary mechanism.
    pub fn new(
        mechanism: SaslMechanismType,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            mechanism,
            username: username.into(),
            password: password.into(),
            authzid: None,
        }
    }

    /// PLAIN authentication.
    pub fn plain(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new(SaslMechanismType::Plain, username, password)
    }

    /// SCRAM-SHA-256 authentication.
    pub fn scram_sha256(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new(SaslMechanismType::ScramSha256, username, password)
    }

    /// SCRAM-SHA-512 authentication.
    pub fn scram_sha512(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new(SaslMechanismType::ScramSha512, username, password)
    }

    /// SCRAM-SHA-256-PLUS authentication (SCRAM bound to the TLS server
    /// certificate via RFC 5929 `tls-server-end-point` channel binding).
    ///
    /// Requires a TLS connection (`with_sasl_tls` / SASL_SSL) and a broker
    /// that supports `SCRAM-SHA-256-PLUS`; see [`SaslMechanismType`].
    pub fn scram_sha256_plus(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new(SaslMechanismType::ScramSha256Plus, username, password)
    }

    /// SCRAM-SHA-512-PLUS authentication (SCRAM bound to the TLS server
    /// certificate via RFC 5929 `tls-server-end-point` channel binding).
    ///
    /// Requires a TLS connection (`with_sasl_tls` / SASL_SSL) and a broker
    /// that supports `SCRAM-SHA-512-PLUS`; see [`SaslMechanismType`].
    pub fn scram_sha512_plus(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new(SaslMechanismType::ScramSha512Plus, username, password)
    }

    /// The SASL mechanism (PLAIN, SCRAM-SHA-256, etc.).
    pub fn mechanism(&self) -> SaslMechanismType {
        self.mechanism
    }

    /// The username.
    pub fn username(&self) -> &str {
        &self.username
    }

    /// The password.
    pub fn password(&self) -> &str {
        &self.password
    }

    /// Set the authorisation identity (SASL PLAIN only).
    ///
    /// When `None` (the default), the authorisation identity is empty and the
    /// broker authorises the connection under the username.
    pub fn with_authzid(mut self, authzid: impl Into<String>) -> Self {
        self.authzid = Some(authzid.into());
        self
    }

    /// Authorisation identity (None = same as username).
    pub fn authzid(&self) -> Option<&str> {
        self.authzid.as_deref()
    }
}

// ===========================================================================
// SaslMechanismType
// ===========================================================================

/// SASL mechanism type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanismType {
    Plain,
    ScramSha256,
    ScramSha512,
    /// SCRAM-SHA-256-PLUS: SCRAM with TLS channel binding
    /// (`tls-server-end-point`, RFC 5929). Requires a TLS connection.
    ///
    /// Note: Apache Kafka's stock broker (`ScramMechanism` in kafka-clients)
    /// only implements `SCRAM-SHA-256` and `SCRAM-SHA-512`; selecting a
    /// `-PLUS` mechanism against such a broker fails during the SASL
    /// handshake. Use it only with brokers/proxies that advertise the
    /// `-PLUS` mechanism.
    ScramSha256Plus,
    /// SCRAM-SHA-512-PLUS: see [`SaslMechanismType::ScramSha256Plus`].
    ScramSha512Plus,
    /// SASL/GSSAPI (Kerberos). Credentials are a principal + keytab rather
    /// than a username/password, and are used during connection establishment
    /// when Kerberos credentials are configured on the connection builder.
    Gssapi,
}

impl SaslMechanismType {
    /// Protocol name sent on the wire (e.g. "PLAIN", "SCRAM-SHA-256").
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
            Self::ScramSha256Plus => "SCRAM-SHA-256-PLUS",
            Self::ScramSha512Plus => "SCRAM-SHA-512-PLUS",
            Self::Gssapi => "GSSAPI",
        }
    }

    /// Whether this mechanism requires a TLS connection with a peer
    /// certificate (channel binding).
    pub fn requires_tls(&self) -> bool {
        matches!(self, Self::ScramSha256Plus | Self::ScramSha512Plus)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_debug_redacts_secrets() {
        let creds =
            SaslCredentials::plain("alice", "super-secret-password").with_authzid("admin-authzid");
        let debug = format!("{creds:?}");
        assert!(debug.contains("Plain"), "missing mechanism: {debug}");
        assert!(debug.contains("alice"), "missing username: {debug}");
        assert!(debug.contains("<redacted>"), "missing redaction: {debug}");
        assert!(
            !debug.contains("super-secret-password"),
            "password leaked through Debug: {debug}"
        );
        assert!(
            !debug.contains("admin-authzid"),
            "authzid leaked through Debug: {debug}"
        );
    }

    #[test]
    fn credentials_clone_keeps_working_values() {
        let creds = SaslCredentials::scram_sha256("alice", "secret");
        let cloned = creds.clone();
        assert_eq!(cloned.username(), "alice");
        assert_eq!(cloned.password(), "secret");
        assert_eq!(cloned.mechanism(), SaslMechanismType::ScramSha256);
    }

    #[test]
    fn mechanism_names_and_tls_requirements() {
        assert_eq!(
            SaslMechanismType::ScramSha256Plus.as_str(),
            "SCRAM-SHA-256-PLUS"
        );
        assert_eq!(
            SaslMechanismType::ScramSha512Plus.as_str(),
            "SCRAM-SHA-512-PLUS"
        );
        assert!(SaslMechanismType::ScramSha256Plus.requires_tls());
        assert!(SaslMechanismType::ScramSha512Plus.requires_tls());
        assert!(!SaslMechanismType::ScramSha256.requires_tls());
        assert!(!SaslMechanismType::Plain.requires_tls());
    }
}
