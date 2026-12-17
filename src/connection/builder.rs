//! Connection builder: TCP → TLS → ApiVersions → SASL lifecycle.

use std::time::Duration;

use tokio_util::codec::Framed;
use tracing::debug;

use super::ConnectionHandle;
use super::handshake::Handshake;
use super::sequential::SequentialConnection;
use super::versions::NegotiatedVersions;
use crate::error::{KafkaError, Result};
use crate::wire::{KafkaCodec, KafkaFramed};
use kafka_client_protocol as protocol;

/// Connection builder.
///
/// Handles the full connection lifecycle:
/// 1. Establish TCP/TLS socket
/// 2. Perform version negotiation (ApiVersions)
/// 3. SASL authentication (if configured)
/// 4. Return a [`ConnectionHandle`] backed by a reactor task.
pub struct Builder {
    addr: std::net::SocketAddr,
    security_protocol: crate::transport::SecurityProtocol,
    client_name: String,
    client_version: String,
    client_id: Option<String>,
    sasl_config: Option<(crate::sasl::SaslMechanismType, crate::sasl::SaslCredentials)>,
    kerberos_config: Option<krb5_gss::KerberosCredentials>,
    /// Broker hostname (used to build the Kerberos service principal
    /// `service/host`). Falls back to the IP address when `None`.
    broker_hostname: Option<String>,
    /// KDC hostname (falls back to the realm domain or `localhost` when `None`).
    kdc_host: Option<String>,
    /// KDC port. Defaults to 88.
    kdc_port: u16,
    /// Per-request timeout.
    request_timeout: Duration,
    /// Maximum frame size in bytes. Defaults to 100 MiB.
    max_frame_size: usize,
    /// Whether SASL PLAIN may be used over a non-TLS transport.
    allow_plaintext_sasl: bool,
}

impl Builder {
    pub fn new(
        addr: std::net::SocketAddr,
        security_protocol: crate::transport::SecurityProtocol,
        client_name: String,
        client_version: String,
    ) -> Self {
        Builder {
            addr,
            security_protocol,
            client_name,
            client_version,
            client_id: Some("kafka-client".to_string()),
            sasl_config: None,
            kerberos_config: None,
            broker_hostname: None,
            kdc_host: None,
            kdc_port: 88,
            request_timeout: Duration::from_secs(60),
            max_frame_size: crate::wire::DEFAULT_MAX_FRAME_SIZE,
            allow_plaintext_sasl: false,
        }
    }

    pub fn with_sasl(
        mut self,
        mechanism: crate::sasl::SaslMechanismType,
        credentials: crate::sasl::SaslCredentials,
    ) -> Self {
        self.sasl_config = Some((mechanism, credentials));
        self
    }

    /// Explicitly allow SASL PLAIN over a non-TLS transport.
    ///
    /// SASL/PLAIN puts the password on the wire in clear text. The connection
    /// builder (and [`ClientConfig`](crate::ClientConfig)) rejects PLAIN over
    /// TCP by default; call this only for trusted networks such as a local
    /// test broker. Prefer SASL_SSL/TLS whenever credentials are involved.
    pub fn allow_plaintext_sasl(mut self) -> Self {
        self.allow_plaintext_sasl = true;
        self
    }

    pub fn with_client_id(mut self, client_id: String) -> Self {
        self.client_id = Some(client_id);
        self
    }

    /// Configure SASL/GSSAPI (Kerberos) authentication.
    ///
    /// Switches the security protocol to `SaslPlaintext` (combine with TLS
    /// separately if needed).
    pub fn with_kerberos(mut self, credentials: krb5_gss::KerberosCredentials) -> Self {
        self.security_protocol = crate::transport::SecurityProtocol::SaslPlaintext;
        self.kerberos_config = Some(credentials);
        self
    }

    /// Set the KDC address (hostname + port). Only takes effect when Kerberos
    /// authentication is enabled.
    pub fn with_kdc(mut self, host: impl Into<String>, port: u16) -> Self {
        self.kdc_host = Some(host.into());
        self.kdc_port = port;
        self
    }

    /// Set the KDC address from optional cluster configuration.
    ///
    /// `None` keeps the handshake's realm/`localhost` fallback instead of
    /// turning a missing host into an empty string; `port` is always applied.
    pub(crate) fn with_kdc_optional(mut self, host: Option<String>, port: u16) -> Self {
        self.kdc_host = host;
        self.kdc_port = port;
        self
    }

    /// Set the broker hostname (used for the Kerberos service principal).
    /// Kerberos expects the `service/hostname` form; falls back to the IP
    /// string when unset.
    pub fn with_broker_hostname(mut self, host: impl Into<String>) -> Self {
        self.broker_hostname = Some(host.into());
        self
    }

    /// Set the maximum time a single request may wait for a response.
    ///
    /// Defaults to 60 seconds. Must be larger than any fetch `max_wait`,
    /// since a fetch may legitimately block on the broker for that long.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Set the maximum accepted frame size, in bytes.
    ///
    /// Defaults to 100 MiB. Frames larger than this are rejected by the codec
    /// with a transport [`KafkaError::Io`] of kind `InvalidData`, in both
    /// directions. Raise this when relaying unusually large record batches
    /// (see [`Builder::build_framed`]).
    pub fn with_max_frame_size(mut self, max_frame_size: usize) -> Self {
        self.max_frame_size = max_frame_size;
        self
    }

    /// Run the shared connection pipeline: TCP → TLS → ApiVersions → SASL.
    ///
    /// Stops at a [`SequentialConnection`], which each public `build*` method
    /// then converts into its own connection shape. Keeping this in one place
    /// guarantees every entry point performs the exact same handshake and
    /// authentication steps.
    async fn establish(self) -> Result<SequentialConnection> {
        // Refuse to put SASL PLAIN credentials on an unencrypted wire unless
        // the caller explicitly opted in. `ClientConfig::validate` enforces the
        // same policy earlier; checking here covers direct `Builder` users.
        if let Some((mechanism, _)) = &self.sasl_config
            && *mechanism == crate::sasl::SaslMechanismType::Plain
            && !self.security_protocol.uses_tls()
            && !self.allow_plaintext_sasl
        {
            return Err(KafkaError::InvalidConfiguration(
                "SASL PLAIN over an unencrypted connection is disabled: the password would be \
                 sent in clear text. Use TLS (`with_sasl_tls`) or, for trusted networks only, \
                 call `allow_plaintext_sasl()`."
                    .into(),
            ));
        }

        // 1. Establish the transport (TCP, optionally wrapped in TLS).
        //
        // `TransportConnector` returns a plain `io::Error`; map it here so the
        // per-stage error contract documented on `build()` is preserved.
        let uses_tls = self.security_protocol.uses_tls();
        let stream =
            crate::transport::TransportConnector::connect(self.addr, &self.security_protocol)
                .await
                .map_err(|e| {
                    if uses_tls {
                        KafkaError::tls(self.addr.to_string(), e)
                    } else {
                        KafkaError::io_context(format!("failed to connect to {}", self.addr), e)
                    }
                })?;

        let framed = KafkaFramed::new(Framed::new(
            stream,
            KafkaCodec::new_with_max_frame_size(self.max_frame_size),
        ));

        // 2. Sequential handshake (ApiVersions negotiation)
        let mut seq_conn = SequentialConnection::new(framed, self.client_id, self.request_timeout);

        let negotiated =
            Handshake::perform(&mut seq_conn, self.client_name, self.client_version).await?;
        seq_conn.set_negotiated(negotiated);

        // 2.5. Probe server for SASL requirement (client has no credentials configured)
        let has_kerberos = self.kerberos_config.is_some();
        if !self.sasl_config.is_some() && !has_kerberos {
            let probe_req = protocol::SaslHandshakeRequest {
                mechanism: "PLAIN".to_string(),
            };
            match seq_conn
                .send_request::<_, protocol::SaslHandshakeResponse>(&probe_req)
                .await
            {
                Ok(resp) if !resp.mechanisms.is_empty() => {
                    return Err(KafkaError::AuthenticationFailed(format!(
                        "SASL authentication required, missing credentials. \
                         Server SASL mechanisms: {}. Available client: plain, scram_sha256, scram_sha512.",
                        resp.mechanisms.join(", ")
                    )));
                }
                Ok(_) => {
                    debug!("Server does not require SASL authentication");
                }
                Err(e) => {
                    return Err(KafkaError::AuthenticationFailed(format!(
                        "SASL authentication required, missing credentials. Probe error: {}.",
                        e
                    )));
                }
            }
        }

        // 3. SASL authentication (Kerberos/GSSAPI)
        if let Some(mut creds) = self.kerberos_config.clone() {
            // Each broker connection uses its own service principal: the
            // connection-level hostname (resolved from the advertised host in
            // metadata, see `BrokerManager`) takes precedence, so every broker
            // in a multi-broker cluster authenticates with its own
            // `kafka/<host>` principal. When unset, fall back to the hostname
            // configured in `credentials`, then to the IP address.
            if let Some(ref h) = self.broker_hostname {
                creds = creds.with_broker_hostname(h.clone());
            }
            Handshake::sasl_authenticate_gssapi(
                &mut seq_conn,
                creds,
                &self.addr.ip().to_string(), // fallback when creds.broker_hostname not set
                self.kdc_host.as_deref(),
                self.kdc_port,
            )
            .await?;
        } else if let Some((mechanism, credentials)) = self.sasl_config {
            Handshake::sasl_authenticate(&mut seq_conn, mechanism, credentials).await?;
        }

        Ok(seq_conn)
    }

    /// Build the connection: TCP → TLS → handshake → SASL → reactor handle.
    ///
    /// This is the standard entry point. The returned [`ConnectionHandle`]
    /// is cloneable and multiplexes concurrent requests over a single socket.
    ///
    /// # Errors
    ///
    /// Errors are structured and keep their layer (see [`KafkaError`]):
    /// - [`KafkaError::Io`] — TCP connection failure (address unreachable, port
    ///   not listening, etc.); retryable only for transient I/O kinds;
    /// - [`KafkaError::TlsError`] — TLS handshake/certificate failure
    ///   (terminal: security/configuration problem);
    /// - [`KafkaError::Protocol`] — wire/protocol failure during the handshake
    ///   (for example a malformed `ApiVersions` response);
    /// - [`KafkaError::BrokerError`] — the broker rejected `ApiVersions`
    ///   negotiation with a Kafka error code;
    /// - [`KafkaError::AuthenticationFailed`] /
    ///   [`KafkaError::MechanismNotSupported`] — SASL authentication or
    ///   mechanism failure (wrong credentials, unsupported mechanism, missing
    ///   credentials for a SASL-required broker);
    /// - [`KafkaError::SaslError`] — SASL mechanism exchange failure (for
    ///   example a malformed SCRAM challenge).
    pub async fn build(self) -> Result<ConnectionHandle> {
        Ok(self.establish().await?.into_pipeline())
    }

    /// Build the connection but stop at the sequential (one-request-at-a-time) stage.
    ///
    /// **Experimental.** This API is new in 0.8.0 and may change in a future
    /// minor release.
    ///
    /// Performs the identical TCP → TLS → ApiVersions → SASL pipeline as
    /// [`build`](Self::build), but returns the connection *before* a reactor
    /// task is spawned. Useful for simple tools that issue a handful of
    /// requests in strict order and do not need pipelining.
    ///
    /// Call [`SequentialConnection::into_pipeline`] later to upgrade to a
    /// multiplexed [`ConnectionHandle`].
    ///
    /// # Errors
    ///
    /// Same as [`build`](Self::build).
    pub async fn build_sequential(self) -> Result<SequentialConnection> {
        self.establish().await
    }

    /// Build the connection and return the raw framed stream for 1:1 frame relay.
    ///
    /// **Experimental.** This API is new in 0.8.0 and may change in a future
    /// minor release as proxy/relay use cases become clearer.
    ///
    /// Performs the identical TCP → TLS → ApiVersions → SASL pipeline as
    /// [`build`](Self::build), but returns the authenticated [`KafkaFramed`]
    /// directly instead of spawning a reactor. The caller drives the socket and
    /// owns correlation-id handling entirely.
    ///
    /// This is the intended API for proxy / gateway use cases that forward
    /// frames verbatim between a downstream client and a broker: because there
    /// is no reactor, downstream correlation IDs pass through untouched and
    /// cannot collide with internally generated ones (unlike
    /// [`ConnectionHandle::send_raw_frame`]).
    ///
    /// The [`NegotiatedVersions`] from the handshake are returned alongside the
    /// stream so callers can reject APIs the broker does not support without
    /// issuing a second `ApiVersions` request.
    ///
    /// # The connection is already authenticated
    ///
    /// **Do not forward a downstream client's `ApiVersions`, `SaslHandshake`,
    /// or `SaslAuthenticate` frames over this stream.** The broker's connection
    /// state machine has already completed negotiation and authentication;
    /// replaying those frames will be rejected or misinterpreted. A proxy
    /// should answer them locally (using the returned [`NegotiatedVersions`])
    /// and forward only post-authentication frames.
    ///
    /// # Frame size
    ///
    /// The codec's limit applies to relayed frames in both directions; see
    /// [`with_max_frame_size`](Self::with_max_frame_size) if you relay large
    /// record batches.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use futures::{SinkExt, StreamExt};
    /// use kafka_client::wire::KafkaFrame;
    ///
    /// let (framed, negotiated) = builder.build_framed().await?;
    /// // Split into independent read/write halves for full-duplex relaying.
    /// let (mut sink, mut stream) = framed.split();
    ///
    /// sink.send(KafkaFrame::new(request_bytes)).await?;
    /// if let Some(frame) = stream.next().await {
    ///     let response_bytes = frame?.data;
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Same as [`build`](Self::build).
    pub async fn build_framed(self) -> Result<(KafkaFramed, NegotiatedVersions)> {
        Ok(self.establish().await?.into_framed_parts())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    // --- SASL PLAIN plaintext gate (Builder defense in depth) ---

    #[tokio::test]
    async fn builder_rejects_plain_sasl_without_tls_by_default() {
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let builder = Builder::new(
            addr,
            crate::transport::SecurityProtocol::SaslPlaintext,
            "test-client".to_string(),
            "0.0.0".to_string(),
        )
        .with_sasl(
            crate::sasl::SaslMechanismType::Plain,
            crate::sasl::SaslCredentials::plain("user", "pass"),
        );

        let err = builder.build().await.err().expect("expected config error");
        assert!(
            matches!(err, KafkaError::InvalidConfiguration(_)),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn builder_allows_plain_sasl_with_explicit_opt_in() {
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let builder = Builder::new(
            addr,
            crate::transport::SecurityProtocol::SaslPlaintext,
            "test-client".to_string(),
            "0.0.0".to_string(),
        )
        .with_sasl(
            crate::sasl::SaslMechanismType::Plain,
            crate::sasl::SaslCredentials::plain("user", "pass"),
        )
        .allow_plaintext_sasl();

        // The gate is passed; the connection then fails at the TCP layer.
        let err = builder.build().await.err().expect("expected TCP error");
        assert!(
            matches!(err, KafkaError::Io { .. }),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn optional_kdc_keeps_missing_host_as_none() {
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let builder = Builder::new(
            addr,
            crate::transport::SecurityProtocol::SaslPlaintext,
            "test-client".to_string(),
            "0.0.0".to_string(),
        )
        .with_kdc_optional(None, 9999);
        assert!(
            builder.kdc_host.is_none(),
            "a missing KDC host must stay None so the realm fallback applies"
        );
        assert_eq!(builder.kdc_port, 9999);

        let builder = builder.with_kdc_optional(Some("kdc.example.com".to_string()), 88);
        assert_eq!(builder.kdc_host.as_deref(), Some("kdc.example.com"));
        assert_eq!(builder.kdc_port, 88);
    }
}
