use super::NetworkStream;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::{self, ClientConfig};
use tracing::warn;

/// TLS configuration.
///
/// Certificate verification is always enabled. The `NoCertificateVerification`
/// path in rustls 0.23 is incompatible with the Kafka TLS stack (it causes an
/// `AlertReceived` error), so this library does not provide a way to skip
/// certificate verification.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TlsConfig {
    /// Server domain name used for SNI and certificate verification.
    pub domain: String,
    /// Path to a CA certificate file. If not set, the system certificate store
    /// is used.
    pub ca_cert_path: Option<String>,
    /// Path to the client certificate (used for mTLS).
    pub client_cert_path: Option<String>,
    /// Path to the client private key (used for mTLS).
    pub client_key_path: Option<String>,
}

impl TlsConfig {
    /// Validate the configuration without touching the filesystem.
    ///
    /// This is called from both `ClientConfig::validate` (fail fast before
    /// any network I/O) and [`TlsNetworkStream::from_stream`] (so direct
    /// users of the transport layer get the same policy).
    pub(crate) fn validate(&self) -> std::result::Result<(), String> {
        if self.domain.trim().is_empty() {
            return Err(
                "TLS domain (used for SNI and certificate verification) must not be empty"
                    .to_string(),
            );
        }

        match (&self.client_cert_path, &self.client_key_path) {
            (Some(_), Some(_)) | (None, None) => Ok(()),
            (Some(_), None) => Err(
                "incomplete mTLS configuration: client_cert_path is set but client_key_path is \
                 missing"
                    .to_string(),
            ),
            (None, Some(_)) => Err(
                "incomplete mTLS configuration: client_key_path is set but client_cert_path is \
                 missing"
                    .to_string(),
            ),
        }
    }
}

/// TLS network stream.
pub struct TlsNetworkStream {
    inner: tokio_rustls::client::TlsStream<TcpStream>,
}

/// A validated TLS client configuration ready to be used for a handshake.
///
/// Produced by [`TlsNetworkStream::prepare`]. Preparing performs all
/// configuration validation and certificate/key file loading *without* any
/// network I/O, so callers can report configuration errors as TLS failures
/// before dialing the broker.
pub struct PreparedTlsConfig {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

impl TlsNetworkStream {
    /// Establish a TLS connection (TCP connection + TLS handshake).
    ///
    /// The configuration is validated and prepared before dialing, so a bad
    /// domain or mTLS configuration is reported as an `InvalidInput` /
    /// file-read error even when the broker is unreachable.
    ///
    /// The returned [`io::Error`] does not distinguish TCP connection failures
    /// from TLS handshake failures; callers that need to tell them apart (for
    /// example to decide retryability) should use the staged API
    /// ([`TcpNetworkStream::connect`](super::TcpNetworkStream::connect) +
    /// [`TlsNetworkStream::prepare`] + [`TlsNetworkStream::handshake`]) or the
    /// connection [`Builder`](crate::connection::Builder).
    pub async fn connect(addr: SocketAddr, config: TlsConfig) -> io::Result<Self> {
        let prepared = Self::prepare(&config)?;
        let tcp = TcpStream::connect(addr).await?;
        Self::handshake(tcp, prepared).await
    }

    /// Validate the TLS configuration and load its certificates/keys without
    /// opening any connection.
    ///
    /// Errors are reported as [`io::Error`] and preserve their kind:
    /// `InvalidInput` for an empty domain or half-configured mTLS, the
    /// filesystem error kind for unreadable certificate/key files, and
    /// `InvalidData` for malformed PEM or unusable certificates. A handshake
    /// is only attempted when this returns `Ok`.
    pub fn prepare(config: &TlsConfig) -> io::Result<PreparedTlsConfig> {
        let domain = config.domain.clone();
        let tls_config = Self::build_config(config)?;

        let connector = TlsConnector::from(tls_config);
        let server_name = ServerName::try_from(domain)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        Ok(PreparedTlsConfig {
            connector,
            server_name,
        })
    }

    /// Perform the TLS handshake over an already-established TCP stream using
    /// a configuration returned by [`TlsNetworkStream::prepare`].
    ///
    /// Only the handshake runs here: errors are certificate/hostname/protocol
    /// failures (or the peer closing the connection), never TCP dial failures.
    pub async fn handshake(tcp: TcpStream, prepared: PreparedTlsConfig) -> io::Result<Self> {
        let PreparedTlsConfig {
            connector,
            server_name,
        } = prepared;
        let tls_stream = connector.connect(server_name, tcp).await?;
        Ok(Self { inner: tls_stream })
    }

    /// Perform the TLS handshake over an existing TCP stream.
    ///
    /// Splitting TCP connection and TLS handshake into two separate steps makes
    /// it easier for callers to distinguish between:
    /// - TCP-level failures (unreachable address, port not listening, etc.)
    /// - TLS-level failures (certificate errors, hostname mismatch, etc.)
    pub async fn from_stream(tcp: TcpStream, config: TlsConfig) -> io::Result<Self> {
        let prepared = Self::prepare(&config)?;
        Self::handshake(tcp, prepared).await
    }

    /// Build a TLS client configuration.
    ///
    /// Always uses the standard certificate verification path. The
    /// `NoCertificateVerification` path in rustls 0.23 is incompatible with
    /// the Kafka TLS stack (it causes an `AlertReceived` error).
    fn build_config(config: &TlsConfig) -> io::Result<Arc<ClientConfig>> {
        // Reject half-configured mTLS up front: silently falling back to
        // `with_no_client_auth()` would hide the misconfiguration until the
        // broker rejects the handshake.
        config
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        // Load and parse the client certificate/key before touching the root
        // store: a broken mTLS setup should be reported even when the system
        // trust store happens to be unavailable.
        let client_auth: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> =
            if let (Some(cert_path), Some(key_path)) =
                (&config.client_cert_path, &config.client_key_path)
            {
                let cert_file = std::fs::read(cert_path).map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!("failed to read client certificate '{cert_path}': {e}"),
                    )
                })?;
                let key_file = std::fs::read(key_path).map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!("failed to read client private key '{key_path}': {e}"),
                    )
                })?;

                let certs = rustls_pemfile::certs(&mut cert_file.as_slice())
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let key = rustls_pemfile::private_key(&mut key_file.as_slice())
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "No private key found")
                    })?;
                Some((certs, key))
            } else {
                None
            };

        let mut root_certs = rustls::RootCertStore::empty();

        if let Some(ca_path) = &config.ca_cert_path {
            let ca_cert = std::fs::read(ca_path).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("failed to read CA certificate '{ca_path}': {e}"),
                )
            })?;
            for result in rustls_pemfile::certs(&mut ca_cert.as_slice()) {
                let cert = result.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                root_certs
                    .add(cert)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            }
        } else {
            let native_certs = rustls_native_certs::load_native_certs();
            for error in &native_certs.errors {
                warn!("Failed to load a native root certificate: {}", error);
            }
            if native_certs.certs.is_empty() {
                let detail = native_certs
                    .errors
                    .first()
                    .map(|e| format!(" (first error: {e})"))
                    .unwrap_or_default();
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no native root certificates could be loaded{detail}"),
                ));
            }
            for cert in native_certs.certs {
                root_certs
                    .add(cert)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            }
        }

        // Resolve the crypto provider explicitly: rustls 0.23.49 deprecated
        // `ClientConfig::builder()` in favour of `builder_with_provider()`.
        // Prefer a provider installed by the application, otherwise use the
        // crate-feature default (aws-lc-rs).
        let provider = rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
        let config_builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
            .with_root_certificates(root_certs);

        let client_config = match client_auth {
            Some((certs, key)) => config_builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            None => config_builder.with_no_client_auth(),
        };

        Ok(Arc::new(client_config))
    }
}

// AsyncRead implementation
impl AsyncRead for TlsNetworkStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

// AsyncWrite implementation
impl AsyncWrite for TlsNetworkStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

// NetworkStream implementation
impl NetworkStream for TlsNetworkStream {
    fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.get_ref().0.peer_addr()
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.get_ref().0.local_addr()
    }

    fn is_secure(&self) -> bool {
        true
    }

    fn tls_server_end_point(&self) -> Option<Vec<u8>> {
        let peer_certificates = self.inner.get_ref().1.peer_certificates()?;
        let leaf = peer_certificates.first()?;
        super::channel_binding::tls_server_end_point(leaf.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> TlsConfig {
        TlsConfig {
            domain: "broker.example.com".to_string(),
            ..Default::default()
        }
    }

    /// Valid TLS configuration that trusts the checked-in test CA.
    fn fixture_config() -> TlsConfig {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/tls");
        TlsConfig {
            domain: "localhost".to_string(),
            ca_cert_path: Some(format!("{dir}/ca-cert.pem")),
            ..Default::default()
        }
    }

    /// Reserve a local port and release it immediately so connecting is
    /// refused.
    fn closed_port() -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        drop(listener);
        addr
    }

    #[test]
    fn empty_domain_is_rejected() {
        let config = TlsConfig::default();
        let err = config.validate().unwrap_err();
        assert!(err.contains("domain"), "unexpected error: {err}");
    }

    #[test]
    fn mtls_requires_cert_and_key_together() {
        let cert_only = TlsConfig {
            client_cert_path: Some("/tmp/client.crt".to_string()),
            ..base_config()
        };
        let err = cert_only.validate().unwrap_err();
        assert!(err.contains("client_key_path"), "unexpected error: {err}");

        let key_only = TlsConfig {
            client_key_path: Some("/tmp/client.key".to_string()),
            ..base_config()
        };
        let err = key_only.validate().unwrap_err();
        assert!(err.contains("client_cert_path"), "unexpected error: {err}");
    }

    #[test]
    fn mtls_half_config_fails_build_before_reading_files() {
        let config = TlsConfig {
            client_cert_path: Some("/does/not/exist/client.crt".to_string()),
            ..base_config()
        };
        let err = TlsNetworkStream::build_config(&config).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn client_cert_read_errors_include_the_path() {
        let config = TlsConfig {
            client_cert_path: Some("/does/not/exist/client.crt".to_string()),
            client_key_path: Some("/does/not/exist/client.key".to_string()),
            ..base_config()
        };
        let err = TlsNetworkStream::build_config(&config).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("/does/not/exist/client.crt"),
            "unexpected error: {message}"
        );
    }

    // --- H1: staged connect helpers preserve the failing stage ---

    #[test]
    fn prepare_reports_configuration_errors_before_network_io() {
        // Empty domain.
        let err = TlsNetworkStream::prepare(&TlsConfig::default())
            .err()
            .expect("empty domain must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        // Half-configured mTLS.
        let half = TlsConfig {
            client_cert_path: Some("/does/not/exist/client.crt".to_string()),
            ..fixture_config()
        };
        let err = TlsNetworkStream::prepare(&half)
            .err()
            .expect("half-configured mTLS must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        // Unreadable certificate/key files keep the filesystem error kind.
        let missing = TlsConfig {
            client_cert_path: Some("/does/not/exist/client.crt".to_string()),
            client_key_path: Some("/does/not/exist/client.key".to_string()),
            ..fixture_config()
        };
        let err = TlsNetworkStream::prepare(&missing)
            .err()
            .expect("missing certificate files must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn connect_to_closed_port_preserves_connection_refused_kind() {
        let addr = closed_port();
        let err = TlsNetworkStream::connect(addr, fixture_config())
            .await
            .err()
            .expect("connecting to a closed port must fail");
        assert_eq!(
            err.kind(),
            io::ErrorKind::ConnectionRefused,
            "TCP dial error kind must survive TlsNetworkStream::connect: {err}"
        );
    }

    #[tokio::test]
    async fn connect_validates_configuration_before_dialing() {
        // Empty domain + closed port: the configuration error is reported
        // (InvalidInput), not the TCP connection failure.
        let err = TlsNetworkStream::connect(closed_port(), TlsConfig::default())
            .await
            .err()
            .expect("empty domain must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn handshake_with_non_tls_server_fails() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("listener addr");
        let server = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            if let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.write_all(b"not a tls server\n").await;
                let _ = stream.shutdown().await;
            }
        });

        let prepared = TlsNetworkStream::prepare(&fixture_config()).expect("prepare config");
        let tcp = TcpStream::connect(addr).await.expect("tcp connect");
        let err = TlsNetworkStream::handshake(tcp, prepared)
            .await
            .err()
            .expect("handshake against a non-TLS peer must fail");
        let _ = server.await;
        assert_ne!(
            err.kind(),
            io::ErrorKind::ConnectionRefused,
            "a handshake failure must not look like a TCP dial failure: {err}"
        );
    }
}
