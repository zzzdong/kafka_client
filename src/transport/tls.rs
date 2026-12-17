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

impl TlsNetworkStream {
    /// Establish a TLS connection (TCP connection + TLS handshake).
    pub async fn connect(addr: SocketAddr, config: TlsConfig) -> io::Result<Self> {
        let tcp = TcpStream::connect(addr).await?;
        Self::from_stream(tcp, config).await
    }

    /// Perform the TLS handshake over an existing TCP stream.
    ///
    /// Splitting TCP connection and TLS handshake into two separate steps makes
    /// it easier for callers to distinguish between:
    /// - TCP-level failures (unreachable address, port not listening, etc.)
    /// - TLS-level failures (certificate errors, hostname mismatch, etc.)
    pub async fn from_stream(tcp: TcpStream, config: TlsConfig) -> io::Result<Self> {
        let domain = config.domain.clone();
        let tls_config = Self::build_config(&config)?;

        let connector = TlsConnector::from(tls_config);
        let server_name = ServerName::try_from(domain)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let tls_stream = connector.connect(server_name, tcp).await?;

        Ok(Self { inner: tls_stream })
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
}
