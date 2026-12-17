use std::io;
use std::net::SocketAddr;
use tokio::io::{AsyncRead, AsyncWrite};

pub(crate) mod channel_binding;
pub mod tcp;
pub mod tls;

pub use tcp::TcpNetworkStream;
pub use tls::{PreparedTlsConfig, TlsConfig, TlsNetworkStream};

/// Abstract network stream trait.
///
/// Unifies TCP and TLS connections so that upper layers do not need to know
/// whether the underlying transport is encrypted.
pub trait NetworkStream: AsyncRead + AsyncWrite + Send + Sync + Unpin {
    /// Return the remote peer address.
    fn peer_addr(&self) -> io::Result<SocketAddr>;

    /// Return the local address.
    fn local_addr(&self) -> io::Result<SocketAddr>;

    /// Return `true` if the stream is encrypted with TLS.
    fn is_secure(&self) -> bool;

    /// RFC 5929 `tls-server-end-point` channel binding data for the peer's
    /// certificate, or `None` when the transport is not TLS or the peer did
    /// not present a certificate.
    ///
    /// Used by SCRAM `-PLUS` mechanisms. The default implementation returns
    /// `None`, which is correct for plain TCP streams.
    fn tls_server_end_point(&self) -> Option<Vec<u8>> {
        None
    }
}

/// Security protocol type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecurityProtocol {
    /// Plaintext TCP.
    Plaintext,
    /// TLS/SSL.
    Ssl(TlsConfig),
    /// SASL over plaintext (requires SASL authentication).
    SaslPlaintext,
    /// SASL over TLS.
    SaslSsl(TlsConfig),
}

impl SecurityProtocol {
    pub fn uses_tls(&self) -> bool {
        matches!(
            self,
            SecurityProtocol::Ssl(_) | SecurityProtocol::SaslSsl(_)
        )
    }

    pub fn uses_sasl(&self) -> bool {
        matches!(
            self,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl(_)
        )
    }

    /// The TLS configuration for TLS-capable protocols, if any.
    pub fn tls_config(&self) -> Option<&TlsConfig> {
        match self {
            SecurityProtocol::Ssl(config) | SecurityProtocol::SaslSsl(config) => Some(config),
            SecurityProtocol::Plaintext | SecurityProtocol::SaslPlaintext => None,
        }
    }
}

/// Transport layer connector.
pub struct TransportConnector;

impl TransportConnector {
    /// Establish a network connection with the given security protocol.
    ///
    /// Returns the raw [`io::Error`] from the failing stage; TCP dial failures
    /// and TLS handshake failures are not distinguished here. Use the staged
    /// helpers ([`Self::connect_tcp`] / [`TlsNetworkStream::prepare`] /
    /// [`TlsNetworkStream::handshake`]) or the connection
    /// [`Builder`](crate::connection::Builder) when the error layer matters.
    pub async fn connect(
        addr: SocketAddr,
        protocol: &SecurityProtocol,
    ) -> io::Result<Box<dyn NetworkStream>> {
        match protocol {
            SecurityProtocol::Plaintext | SecurityProtocol::SaslPlaintext => {
                let stream = Self::connect_tcp(addr).await?;
                Ok(Box::new(stream) as Box<dyn NetworkStream>)
            }
            SecurityProtocol::Ssl(config) | SecurityProtocol::SaslSsl(config) => {
                let tcp = Self::connect_tcp(addr).await?;
                let stream = Self::connect_tls(tcp, config).await?;
                Ok(Box::new(stream) as Box<dyn NetworkStream>)
            }
        }
    }

    /// Stage 1: establish a plain TCP connection.
    ///
    /// The returned [`io::Error`] is a TCP-level failure (for example
    /// `ConnectionRefused` or `TimedOut`) and can be mapped to
    /// [`KafkaError::Io`](crate::error::KafkaError::Io) by the caller.
    pub async fn connect_tcp(addr: SocketAddr) -> io::Result<TcpNetworkStream> {
        TcpNetworkStream::connect(addr).await
    }

    /// Stage 2: perform the TLS handshake over an established TCP stream.
    ///
    /// The configuration is validated and prepared first; any error returned
    /// here is a TLS configuration/certificate/handshake failure and can be
    /// mapped to [`KafkaError::TlsError`](crate::error::KafkaError::TlsError).
    pub async fn connect_tls(
        tcp: TcpNetworkStream,
        config: &TlsConfig,
    ) -> io::Result<TlsNetworkStream> {
        let prepared = TlsNetworkStream::prepare(config)?;
        TlsNetworkStream::handshake(tcp.into_inner(), prepared).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture_tls_config() -> TlsConfig {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/tls");
        TlsConfig {
            domain: "localhost".to_string(),
            ca_cert_path: Some(format!("{dir}/ca-cert.pem")),
            ..Default::default()
        }
    }

    fn closed_port() -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        drop(listener);
        addr
    }

    #[test]
    fn security_protocol_flags() {
        assert!(!SecurityProtocol::Plaintext.uses_tls());
        assert!(!SecurityProtocol::Plaintext.uses_sasl());
        assert!(SecurityProtocol::SaslPlaintext.uses_sasl());
        assert!(!SecurityProtocol::SaslPlaintext.uses_tls());

        let tls = SecurityProtocol::Ssl(TlsConfig::default());
        assert!(tls.uses_tls());
        assert!(!tls.uses_sasl());

        let sasl_tls = SecurityProtocol::SaslSsl(TlsConfig::default());
        assert!(sasl_tls.uses_tls());
        assert!(sasl_tls.uses_sasl());
    }

    #[test]
    fn tls_config_default_has_no_custom_paths() {
        let config = TlsConfig::default();
        assert!(config.domain.is_empty());
        assert!(config.ca_cert_path.is_none());
        assert!(config.client_cert_path.is_none());
        assert!(config.client_key_path.is_none());
    }

    // --- H1: TransportConnector keeps the failing stage's io::Error ---

    #[tokio::test]
    async fn connector_connect_to_closed_port_preserves_connection_refused() {
        let addr = closed_port();
        for protocol in [
            SecurityProtocol::Plaintext,
            SecurityProtocol::Ssl(fixture_tls_config()),
            SecurityProtocol::SaslSsl(fixture_tls_config()),
        ] {
            let err = TransportConnector::connect(addr, &protocol)
                .await
                .err()
                .expect("connecting to a closed port must fail");
            assert_eq!(
                err.kind(),
                io::ErrorKind::ConnectionRefused,
                "{protocol:?}: TCP dial failure must keep its io::ErrorKind: {err}"
            );
            let err = TransportConnector::connect_tcp(addr)
                .await
                .err()
                .expect("TCP stage must fail");
            assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
        }
    }

    #[tokio::test]
    async fn connector_connect_tls_handshake_failure_is_not_a_dial_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("listener addr");
        let server = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });
        let tcp = TransportConnector::connect_tcp(addr)
            .await
            .expect("TCP connect must succeed");
        let err = TransportConnector::connect_tls(tcp, &fixture_tls_config())
            .await
            .err()
            .expect("handshake must fail");
        server.await.expect("accept task");
        assert_ne!(
            err.kind(),
            io::ErrorKind::ConnectionRefused,
            "a TLS handshake failure must not be reported as a TCP dial failure: {err}"
        );
    }
}
