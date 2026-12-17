//! High-level GSS client facade and async context factory.

use crate::KerberosCredentials;
use crate::client::Krb5Client;
use crate::error::{KerberosError, Result};
use crate::kerberos::client::KerberosClient;
use crate::kerberos::transport::KdcTransport;

use super::context::{GssContext, NativeGssContext};

// ===========================================================================
// 工厂函数
// ===========================================================================

/// Asynchronously create a GSS context: first acquire a service ticket from the KDC via `transport`, then build a [`NativeGssContext`].
///
/// `service` is in `service/hostname` format, e.g. `kafka/broker.example.com`
/// or `host/server.example.com`. Any service that interoperates with the krb5 GSS mechanism can be used.
pub async fn acquire_gss_context(
    creds: &KerberosCredentials,
    transport: &dyn KdcTransport,
    service: &str,
) -> Result<Box<dyn GssContext>> {
    let client = KerberosClient::new(creds).map_err(|e| {
        KerberosError::InvalidCredential(format!("create KerberosClient failed: {e}"))
    })?;
    let ticket = client
        .acquire_service_ticket(transport, service)
        .await
        .map_err(|e| {
            KerberosError::Protocol(format!("acquire_service_ticket('{service}') failed: {e}"))
        })?;
    Ok(Box::new(NativeGssContext::from_acquired(ticket)))
}

// ===========================================================================
// GssClient — high-level facade: combines KDC ticket acquisition + GSS context for one-stop integration
// ===========================================================================

/// High-level GSS client: combines KDC ticket acquisition + GSS context, providing **one-stop GSSAPI integration**.
///
/// Given credentials + KDC transport, call [`GssClient::context_for`] to obtain a
/// [`NativeGssContext`] that has already acquired a ticket from the KDC. The caller then uses
/// the standard GSS loop (`GssContext::step`) to complete the handshake with the acceptor.
/// This decouples the GSS layer from the specific transport (Kafka SASL / LDAP / raw TCP):
///
/// ```no_run
/// # async fn run() -> krb5_gss::Result<()> {
/// use krb5_gss::{KerberosCredentials, GssClient, gss::GssContext};
/// let creds = KerberosCredentials::new("client@EXAMPLE.COM").with_keytab("/path/krb5.keytab");
/// let gss = GssClient::new(&creds, "kdc.example.com", 88)?;
/// let mut ctx = gss.context_for("kafka/broker.example.com").await?;
/// let mut out = ctx.step(None)?.unwrap();        // AP-REQ
/// // out = send_to_acceptor_and_recv(out);        // application-layer transport (SASL frames, etc.)
/// // while let Some(tok) = ctx.step(Some(&resp))? { out = tok; /* send again */ }
/// # let _ = out; Ok(())
/// # }
/// ```
pub struct GssClient {
    krb5: Krb5Client,
}

impl GssClient {
    /// Create with a custom KDC transport (does not require tokio).
    pub fn with_transport(
        creds: &KerberosCredentials,
        transport: Box<dyn KdcTransport>,
    ) -> Result<Self> {
        Ok(Self {
            krb5: Krb5Client::with_transport(creds, transport)?,
        })
    }

    /// Create with the built-in tokio TCP KDC transport.
    pub fn new(creds: &KerberosCredentials, kdc_host: &str, kdc_port: u16) -> Result<Self> {
        Ok(Self {
            krb5: Krb5Client::new(creds, kdc_host, kdc_port)?,
        })
    }

    /// Obtain a GSS context for the specified service (KDC ticket already acquired, ready for acceptor handshake).
    ///
    /// The returned [`NativeGssContext`] can be driven directly with [`GssContext::step`] for the handshake;
    /// after the handshake, use [`NativeGssContext::wrap`] / [`NativeGssContext::unwrap`] for per-message protection.
    pub async fn context_for(&self, service: &str) -> Result<NativeGssContext> {
        let ticket = self.krb5.acquire_service_ticket(service).await?;
        Ok(NativeGssContext::from_acquired(ticket))
    }
}
