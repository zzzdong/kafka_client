//! Broker address resolution (D-06).
//!
//! All broker hostnames are resolved through this module so the cluster layer
//! has a single, non-blocking DNS path. `std::net::ToSocketAddrs` is
//! synchronous and can block a Tokio worker thread; `tokio::net::lookup_host`
//! runs on the runtime's blocking pool instead.

use std::net::{IpAddr, SocketAddr};

use crate::error::{KafkaError, Result};

/// Resolve `host:port` to a socket address.
///
/// Literal IP addresses are accepted without a DNS lookup (and without the
/// hostname/port parsing ambiguity of `lookup_host`). Everything else is
/// resolved asynchronously.
pub(crate) async fn resolve(host: &str, port: i32) -> Result<SocketAddr> {
    let port = u16::try_from(port).map_err(|_| {
        KafkaError::InvalidConfiguration(format!("invalid broker port {port} for host '{host}'"))
    })?;

    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }

    let mut resolved = tokio::net::lookup_host((host, port)).await.map_err(|e| {
        KafkaError::InvalidConfiguration(format!(
            "failed to resolve broker address '{host}:{port}': {e}"
        ))
    })?;
    resolved.next().ok_or_else(|| {
        KafkaError::InvalidConfiguration(format!("no address resolved for broker '{host}:{port}'"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn literal_ipv4_is_returned_without_dns() {
        let addr = resolve("127.0.0.1", 9092).await.unwrap();
        assert_eq!(addr, "127.0.0.1:9092".parse().unwrap());
    }

    #[tokio::test]
    async fn invalid_port_is_rejected() {
        let err = resolve("127.0.0.1", 70000).await.unwrap_err();
        assert!(err.to_string().contains("port"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn localhost_resolves_to_a_loopback_address() {
        // `localhost` must exist on every platform this crate supports. The
        // exact IPv4/IPv6 choice depends on the OS resolver, so only assert
        // loopback + port.
        let addr = resolve("localhost", 9092).await.unwrap();
        assert!(addr.ip().is_loopback(), "unexpected address: {addr}");
        assert_eq!(addr.port(), 9092);
    }

    #[tokio::test]
    async fn unresolvable_host_returns_an_error() {
        // `.invalid` is reserved by RFC 2606 and must never resolve.
        let err = resolve("host.invalid", 9092).await.unwrap_err();
        assert!(
            matches!(err, KafkaError::InvalidConfiguration(_)),
            "unexpected error: {err:?}"
        );
    }
}
