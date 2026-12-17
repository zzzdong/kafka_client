//! Broker address resolution (D-06).
//!
//! All broker hostnames are resolved through this module so the cluster layer
//! has a single, non-blocking DNS path. `std::net::ToSocketAddrs` is
//! synchronous and can block a Tokio worker thread; `tokio::net::lookup_host`
//! runs on the runtime's blocking pool instead.
//!
//! DNS failures and "no address returned" are transport-layer errors
//! ([`KafkaError::Io`]): the configuration itself was well-formed, the
//! resolution step failed. Malformed input (non-u16 port, empty host) remains
//! a configuration error ([`KafkaError::InvalidConfiguration`]).
//!
//! [`resolve_host_port`] is the `host:port` parsing front end used by
//! bootstrap server configuration; it strips the textual address and then
//! goes through the same [`resolve`] path.

use std::io::ErrorKind;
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
    if port == 0 {
        return Err(KafkaError::InvalidConfiguration(format!(
            "invalid broker port 0 for host '{host}'"
        )));
    }

    // An empty (or whitespace-only) host must never reach `lookup_host`:
    // depending on the platform resolver it could be interpreted as a local
    // wildcard instead of being rejected.
    if host.trim().is_empty() {
        return Err(KafkaError::InvalidConfiguration(format!(
            "broker host must not be empty (port {port})"
        )));
    }

    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }

    let mut resolved = tokio::net::lookup_host((host, port)).await.map_err(|e| {
        // A failed lookup is a transient transport problem, not a configuration
        // error: normalize the platform-specific `Uncategorized`/`Other` kind to
        // `AddrNotAvailable` so the central retry policy treats it as retryable,
        // while keeping the original resolver error as the source.
        KafkaError::io_context(
            format!("failed to resolve address '{host}:{port}'"),
            std::io::Error::new(ErrorKind::AddrNotAvailable, e),
        )
    })?;
    resolved.next().ok_or_else(|| {
        KafkaError::io_message(
            ErrorKind::AddrNotAvailable,
            format!("no address resolved for broker '{host}:{port}'"),
        )
    })
}

/// Parse and resolve a `host:port` string.
///
/// Accepted forms are `host:port`, `ipv4:port` and `[ipv6]:port` (for
/// example `localhost:9092`, `127.0.0.1:9092` or `[::1]:9092`); surrounding
/// whitespace is ignored. The host is resolved asynchronously by [`resolve`],
/// so this is the single non-blocking path for both bootstrap servers and
/// coordinator addresses.
///
/// Malformed addresses are configuration errors
/// ([`KafkaError::InvalidConfiguration`]): a missing port, an empty host, an
/// unbracketed IPv6 literal, or a non-numeric / out-of-range port (including
/// port 0). DNS failures and "no address returned" are transport-layer
/// [`KafkaError::Io`] errors propagated from [`resolve`].
pub(crate) async fn resolve_host_port(input: &str) -> Result<SocketAddr> {
    let (host, port) = split_host_port(input)?;
    resolve(host, i32::from(port)).await
}

/// Split a `host:port` string into its host and validated port.
fn split_host_port(input: &str) -> Result<(&str, u16)> {
    let input = input.trim();
    let (host, port) = if let Some(rest) = input.strip_prefix('[') {
        let (host, rest) = rest.split_once(']').ok_or_else(|| {
            KafkaError::InvalidConfiguration(format!(
                "invalid address '{input}': unterminated IPv6 literal"
            ))
        })?;
        let port = rest.strip_prefix(':').ok_or_else(|| {
            KafkaError::InvalidConfiguration(format!(
                "invalid address '{input}': missing port (expected host:port)"
            ))
        })?;
        (host, port)
    } else {
        let (host, port) = input.rsplit_once(':').ok_or_else(|| {
            KafkaError::InvalidConfiguration(format!(
                "invalid address '{input}': missing port (expected host:port)"
            ))
        })?;
        if host.contains(':') {
            return Err(KafkaError::InvalidConfiguration(format!(
                "invalid address '{input}': too many ':' separators (IPv6 addresses must be bracketed like '[::1]:9092')"
            )));
        }
        (host, port)
    };

    let host = host.trim();
    if host.is_empty() {
        return Err(KafkaError::InvalidConfiguration(format!(
            "invalid address '{input}': host must not be empty"
        )));
    }
    let port = port.trim();
    if port.is_empty() {
        return Err(KafkaError::InvalidConfiguration(format!(
            "invalid address '{input}': missing port (expected host:port)"
        )));
    }
    let port = port.parse::<u16>().map_err(|_| {
        KafkaError::InvalidConfiguration(format!(
            "invalid address '{input}': invalid port '{port}' (must be 1-65535)"
        ))
    })?;
    if port == 0 {
        return Err(KafkaError::InvalidConfiguration(format!(
            "invalid address '{input}': invalid port 0 (must be 1-65535)"
        )));
    }
    Ok((host, port))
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
        for port in [0, 70000] {
            let err = resolve("127.0.0.1", port).await.unwrap_err();
            assert!(matches!(err, KafkaError::InvalidConfiguration(_)));
            assert!(err.to_string().contains("port"), "unexpected error: {err}");
        }
    }

    #[tokio::test]
    async fn empty_host_is_rejected_before_resolution() {
        for host in ["", "   "] {
            let err = resolve(host, 9092).await.unwrap_err();
            assert!(
                matches!(err, KafkaError::InvalidConfiguration(_)),
                "unexpected error for {host:?}: {err:?}"
            );
            assert!(err.to_string().contains("host"), "unexpected error: {err}");
        }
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
            matches!(err, KafkaError::Io { .. }),
            "unexpected error: {err:?}"
        );
        assert_eq!(err.layer(), crate::error::ErrorLayer::Transport);
        assert!(
            err.to_string()
                .contains("failed to resolve address 'host.invalid:9092'"),
            "unexpected error: {err}"
        );
        // Resolver failures are transient transport conditions: the normalized
        // kind is retryable and the original resolver error remains the source.
        assert!(
            matches!(
                &err,
                KafkaError::Io {
                    kind: ErrorKind::AddrNotAvailable,
                    source: Some(_),
                    ..
                }
            ),
            "unexpected error: {err:?}"
        );
        assert!(
            err.is_retryable(),
            "DNS lookup failures should be retryable"
        );
    }

    #[tokio::test]
    async fn resolve_host_port_parses_ipv4_and_ipv6_literals() {
        assert_eq!(
            resolve_host_port("127.0.0.1:9092").await.unwrap(),
            "127.0.0.1:9092".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            resolve_host_port("[::1]:9092").await.unwrap(),
            "[::1]:9092".parse::<SocketAddr>().unwrap()
        );
        // Surrounding whitespace is tolerated (configuration files and
        // comma-separated bootstrap lists often carry it).
        assert_eq!(
            resolve_host_port("  127.0.0.1:9092  ").await.unwrap(),
            "127.0.0.1:9092".parse::<SocketAddr>().unwrap()
        );
    }

    #[tokio::test]
    async fn resolve_host_port_resolves_hostnames_asynchronously() {
        let addr = resolve_host_port("localhost:9092").await.unwrap();
        assert!(addr.ip().is_loopback(), "unexpected address: {addr}");
        assert_eq!(addr.port(), 9092);
    }

    #[tokio::test]
    async fn resolve_host_port_rejects_missing_port() {
        for input in ["127.0.0.1", "localhost", "localhost:", "[::1]", "[::1]9092"] {
            let err = resolve_host_port(input).await.unwrap_err();
            assert!(
                matches!(err, KafkaError::InvalidConfiguration(_)),
                "unexpected error for {input:?}: {err:?}"
            );
            assert!(
                err.to_string().contains("port"),
                "unexpected error for {input:?}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn resolve_host_port_rejects_invalid_ports() {
        for input in [
            "127.0.0.1:not-a-port",
            "127.0.0.1:70000",
            "127.0.0.1:-1",
            "127.0.0.1:0",
            "[::1]:70000",
        ] {
            let err = resolve_host_port(input).await.unwrap_err();
            assert!(
                matches!(err, KafkaError::InvalidConfiguration(_)),
                "unexpected error for {input:?}: {err:?}"
            );
            assert!(
                err.to_string().contains("port"),
                "unexpected error for {input:?}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn resolve_host_port_rejects_empty_hosts() {
        for input in ["", "   ", ":9092", "[ ]:9092", "[]:9092"] {
            let err = resolve_host_port(input).await.unwrap_err();
            assert!(
                matches!(err, KafkaError::InvalidConfiguration(_)),
                "unexpected error for {input:?}: {err:?}"
            );
            assert!(
                err.to_string().contains("host") || err.to_string().contains("port"),
                "unexpected error for {input:?}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn resolve_host_port_rejects_unbracketed_ipv6() {
        for input in ["::1:9092", "2001:db8::1:9092", "127.0.0.1:9092:80"] {
            let err = resolve_host_port(input).await.unwrap_err();
            assert!(
                matches!(err, KafkaError::InvalidConfiguration(_)),
                "unexpected error for {input:?}: {err:?}"
            );
            assert!(
                err.to_string().contains("bracketed"),
                "unexpected error for {input:?}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn resolve_host_port_keeps_dns_failures_as_transport_errors() {
        // `.invalid` is reserved by RFC 2606 and must never resolve.
        let err = resolve_host_port("host.invalid:9092").await.unwrap_err();
        assert!(
            matches!(err, KafkaError::Io { .. }),
            "unexpected error: {err:?}"
        );
        assert_eq!(err.layer(), crate::error::ErrorLayer::Transport);
        assert!(
            err.to_string().contains("host.invalid:9092"),
            "unexpected error: {err}"
        );
    }
}
