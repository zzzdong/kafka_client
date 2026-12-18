//! Docker Compose cluster lifecycle management
//!
//! Provides on-demand start/wait/cleanup of compose clusters.
//! If the environment variable for the cluster type is already set (managed by
//! `run-all-tests.sh`), compose operations are skipped and the running cluster
//! is used directly.
//!
//! # Core principles
//!
//! 1. Every call to `ensure()` re-resolves addresses from environment variables
//!    or defaults
//! 2. Global state serializes compose starts per cluster and still re-resolves
//!    addresses from the environment on every call (addresses are not cached)
//! 3. `bootstrap_addrs()` / `build_test_client()` in `common/mod.rs` are based
//!    entirely on environment variables
//! 4. Different cluster types (THREE_BROKER / SASL / TLS) are fully independent
//!    and do not interfere with each other
//!
//! # Usage
//!
//! ```ignore
//! use common::compose;
//!
//! // Declare the required cluster type (no-op when externally managed, otherwise auto-start)
//! compose::ensure(&compose::clusters::THREE_BROKER).await;
//!
//! // Then obtain a connection via common::build_test_client()
//! let client = common::build_test_client().await;
//! ```

use std::net::TcpStream;
use std::time::Duration;

// ============================================================================
// Cluster configuration
// ============================================================================

pub struct Cluster {
    /// Human-readable name (used in logs)
    pub name: &'static str,
    /// docker-compose file name
    pub compose_file: &'static str,
    /// Environment variable name (e.g. "KAFKA_BOOTSTRAP", "KAFKA_BOOTSTRAP_SASL")
    pub env_var: &'static str,
    /// Default bootstrap address (used when the environment variable is not set)
    pub default_bootstrap: &'static str,
    /// Default cluster size
    pub default_size: usize,
    /// List of container names
    pub containers: &'static [&'static str],
    /// Container-internal port (used for readiness probes)
    pub internal_port: u16,
    /// Host port (used for TCP connection probes)
    pub host_port: u16,
    /// Whether this is a secure cluster (TLS/SASL), which cannot be checked for
    /// readiness with a plaintext Metadata request
    pub is_secure: bool,
}

pub mod clusters {
    use super::Cluster;

    pub const THREE_BROKER: Cluster = Cluster {
        name: "3-broker",
        compose_file: "docker-compose.yml",
        env_var: "KAFKA_BOOTSTRAP",
        default_bootstrap: "127.0.0.1:29093,127.0.0.1:29095,127.0.0.1:29097",
        default_size: 3,
        containers: &["kafka-1", "kafka-2", "kafka-3"],
        internal_port: 9092,
        host_port: 29093,
        is_secure: false,
    };

    pub const SINGLE_NODE: Cluster = Cluster {
        name: "single-node",
        compose_file: "docker-compose.single.yml",
        env_var: "KAFKA_BOOTSTRAP",
        default_bootstrap: "127.0.0.1:29092",
        default_size: 1,
        containers: &["kafka-single"],
        internal_port: 9092,
        host_port: 29092,
        is_secure: false,
    };

    pub const SASL: Cluster = Cluster {
        name: "sasl",
        compose_file: "docker-compose.sasl.yml",
        env_var: "KAFKA_BOOTSTRAP_SASL",
        default_bootstrap: "127.0.0.1:9094",
        default_size: 1,
        containers: &["kafka-sasl-broker"],
        internal_port: 9094,
        host_port: 9094,
        is_secure: true,
    };

    pub const TLS: Cluster = Cluster {
        name: "tls",
        compose_file: "docker-compose.tls.yml",
        env_var: "KAFKA_BOOTSTRAP_TLS",
        default_bootstrap: "127.0.0.1:9093",
        default_size: 1,
        containers: &["kafka-tls-broker"],
        internal_port: 9093,
        host_port: 9093,
        is_secure: true,
    };

    pub const KERBEROS: Cluster = Cluster {
        name: "kerberos",
        compose_file: "docker-compose.kerberos.yml",
        env_var: "KAFKA_BOOTSTRAP_KERBEROS",
        default_bootstrap: "127.0.0.1:9096",
        default_size: 1,
        containers: &["kdc-kerberos", "kafka-kerberos-broker"],
        internal_port: 9096,
        host_port: 9096,
        is_secure: true,
    };

    pub const ACL: Cluster = Cluster {
        name: "acl",
        compose_file: "docker-compose.acl.yml",
        env_var: "KAFKA_BOOTSTRAP_ACL",
        default_bootstrap: "127.0.0.1:9098",
        default_size: 1,
        containers: &["kafka-acl-broker"],
        internal_port: 9098,
        host_port: 9098,
        is_secure: false,
    };

    pub const KERBEROS_MULTI: Cluster = Cluster {
        name: "kerberos-multi",
        compose_file: "docker-compose.kerberos-multi.yml",
        env_var: "KAFKA_BOOTSTRAP_KERBEROS_MULTI",
        default_bootstrap: "broker1.example.com:19096",
        default_size: 3,
        containers: &[
            "kdc-kerberos-multi",
            "kafka-kerberos-1",
            "kafka-kerberos-2",
            "kafka-kerberos-3",
        ],
        internal_port: 19096,
        host_port: 19096,
        is_secure: true,
    };
}

// ============================================================================
// Global state — serialize auto-start per cluster and remember what this
// process started (an externally managed cluster is never started/stopped).
// ============================================================================

static COMPOSE_START_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static STARTED_CLUSTERS: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
static OWNED_CLUSTERS: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());

#[allow(clippy::manual_contains)]
fn list_contains(list: &std::sync::Mutex<Vec<&'static str>>, name: &str) -> bool {
    list.lock()
        .expect("compose state mutex poisoned")
        .iter()
        .any(|n| *n == name)
}

// ============================================================================
// Public API
// ============================================================================

/// Ensure the given cluster is running.
///
/// - If the corresponding environment variable is set (managed by
///   `run-all-tests.sh`), return immediately
/// - Otherwise start docker-compose automatically and wait until ready
/// - Starts once per process per cluster (serialized so concurrent tests wait
///   until the cluster is actually ready)
pub async fn ensure(cluster: &Cluster) {
    // Environment variable set before this process started → externally
    // managed, skip completely. If *we* set it while starting this cluster,
    // wait for the in-flight start instead of returning too early.
    if is_externally_managed(cluster) && !list_contains(&OWNED_CLUSTERS, cluster.name) {
        return;
    }
    if list_contains(&STARTED_CLUSTERS, cluster.name) {
        return;
    }

    // Serialize auto-starts so a concurrent test blocks until the cluster is
    // actually ready instead of racing into a half-started broker.
    let _guard = COMPOSE_START_LOCK.lock().await;
    if list_contains(&STARTED_CLUSTERS, cluster.name) {
        return;
    }
    if !list_contains(&OWNED_CLUSTERS, cluster.name) {
        if is_externally_managed(cluster) {
            return;
        }
        // Set the environment variable before starting compose so concurrent
        // tests can resolve the right bootstrap addresses, and remember that
        // this process owns the cluster.
        OWNED_CLUSTERS
            .lock()
            .expect("compose state mutex poisoned")
            .push(cluster.name);
        unsafe {
            std::env::set_var(cluster.env_var, cluster.default_bootstrap);
            std::env::set_var("KAFKA_CLUSTER_SIZE", cluster.default_size.to_string());
        }
    }

    eprintln!(
        ">>> Starting compose cluster '{}' (file: {})...",
        cluster.name, cluster.compose_file
    );
    start_compose(cluster).await;
    wait_for_cluster(cluster).await;
    STARTED_CLUSTERS
        .lock()
        .expect("compose state mutex poisoned")
        .push(cluster.name);
}

/// Check whether the cluster is externally managed (environment variable is set)
pub fn is_externally_managed(cluster: &Cluster) -> bool {
    std::env::var(cluster.env_var).is_ok()
}

// ============================================================================
// Internal functions
// ============================================================================

/// Run docker-compose up -d
async fn start_compose(cluster: &Cluster) {
    let cli = detect_container_cli();
    let test_dir = compose_dir();

    let status = tokio::process::Command::new(&cli)
        .args([
            "compose",
            "-f",
            &format!("{}/{}", test_dir, cluster.compose_file),
            "up",
            "-d",
        ])
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit())
        .status()
        .await
        .unwrap_or_else(|e| panic!("Failed to execute '{} compose': {e}", cli));

    assert!(
        status.success(),
        "'{} compose up' failed for '{}'",
        cli,
        cluster.compose_file
    );
}

/// Get the absolute path of the tests/ directory
fn compose_dir() -> String {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir.join("tests").to_string_lossy().to_string()
}

/// Detect the container CLI
fn detect_container_cli() -> String {
    if let Ok(cli) = std::env::var("KAFKA_CLI") {
        return cli;
    }
    for cli in &["podman", "docker"] {
        if std::process::Command::new(cli)
            .arg("ps")
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
        {
            return cli.to_string();
        }
    }
    "docker".to_string()
}

/// Wait for the cluster to become ready.
///
/// 1. Wait for the TCP ports of all bootstrap addresses
/// 2. For non-secure clusters (PLAINTEXT): verify API readiness with a Kafka
///    Metadata request
/// 3. For secure clusters (TLS/SASL): after TCP is ready, additionally wait for
///    KRaft election to finish
async fn wait_for_cluster(cluster: &Cluster) {
    let addrs = resolve_bootstrap_addrs(cluster);
    let timeout = Duration::from_secs(90);
    let deadline = std::time::Instant::now() + timeout;

    eprintln!(
        "  Waiting for {} container(s) (timeout={:?})...",
        cluster.containers.len(),
        timeout
    );

    // Phase 1: TCP port check (applies to all cluster types)
    for addr in &addrs {
        let socket_addr: std::net::SocketAddr = addr
            .parse()
            .unwrap_or_else(|e| panic!("Invalid bootstrap address '{}': {}", addr, e));
        loop {
            if std::time::Instant::now() > deadline {
                panic!("Timeout waiting for cluster '{}' at {}", cluster.name, addr);
            }
            if TcpStream::connect_timeout(&socket_addr, Duration::from_secs(2)).is_ok() {
                eprintln!("  TCP port {} ready", socket_addr.port());
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    // Phase 2: Kafka API readiness check
    if cluster.is_secure {
        // Secure cluster (TLS/SASL): cannot connect in plaintext; wait and
        // continue optimistically
        tokio::time::sleep(Duration::from_secs(10)).await;
        eprintln!(
            "  Secure cluster '{}': TCP ready + 10s grace, continuing",
            cluster.name
        );
    } else {
        // Plaintext cluster: actually send a Metadata request to verify
        let mut attempt = 0;
        loop {
            attempt += 1;
            let client = kafka_client::Client::builder(addrs.clone())
                .with_client_id("compose-wait")
                .with_metadata_ttl(Duration::from_secs(5))
                .build()
                .await;
            if let Ok(c) = client {
                let meta_result = c.refresh_metadata().await;
                let _ = c.close().await;
                if meta_result.is_ok() {
                    eprintln!("  Kafka API ready after ~{}s", attempt);
                    return;
                }
            }
            if std::time::Instant::now() + Duration::from_secs(2) > deadline {
                panic!("Timeout waiting for Kafka API at {:?}", addrs);
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

/// Resolve bootstrap addresses from environment variables or defaults
fn resolve_bootstrap_addrs(cluster: &Cluster) -> Vec<String> {
    let bootstrap_str = std::env::var(cluster.env_var)
        .or_else(|_| std::env::var("KAFKA_BOOTSTRAP"))
        .unwrap_or_else(|_| cluster.default_bootstrap.to_string());
    bootstrap_str
        .split(',')
        .map(|s| s.trim().to_string())
        .collect()
}
