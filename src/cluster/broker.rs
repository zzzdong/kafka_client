//! Broker manager - connection pool for all cluster brokers
//!
//! Uses `ArcSwap` for `BrokerEntry.conn` to allow atomic connection hot-swap
//! without tearing down entries that concurrent tasks hold references to.

use arc_swap::ArcSwap;
use dashmap::DashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, warn};

use crate::connection::{Builder, ConnectionHandle};
use crate::error::{KafkaError, Result};
use crate::sasl::SaslCredentials;
use crate::transport::SecurityProtocol;
use kafka_client_protocol::MetadataResponseBroker;
use krb5_gss::KerberosCredentials;

/// Broker connection entry.
///
/// `conn` uses `ArcSwap` so that a corrupted connection handle can be
/// atomically replaced without breaking references held by callers that
/// already hold a clone of the handle.
struct BrokerEntry {
    addr: SocketAddr,
    conn: ArcSwap<ConnectionHandle>,
    healthy: AtomicBool,
}

impl BrokerEntry {
    fn new(addr: SocketAddr, conn: ConnectionHandle) -> Self {
        Self {
            addr,
            conn: ArcSwap::new(Arc::new(conn)),
            healthy: AtomicBool::new(true),
        }
    }

    fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    fn mark_unhealthy(&self) {
        self.healthy.store(false, Ordering::Relaxed);
    }

    fn mark_healthy(&self) {
        self.healthy.store(true, Ordering::Relaxed);
    }

    fn load_conn(&self) -> Arc<ConnectionHandle> {
        self.conn.load_full()
    }

    /// Atomically replace the connection handle and mark healthy.
    fn swap_conn(&self, new_conn: ConnectionHandle) {
        self.conn.store(Arc::new(new_conn));
        self.mark_healthy();
    }
}

/// Per-broker reconnect state used to (a) serialise connection attempts
/// (single-flight) and (b) back off after repeated failures.
///
/// Without this, every request that observes an unhealthy broker would start
/// its own connection attempt, so a broker outage produced a connection storm
/// and duplicate Kafka handshakes.
#[derive(Debug, Default)]
struct ReconnectBackoff {
    failures: u32,
    /// No reconnect attempt is made before this instant.
    next_attempt: Option<Instant>,
    /// Error returned to callers while the backoff window is active.
    last_error: Option<KafkaError>,
}

/// Base delay for reconnect backoff; doubled on every consecutive failure.
const RECONNECT_BASE_DELAY: Duration = Duration::from_millis(100);
/// Upper bound for reconnect backoff.
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(10);

/// Exponential backoff delay after `failures` consecutive connection failures.
fn reconnect_delay(failures: u32) -> Duration {
    let factor = 1u32
        .checked_shl(failures.saturating_sub(1).min(16))
        .unwrap_or(u32::MAX);
    RECONNECT_BASE_DELAY
        .saturating_mul(factor)
        .min(RECONNECT_MAX_DELAY)
}

/// Lock a `std::sync::Mutex`, recovering the data if a previous holder
/// panicked (poisoning must not make the broker pool unusable).
fn lock_unpoisoned<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Manage connections to all brokers in the cluster.
///
/// Each broker has a single [`ConnectionHandle`] stored behind an
/// [`ArcSwap`] so that:
/// - Callers can hold a clone of the handle without a lock.
/// - A corrupted handle can be atomically replaced.
/// - Multiple requests can be in-flight concurrently (handles are lock-free).
pub(crate) struct BrokerManager {
    bootstrap_servers: Vec<SocketAddr>,
    security_protocol: SecurityProtocol,
    client_id: String,
    client_name: String,
    client_version: String,
    sasl: Option<SaslCredentials>,
    kerberos: Option<KerberosCredentials>,
    kdc_host: Option<String>,
    kdc_port: u16,
    broker_hostname: Option<String>,
    request_timeout: Duration,
    /// Whether SASL credentials may be sent over a non-TLS connection.
    allow_plaintext_sasl: bool,
    brokers: DashMap<i32, BrokerEntry>,
    addr_to_node: DashMap<SocketAddr, i32>,
    /// Broker hostname as advertised in metadata, keyed by resolved socket
    /// address. Used to keep the hostname (Kerberos service principal, etc.)
    /// across reconnects — without it a reconnect would silently fall back to
    /// the IP address.
    addr_hostnames: DashMap<SocketAddr, String>,
    /// One async mutex per broker address: concurrent callers that need a new
    /// connection wait for the first attempt instead of dialing in parallel.
    connect_locks: DashMap<SocketAddr, Arc<tokio::sync::Mutex<()>>>,
    /// Per-broker reconnect backoff state.
    reconnect_backoff: DashMap<SocketAddr, Arc<std::sync::Mutex<ReconnectBackoff>>>,
    next_unknown_node_id: AtomicI32,
}

impl BrokerManager {
    pub(crate) fn new(
        bootstrap_servers: Vec<SocketAddr>,
        security_protocol: SecurityProtocol,
        client_id: String,
        client_name: String,
        client_version: String,
        sasl: Option<SaslCredentials>,
        kerberos: Option<KerberosCredentials>,
    ) -> Self {
        Self {
            bootstrap_servers,
            security_protocol,
            client_id,
            client_name,
            client_version,
            sasl,
            kerberos,
            kdc_host: None,
            kdc_port: 88,
            broker_hostname: None,
            request_timeout: Duration::from_secs(60),
            allow_plaintext_sasl: false,
            brokers: DashMap::new(),
            addr_to_node: DashMap::new(),
            addr_hostnames: DashMap::new(),
            connect_locks: DashMap::new(),
            reconnect_backoff: DashMap::new(),
            next_unknown_node_id: AtomicI32::new(i32::MIN),
        }
    }

    /// Set the KDC address (passed through to the internal `Builder`).
    pub(crate) fn with_kdc(mut self, host: Option<String>, port: u16) -> Self {
        self.kdc_host = host;
        self.kdc_port = port;
        self
    }

    /// Set the broker hostname (for the Kerberos service principal).
    pub(crate) fn with_broker_hostname(mut self, host: Option<String>) -> Self {
        self.broker_hostname = host;
        self
    }

    /// Set the per-request timeout for every broker connection.
    pub(crate) fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Allow SASL PLAIN over a non-TLS connection (explicit opt-in).
    pub(crate) fn with_allow_plaintext_sasl(mut self, allow: bool) -> Self {
        self.allow_plaintext_sasl = allow;
        self
    }

    async fn connect_to_broker(
        &self,
        addr: SocketAddr,
        broker_hostname: Option<&str>,
    ) -> Result<ConnectionHandle> {
        let mut builder = Builder::new(
            addr,
            self.security_protocol.clone(),
            self.client_name.clone(),
            self.client_version.clone(),
        )
        .with_client_id(self.client_id.clone())
        .with_kdc_optional(self.kdc_host.clone(), self.kdc_port)
        .with_request_timeout(self.request_timeout);

        if self.allow_plaintext_sasl {
            builder = builder.allow_plaintext_sasl();
        }

        if let Some(host) = broker_hostname {
            builder = builder.with_broker_hostname(host);
        }

        if let Some(ref sasl) = self.sasl {
            builder = builder.with_sasl(sasl.mechanism(), sasl.clone());
        }

        if let Some(ref krb) = self.kerberos {
            builder = builder.with_kerberos(krb.clone());
        }

        builder.build().await
    }

    /// Try to connect to a bootstrap broker.
    pub(crate) async fn bootstrap(&self) -> Result<SocketAddr> {
        let addrs: Vec<SocketAddr> = self.bootstrap_servers.clone();
        let mut errors: Vec<crate::error::BrokerConnError> = Vec::new();
        for addr in addrs {
            match self
                .connect_to_broker(addr, self.broker_hostname.as_deref())
                .await
            {
                Ok(conn) => {
                    let node_id = self.next_unknown_node_id.fetch_sub(1, Ordering::SeqCst);
                    let hostname = self
                        .broker_hostname
                        .clone()
                        .unwrap_or_else(|| addr.ip().to_string());
                    self.register_broker(node_id, addr, hostname, conn).await;
                    debug!("Connected to bootstrap broker {}", addr);
                    return Ok(addr);
                }
                Err(e) => {
                    warn!("Failed to connect to bootstrap broker {}: {}", addr, e);
                    errors.push(crate::error::BrokerConnError {
                        addr: addr.to_string(),
                        error: e,
                    });
                    continue;
                }
            }
        }
        Err(KafkaError::NoBootstrapBrokerAvailable(
            crate::error::BrokerConnErrors(errors),
        ))
    }

    /// Register a broker connection.
    async fn register_broker(
        &self,
        node_id: i32,
        addr: SocketAddr,
        hostname: String,
        conn: ConnectionHandle,
    ) {
        if let Some(old_node_id) = self.addr_to_node.get(&addr).map(|e| *e)
            && old_node_id != node_id
        {
            self.brokers.remove(&old_node_id);
        }
        self.addr_to_node.insert(addr, node_id);
        self.addr_hostnames.insert(addr, hostname);
        self.brokers.insert(node_id, BrokerEntry::new(addr, conn));
    }

    /// Get a connection handle for a broker by address.
    ///
    /// Returns a handle to a healthy connection. Unhealthy/missing entries
    /// trigger a reconnect which is:
    ///
    /// - **single-flight**: at most one connection attempt per address runs at
    ///   a time; concurrent callers await the same attempt and then reuse the
    ///   established connection;
    /// - **backed off**: after a failed attempt the address is not dialed again
    ///   for an exponentially increasing delay (100 ms → 10 s), and callers
    ///   receive the last error immediately instead of starting a connection
    ///   storm.
    pub(crate) async fn get_connection(&self, addr: SocketAddr) -> Result<ConnectionHandle> {
        // Fast path: an existing healthy connection, without taking any lock.
        if let Some(conn) = self.healthy_connection(addr) {
            return Ok(conn);
        }

        // Single-flight: wait for any in-progress attempt, then re-check. The
        // lock guard is held across the network handshake on purpose — it is
        // what makes the attempt single-flight.
        let lock = self.connect_lock(addr);
        let _guard = lock.lock().await;

        if let Some(conn) = self.healthy_connection(addr) {
            return Ok(conn);
        }

        if let Some(error) = self.backoff_error(addr) {
            return Err(error);
        }

        match self.establish_connection(addr).await {
            Ok(conn) => {
                self.record_connect_success(addr);
                Ok(conn)
            }
            Err(error) => {
                self.record_connect_failure(addr, error.clone());
                Err(error)
            }
        }
    }

    /// Return the current healthy connection for `addr`, if any.
    fn healthy_connection(&self, addr: SocketAddr) -> Option<ConnectionHandle> {
        let node_id = *self.addr_to_node.get(&addr)?;
        let entry = self.brokers.get(&node_id)?;
        if entry.is_healthy() {
            Some(entry.load_conn().as_ref().clone())
        } else {
            None
        }
    }

    /// Dial `addr` and install the resulting connection.
    ///
    /// Must only be called while holding the per-address connect lock.
    async fn establish_connection(&self, addr: SocketAddr) -> Result<ConnectionHandle> {
        let hostname = self
            .addr_hostnames
            .get(&addr)
            .map(|e| e.value().clone())
            .unwrap_or_else(|| addr.ip().to_string());

        let conn = self.connect_to_broker(addr, Some(&hostname)).await?;

        // Reuse the existing node id when one is already registered for this
        // address; otherwise allocate a provisional one (replaced when
        // metadata supplies the real node id).
        if let Some(node_id) = self.addr_to_node.get(&addr).map(|e| *e)
            && let Some(entry) = self.brokers.get(&node_id)
        {
            entry.swap_conn(conn);
            debug!("Reconnected broker {} at {}", node_id, addr);
            return Ok(entry.load_conn().as_ref().clone());
        }

        let node_id = self.next_unknown_node_id.fetch_sub(1, Ordering::SeqCst);
        self.register_broker(node_id, addr, hostname, conn).await;
        self.brokers
            .get(&node_id)
            .map(|e| e.load_conn().as_ref().clone())
            .ok_or_else(|| {
                KafkaError::InvalidConfiguration(
                    "Failed to register new broker connection".to_string(),
                )
            })
    }

    /// Per-address single-flight lock.
    fn connect_lock(&self, addr: SocketAddr) -> Arc<tokio::sync::Mutex<()>> {
        self.connect_locks
            .entry(addr)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn backoff_state(&self, addr: SocketAddr) -> Arc<std::sync::Mutex<ReconnectBackoff>> {
        self.reconnect_backoff
            .entry(addr)
            .or_insert_with(|| Arc::new(std::sync::Mutex::new(ReconnectBackoff::default())))
            .clone()
    }

    /// Return the last error if the reconnect backoff window is still active.
    fn backoff_error(&self, addr: SocketAddr) -> Option<KafkaError> {
        let state = self.backoff_state(addr);
        let guard = lock_unpoisoned(&state);
        match (guard.next_attempt, &guard.last_error) {
            (Some(next_attempt), Some(error)) if Instant::now() < next_attempt => {
                Some(error.clone())
            }
            _ => None,
        }
    }

    fn record_connect_success(&self, addr: SocketAddr) {
        self.reconnect_backoff.remove(&addr);
    }

    fn record_connect_failure(&self, addr: SocketAddr, error: KafkaError) {
        let state = self.backoff_state(addr);
        let mut guard = lock_unpoisoned(&state);
        guard.failures = guard.failures.saturating_add(1);
        let delay = reconnect_delay(guard.failures);
        guard.next_attempt = Some(Instant::now() + delay);
        guard.last_error = Some(error);
        debug!(
            "Reconnect to broker {} deferred for {:?} after {} failure(s)",
            addr, delay, guard.failures
        );
    }

    /// Get any healthy broker connection handle.
    pub(crate) fn get_any_healthy_broker(&self) -> Option<(SocketAddr, ConnectionHandle)> {
        self.brokers
            .iter()
            .find(|e| e.is_healthy())
            .map(|e| (e.addr, e.load_conn().as_ref().clone()))
    }

    /// Get all known broker addresses.
    pub(crate) fn all_broker_addresses(&self) -> Vec<SocketAddr> {
        self.brokers.iter().map(|e| e.addr).collect()
    }

    /// Refresh broker list from metadata response.
    pub(crate) async fn refresh_from_metadata(
        &self,
        brokers: Vec<MetadataResponseBroker>,
    ) -> Result<()> {
        let mut new_node_ids: HashSet<i32> = HashSet::with_capacity(brokers.len());
        let mut new_addrs: HashSet<SocketAddr> = HashSet::with_capacity(brokers.len());

        for broker in brokers {
            let addr = crate::cluster::address::resolve(&broker.host, broker.port).await?;
            let node_id = broker.node_id;
            new_node_ids.insert(node_id);
            new_addrs.insert(addr);

            // Remember the advertised hostname for reconnect purposes.
            self.addr_hostnames.insert(addr, broker.host.clone());

            // Reuse healthy connection if address unchanged
            if let Some(entry) = self.brokers.get(&node_id)
                && entry.addr == addr
                && entry.is_healthy()
            {
                continue;
            }

            // Try a new connection through the single-flight/backoff path.
            match self.get_connection(addr).await {
                Ok(conn) => {
                    // `get_connection` may have registered a provisional
                    // (negative) node id; replace it with the metadata node id.
                    self.register_broker(node_id, addr, broker.host.clone(), conn)
                        .await;
                    debug!("Registered/updated broker {} at {}", node_id, addr);
                }
                Err(e) => {
                    warn!("Could not connect to broker {} at {}: {}", node_id, addr, e);
                }
            }
        }

        // Prune brokers that disappeared from the metadata response. Keep
        // bootstrap entries (e.g. a load balancer that never appears as a
        // broker node) so the client can still reach the cluster through them.
        let stale: Vec<i32> = self
            .brokers
            .iter()
            .filter(|e| {
                !new_node_ids.contains(e.key())
                    && !self.bootstrap_servers.contains(&e.addr)
                    && !new_addrs.contains(&e.addr)
            })
            .map(|e| *e.key())
            .collect();
        for node_id in stale {
            debug!(
                "Removing broker {} (no longer present in metadata)",
                node_id
            );
            self.brokers.remove(&node_id);
            self.addr_to_node.retain(|_, v| *v != node_id);
        }
        // Drop hostname entries for addresses no longer in the cluster.
        let stale_addrs: Vec<SocketAddr> = self
            .addr_hostnames
            .iter()
            .filter(|e| !new_addrs.contains(e.key()) && !self.bootstrap_servers.contains(e.key()))
            .map(|e| *e.key())
            .collect();
        for addr in stale_addrs {
            self.addr_hostnames.remove(&addr);
        }
        Ok(())
    }

    /// Mark a broker as unhealthy.
    ///
    /// Does *not* remove the entry — callers that already hold a
    /// `ConnectionHandle` clone can still use it, but future
    /// [`get_connection`](Self::get_connection) calls will trigger a reconnect.
    pub(crate) fn mark_unhealthy(&self, addr: SocketAddr) {
        if let Some(node_id) = self.addr_to_node.get(&addr).map(|e| *e)
            && let Some(entry) = self.brokers.get(&node_id)
        {
            entry.mark_unhealthy();
            warn!("Marked broker {} at {} as unhealthy", node_id, addr);
        }
    }

    /// Force-close a corrupted connection by atomically replacing it.
    ///
    /// Creates a fresh connection and swaps it in. The old handle drops,
    /// which closes the channel to its reactor, causing the old reactor
    /// task to exit cleanly.
    pub(crate) async fn force_close_connection(&self, addr: SocketAddr) {
        let Some(node_id) = self.addr_to_node.get(&addr).map(|e| *e) else {
            return;
        };

        // Invalidate first, then reconnect through the shared single-flight +
        // backoff path so a protocol error cannot trigger a connection storm
        // across concurrent requests either.
        if let Some(entry) = self.brokers.get(&node_id) {
            entry.mark_unhealthy();
        }

        match self.get_connection(addr).await {
            Ok(_) => {
                warn!(
                    "Force-closed (and replaced) connection to broker {} at {}",
                    node_id, addr
                );
            }
            Err(e) => {
                warn!(
                    "Force-close for broker {} at {}: reconnect failed: {}",
                    node_id, addr, e
                );
            }
        }
    }

    /// Close all connections.
    pub(crate) async fn close(&self) -> Result<()> {
        let node_ids: Vec<i32> = self.brokers.iter().map(|e| *e.key()).collect();
        for node_id in node_ids {
            self.brokers.remove(&node_id);
            self.addr_to_node.retain(|_, v| *v != node_id);
        }
        self.addr_hostnames.clear();
        self.reconnect_backoff.clear();
        self.connect_locks.clear();
        // ConnectionHandle's Drop will close the channel to the reactor,
        // which causes the reactor to exit and clean up the TCP socket.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconnect_delay_grows_exponentially_and_caps() {
        assert_eq!(reconnect_delay(1), RECONNECT_BASE_DELAY);
        assert_eq!(reconnect_delay(2), RECONNECT_BASE_DELAY * 2);
        assert_eq!(reconnect_delay(3), RECONNECT_BASE_DELAY * 4);
        assert_eq!(reconnect_delay(4), RECONNECT_BASE_DELAY * 8);
        assert_eq!(reconnect_delay(100), RECONNECT_MAX_DELAY);
    }

    #[test]
    fn reconnect_delay_never_overflows_for_absurd_failure_counts() {
        assert_eq!(reconnect_delay(u32::MAX), RECONNECT_MAX_DELAY);
    }

    fn manager_for_tests() -> BrokerManager {
        BrokerManager::new(
            Vec::new(),
            SecurityProtocol::Plaintext,
            "test-client".to_string(),
            "kafka_client".to_string(),
            "0.0.0".to_string(),
            None,
            None,
        )
    }

    #[tokio::test]
    async fn reconnect_backoff_blocks_then_resets_on_success() {
        let manager = manager_for_tests();
        let addr: SocketAddr = "127.0.0.1:9092".parse().unwrap();
        assert!(manager.backoff_error(addr).is_none());

        manager.record_connect_failure(addr, KafkaError::ConnectionClosed);
        assert!(
            manager.backoff_error(addr).is_some(),
            "a failed attempt must gate the next one"
        );

        manager.record_connect_success(addr);
        assert!(
            manager.backoff_error(addr).is_none(),
            "success must clear the backoff state"
        );
    }

    #[test]
    fn poisoned_backoff_lock_is_recovered() {
        let mutex = std::sync::Mutex::new(7u32);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = mutex.lock().unwrap();
            panic!("poison the mutex");
        }));
        assert_eq!(*lock_unpoisoned(&mutex), 7);
    }

    /// Unwrap a `get_connection` result that is expected to fail, asserting
    /// that the failure is a connection-layer error (not a configuration or
    /// other unrelated error).
    fn expect_connection_error(result: Result<ConnectionHandle>, context: &str) -> KafkaError {
        match result {
            Ok(_) => panic!("{context}: expected a connection error, got a connection"),
            Err(error) => {
                assert!(
                    error.is_connection_error(),
                    "{context}: expected a connection-layer error, got {error:?}"
                );
                error
            }
        }
    }

    /// A TCP listener that accepts every connection and closes it immediately,
    /// counting how many dials reached the listener. The client's TCP connect
    /// succeeds and then the ApiVersions handshake hits EOF, which is a fast,
    /// deterministic connection failure for reconnect testing.
    ///
    /// The returned stop sender shuts the accept loop down; awaiting the join
    /// handle guarantees the listener socket and task are gone.
    async fn failing_listener() -> (
        SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind failing listener");
        let addr = listener.local_addr().expect("listener local addr");
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepts_task = Arc::clone(&accepts);
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _peer)) => {
                                accepts_task.fetch_add(1, Ordering::SeqCst);
                                // Closing immediately makes the handshake fail.
                                drop(stream);
                            }
                            Err(error) => {
                                eprintln!("failing_listener accept error: {error}");
                                break;
                            }
                        }
                    }
                }
            }
        });
        (addr, accepts, stop_tx, task)
    }

    /// Concurrent `get_connection` calls for an unreachable broker must be
    /// single-flight (one dial for the whole wave), share the failure, honour
    /// the reconnect backoff window (no dial on an immediate retry), and allow
    /// exactly one new dial once the backoff expires.
    #[tokio::test]
    async fn concurrent_reconnects_are_single_flight_and_backed_off() {
        const CONCURRENT: usize = 8;
        let (addr, accepts, stop_tx, listener_task) = failing_listener().await;
        let manager = Arc::new(manager_for_tests().with_request_timeout(Duration::from_secs(2)));

        // 1. A wave of simultaneous callers: exactly one dial, all observe the
        //    failure, none hangs.
        let barrier = Arc::new(tokio::sync::Barrier::new(CONCURRENT));
        let mut tasks = Vec::with_capacity(CONCURRENT);
        for _ in 0..CONCURRENT {
            let manager = Arc::clone(&manager);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                manager.get_connection(addr).await
            }));
        }
        for (index, task) in tasks.into_iter().enumerate() {
            let result = tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .expect("get_connection must not hang")
                .expect("get_connection task must not panic");
            expect_connection_error(result, &format!("concurrent caller {index}"));
        }
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "single-flight: {CONCURRENT} concurrent callers must share one dial, got {}",
            accepts.load(Ordering::SeqCst)
        );

        // 2. An immediate retry falls inside the backoff window: it must return
        //    an error without dialing again.
        let before = accepts.load(Ordering::SeqCst);
        let started = Instant::now();
        let error = expect_connection_error(
            manager.get_connection(addr).await,
            "retry inside the backoff window",
        );
        let elapsed = started.elapsed();
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            before,
            "backoff window must not dial again (retry took {elapsed:?}, error: {error:?})"
        );

        // 3. Once the window expires, a new dial is allowed. Poll until the
        //    listener records it instead of assuming a fixed sleep duration.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let error = expect_connection_error(
                manager.get_connection(addr).await,
                "retry after the backoff window",
            );
            if accepts.load(Ordering::SeqCst) > before {
                println!("  reconnect after backoff: error = {error:?}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "backoff did not expire within 3s: accepts still {before}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            before + 1,
            "exactly one new dial after the backoff window expired"
        );

        // 4. No connection storm: a second retry right after the new failure is
        //    backed off again (the failure count grew, so the window is now
        //    longer than the first one).
        let after = accepts.load(Ordering::SeqCst);
        let _ = expect_connection_error(
            manager.get_connection(addr).await,
            "retry inside the second backoff window",
        );
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            after,
            "the second consecutive failure must also gate the next dial"
        );

        // Stop the listener and make sure its task is gone before the test
        // ends, so no socket or task leaks.
        let _ = stop_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), listener_task)
            .await
            .expect("failing listener task must stop promptly")
            .expect("failing listener task must not panic");
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            after,
            "no dials may happen after the listener stopped"
        );
    }
}
