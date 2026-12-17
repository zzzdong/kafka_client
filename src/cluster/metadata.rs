//! Metadata cache - cluster topology information

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, warn};

use kafka_client_protocol::{MetadataResponse, MetadataResponseBroker, MetadataResponseTopic};

/// Metadata cache with TTL-based expiry and O(1) partition leader lookup.
///
/// Uses `RwLock` for concurrent reads and a separate `Mutex` to serialise
/// refresh operations so that multiple callers don't trigger redundant
/// Metadata RPCs.
pub struct MetadataCache {
    inner: RwLock<CachedMetadata>,
    ttl: Duration,
    /// Lock to prevent concurrent refresh operations
    refresh_lock: Mutex<()>,
}

#[derive(Debug, Clone)]
struct CachedMetadata {
    fetched_at: Option<Instant>,
    cluster_id: Option<String>,
    controller_id: Option<i32>,
    brokers: HashMap<i32, MetadataResponseBroker>,
    topics: HashMap<String, MetadataResponseTopic>,
    topic_ids: HashMap<uuid::Uuid, String>, // topic_id → topic_name
    /// Resolved broker socket address (canonical `SocketAddr` display form) →
    /// node id. Keyed by the resolved socket so callers holding a `SocketAddr`
    /// (for example from `get_broker_address` or `get_partition_leader`) can
    /// map it back to a broker id even when the broker advertises a hostname.
    broker_addresses: HashMap<String, i32>,
    broker_sockets: HashMap<i32, SocketAddr>,
    /// (topic_name, partition_index) → leader SocketAddr — O(1) lookup
    partition_leader_sockets: HashMap<(String, i32), SocketAddr>,
}

/// Pre-resolved broker address info (DNS resolved outside the write lock).
struct ResolvedBroker {
    node_id: i32,
    broker: MetadataResponseBroker,
    socket: Option<SocketAddr>,
}

impl CachedMetadata {
    fn new() -> Self {
        Self {
            fetched_at: None,
            cluster_id: None,
            controller_id: None,
            brokers: HashMap::new(),
            topics: HashMap::new(),
            topic_ids: HashMap::new(),
            broker_addresses: HashMap::new(),
            broker_sockets: HashMap::new(),
            partition_leader_sockets: HashMap::new(),
        }
    }

    /// Pre-resolve broker addresses (DNS outside any lock).
    /// Takes a reference so the caller can still use `response` afterwards.
    async fn resolve_brokers(brokers: &[MetadataResponseBroker]) -> Vec<ResolvedBroker> {
        let mut resolved = Vec::with_capacity(brokers.len());
        for broker in brokers {
            let socket = match crate::cluster::address::resolve(&broker.host, broker.port).await {
                Ok(socket) => Some(socket),
                Err(error) => {
                    warn!(
                        "Failed to resolve broker {} ({}:{}): {}",
                        broker.node_id, broker.host, broker.port, error
                    );
                    None
                }
            };
            resolved.push(ResolvedBroker {
                node_id: broker.node_id,
                broker: broker.clone(),
                socket,
            });
        }
        resolved
    }

    fn update(&mut self, response: &MetadataResponse, resolved: &[ResolvedBroker]) {
        self.fetched_at = Some(Instant::now());
        self.cluster_id = response.cluster_id.clone();
        self.controller_id = Some(response.controller_id);

        // --- Brokers (DNS already resolved) ---
        let new_brokers: HashMap<i32, MetadataResponseBroker> = resolved
            .iter()
            .map(|r| (r.node_id, r.broker.clone()))
            .collect();
        let new_broker_sockets: HashMap<i32, SocketAddr> = resolved
            .iter()
            .filter_map(|r| r.socket.map(|s| (r.node_id, s)))
            .collect();
        let new_broker_addresses: HashMap<String, i32> = resolved
            .iter()
            .filter_map(|r| r.socket.map(|socket| (socket.to_string(), r.node_id)))
            .collect();

        self.brokers = new_brokers;
        self.broker_sockets = new_broker_sockets;
        self.broker_addresses = new_broker_addresses;

        // --- Topics & partition leader index ---
        let mut new_topics = HashMap::with_capacity(response.topics.len());
        let mut new_topic_ids = HashMap::new();
        let mut new_partition_leader_sockets = HashMap::new();

        for topic in &response.topics {
            let topic_id = topic.topic_id;
            if let Some(ref name) = topic.name {
                // Build O(1) partition → leader index
                for p in &topic.partitions {
                    if let Some(&socket) = self.broker_sockets.get(&p.leader_id) {
                        new_partition_leader_sockets
                            .insert((name.clone(), p.partition_index), socket);
                    }
                }
                new_topics.insert(name.clone(), topic.clone());
            }
            if !topic_id.is_nil() {
                // A topic ID may legitimately appear without a name (for
                // example an unknown topic queried by ID). Do not map it to an
                // empty string: `get_topic_name_by_id` must report "unknown"
                // (`None`) instead of handing callers an empty topic name.
                match &topic.name {
                    Some(name) if !name.is_empty() => {
                        new_topic_ids.insert(topic_id, name.clone());
                    }
                    _ => {
                        debug!(
                            "Metadata response carried topic id {} without a name; \
                             skipping topic-name mapping",
                            topic_id
                        );
                    }
                }
            }
        }

        self.topics = new_topics;
        self.topic_ids = new_topic_ids;
        self.partition_leader_sockets = new_partition_leader_sockets;

        debug!(
            "Metadata cache updated: {} brokers, {} topics",
            self.brokers.len(),
            self.topics.len()
        );
    }

    fn is_expired(&self, ttl: Duration) -> bool {
        match self.fetched_at {
            None => true,
            Some(fetched_at) => fetched_at.elapsed() > ttl,
        }
    }

    // ------------------------------------------------------------------
    // O(1) partition leader lookup via pre-built index
    // ------------------------------------------------------------------

    fn get_partition_leader(&self, topic: &str, partition: i32) -> Option<SocketAddr> {
        self.partition_leader_sockets
            .get(&(topic.to_string(), partition))
            .copied()
    }

    fn get_broker_address(&self, node_id: i32) -> Option<SocketAddr> {
        self.broker_sockets.get(&node_id).copied()
    }

    fn get_partition_count(&self, topic: &str) -> Option<usize> {
        let topic = self.topics.get(topic)?;
        Some(topic.partitions.len())
    }

    fn get_partitions(&self, topic: &str) -> Option<Vec<i32>> {
        let topic = self.topics.get(topic)?;
        Some(topic.partitions.iter().map(|p| p.partition_index).collect())
    }
}

impl MetadataCache {
    pub(crate) fn new(ttl: Duration) -> Self {
        Self {
            inner: RwLock::new(CachedMetadata::new()),
            ttl,
            refresh_lock: Mutex::new(()),
        }
    }

    /// Replace the cached metadata atomically.
    ///
    /// DNS resolution for broker addresses is performed **before** acquiring
    /// the write lock, so readers are never blocked by network I/O.
    pub(crate) async fn update(&self, response: MetadataResponse) {
        let resolved = CachedMetadata::resolve_brokers(&response.brokers).await;
        let mut inner = self.inner.write().await;
        inner.update(&response, &resolved);
    }

    pub(crate) async fn is_expired(&self) -> bool {
        let inner = self.inner.read().await;
        inner.is_expired(self.ttl)
    }

    /// Acquire refresh lock to prevent concurrent refresh operations
    pub(crate) async fn acquire_refresh_lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.refresh_lock.lock().await
    }

    // ================================================================
    // Public query methods
    // ================================================================

    pub async fn get_partition_leader(&self, topic: &str, partition: i32) -> Option<SocketAddr> {
        let inner = self.inner.read().await;
        inner.get_partition_leader(topic, partition)
    }

    pub async fn get_partition_count(&self, topic: &str) -> Option<usize> {
        let inner = self.inner.read().await;
        inner.get_partition_count(topic)
    }

    pub async fn get_partitions(&self, topic: &str) -> Option<Vec<i32>> {
        let inner = self.inner.read().await;
        inner.get_partitions(topic)
    }

    pub async fn get_broker(&self, node_id: i32) -> Option<MetadataResponseBroker> {
        let inner = self.inner.read().await;
        inner.brokers.get(&node_id).cloned()
    }

    pub async fn get_broker_address(&self, node_id: i32) -> Option<SocketAddr> {
        let inner = self.inner.read().await;
        inner.get_broker_address(node_id)
    }

    pub async fn get_topic(&self, name: &str) -> Option<MetadataResponseTopic> {
        let inner = self.inner.read().await;
        inner.topics.get(name).cloned()
    }

    pub async fn get_topic_name_by_id(&self, topic_id: uuid::Uuid) -> Option<String> {
        let inner = self.inner.read().await;
        inner.topic_ids.get(&topic_id).cloned()
    }

    pub async fn get_all_brokers(&self) -> Vec<MetadataResponseBroker> {
        let inner = self.inner.read().await;
        inner.brokers.values().cloned().collect()
    }

    pub async fn get_all_topics(&self) -> Vec<MetadataResponseTopic> {
        let inner = self.inner.read().await;
        inner.topics.values().cloned().collect()
    }

    pub async fn get_broker_by_address(&self, addr: &SocketAddr) -> Option<i32> {
        let inner = self.inner.read().await;
        inner.broker_addresses.get(&addr.to_string()).copied()
    }

    pub async fn get_cluster_id(&self) -> Option<String> {
        let inner = self.inner.read().await;
        inner.cluster_id.clone()
    }

    pub async fn get_controller_id(&self) -> Option<i32> {
        let inner = self.inner.read().await;
        inner.controller_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn topic_with_id(topic_id: Uuid, name: Option<&str>) -> MetadataResponseTopic {
        MetadataResponseTopic {
            name: name.map(str::to_string),
            topic_id,
            ..Default::default()
        }
    }

    async fn cache_with_topics(topics: Vec<MetadataResponseTopic>) -> MetadataCache {
        let cache = MetadataCache::new(Duration::from_secs(300));
        cache
            .update(MetadataResponse {
                topics,
                ..Default::default()
            })
            .await;
        cache
    }

    #[tokio::test]
    async fn topic_id_without_name_is_not_mapped_to_an_empty_string() {
        let id = Uuid::from_u128(7);
        let cache = cache_with_topics(vec![topic_with_id(id, None)]).await;
        assert_eq!(
            cache.get_topic_name_by_id(id).await,
            None,
            "a name-less topic id must report as unknown, not as an empty name"
        );
    }

    #[tokio::test]
    async fn topic_id_with_name_is_mapped() {
        let id = Uuid::from_u128(8);
        let cache = cache_with_topics(vec![topic_with_id(id, Some("orders"))]).await;
        assert_eq!(
            cache.get_topic_name_by_id(id).await.as_deref(),
            Some("orders")
        );
    }

    #[tokio::test]
    async fn new_cache_is_expired_until_first_update() {
        let cache = MetadataCache::new(Duration::from_secs(300));
        assert!(cache.is_expired().await);
        cache.update(MetadataResponse::default()).await;
        assert!(!cache.is_expired().await);
    }

    /// A broker that advertises a hostname is indexed under its resolved
    /// socket address, so `get_broker_by_address` can map back a `SocketAddr`
    /// obtained from the metadata cache.
    #[tokio::test]
    async fn broker_is_findable_by_resolved_socket_address() {
        let cache = MetadataCache::new(Duration::from_secs(300));
        cache
            .update(MetadataResponse {
                brokers: vec![MetadataResponseBroker {
                    node_id: 1,
                    host: "localhost".to_string(),
                    port: 9092,
                    ..Default::default()
                }],
                ..Default::default()
            })
            .await;

        let addr = cache
            .get_broker_address(1)
            .await
            .expect("localhost should resolve to a socket address");
        assert_eq!(
            cache.get_broker_by_address(&addr).await,
            Some(1),
            "resolved broker address must map back to the node id"
        );
    }
}
