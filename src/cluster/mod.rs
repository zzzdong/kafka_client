//! Cluster layer - broker management and metadata caching

mod address;
mod broker;
mod coordinator;
mod metadata;

pub(crate) use address::{resolve, resolve_host_port};
pub(crate) use broker::BrokerManager;
pub(crate) use coordinator::{CoordinatorKind, CoordinatorLookup, find_coordinator};
pub use metadata::MetadataCache;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

use crate::error::{KafkaError, KafkaErrorCode, Result};
use crate::sasl::SaslCredentials;
use crate::transport::SecurityProtocol;
use kafka_client_protocol::{self as protocol, Request, Response};
use krb5_gss::KerberosCredentials;

/// Cluster connection configuration (crate-internal)
#[derive(Debug, Clone)]
pub(crate) struct ClusterConfig {
    pub bootstrap_servers: Vec<SocketAddr>,
    pub security_protocol: SecurityProtocol,
    pub client_id: String,
    pub metadata_ttl: Duration,
    /// SASL authentication credentials (None = no authentication)
    pub sasl: Option<SaslCredentials>,
    /// SASL/GSSAPI (Kerberos) credentials.
    pub kerberos: Option<KerberosCredentials>,
    /// KDC address: host. Falls back to the realm domain or `localhost` when
    /// `None`.
    pub kdc_host: Option<String>,
    /// KDC port.
    pub kdc_port: u16,
    /// Broker hostname (for the Kerberos service principal).
    pub broker_hostname: Option<String>,
    /// Per-request timeout (see `ClientConfig::request_timeout`).
    pub request_timeout: Duration,
    /// Whether SASL credentials may be sent over a non-TLS connection.
    pub allow_plaintext_sasl: bool,
}

/// Cluster client — shared core for Producer and Consumer.
///
/// **Crate-internal only.** External users interact via [`Client`](crate::Client).
///
/// Responsibilities:
/// - Manage connection pool to all brokers
/// - Cache and refresh cluster metadata
/// - Provide request routing to partition leaders (with retry + metadata refresh)
pub(crate) struct ClusterClient {
    broker_manager: Arc<BrokerManager>,
    metadata: Arc<MetadataCache>,
}

impl ClusterClient {
    /// Connect to cluster: bootstrap → ApiVersions negotiation → refresh metadata
    pub(crate) async fn connect(config: ClusterConfig) -> Result<Self> {
        // NOTE: the user-level `broker_hostname` is intentionally NOT baked
        // into the shared Kerberos credentials. Each broker connection
        // resolves and remembers its own advertised hostname (see
        // BrokerManager::addr_hostnames), so every broker authenticates with
        // its own service principal `kafka/<advertised host>`.
        let kerberos = config.kerberos.clone();

        let broker_manager = Arc::new(
            BrokerManager::new(
                config.bootstrap_servers.clone(),
                config.security_protocol.clone(),
                config.client_id.clone(),
                crate::NAME.to_string(),
                crate::VERSION.to_string(),
                config.sasl.clone(),
                kerberos,
            )
            .with_kdc(config.kdc_host.clone(), config.kdc_port)
            .with_broker_hostname(config.broker_hostname.clone())
            .with_request_timeout(config.request_timeout)
            .with_allow_plaintext_sasl(config.allow_plaintext_sasl),
        );

        broker_manager.bootstrap().await.map_err(|e| {
            debug!(error = ?e, "bootstrap failed");
            e
        })?;

        let client = Self {
            broker_manager,
            metadata: Arc::new(MetadataCache::new(config.metadata_ttl)),
        };

        client.refresh_metadata().await.map_err(|e| {
            debug!(error = ?e, "refresh metadata failed");
            e
        })?;

        Ok(client)
    }

    /// Close all broker connections
    pub(crate) async fn close(&self) -> Result<()> {
        self.broker_manager.close().await
    }

    // ================================================================
    // Request routing
    // ================================================================

    /// Send request to partition leader — pure routing, no retry.
    ///
    /// Refreshes expired metadata, then sends the request to the current
    /// partition leader. Does **not** retry on failure — retry logic
    /// belongs to the caller (Producer/Consumer), which can classify
    /// errors and apply appropriate backoff.
    pub(crate) async fn send_to_partition<Req, Resp>(
        &self,
        topic: &str,
        partition: i32,
        request: &Req,
    ) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        // Opportunistic cache maintenance — refresh stale metadata,
        // but don't fail the request if refresh itself fails.
        if self.metadata.is_expired().await {
            debug!("Metadata expired, refreshing before routing");
            if let Err(e) = self.refresh_metadata().await {
                warn!("Failed to refresh expired metadata: {}", e);
            }
        }

        let leader_addr = self
            .metadata
            .get_partition_leader(topic, partition)
            .await
            .ok_or_else(|| KafkaError::PartitionNotFound(topic.to_string(), partition))?;

        self.send_to_broker(leader_addr, request).await
    }

    /// Send request to specific broker
    ///
    /// On connection-corruption errors ([`KafkaError::is_connection_corrupted`]:
    /// correlation-id mismatch or protocol framing corruption), force-closes
    /// the broken connection and retries once on a fresh connection. Marks the
    /// broker as unhealthy on other failures. Decode/validation failures are
    /// terminal and are not retried here.
    pub(crate) async fn send_to_broker<Req, Resp>(
        &self,
        broker_addr: SocketAddr,
        request: &Req,
    ) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        let handle = self.broker_manager.get_connection(broker_addr).await?;
        let result = handle.send_request(request).await;

        match result {
            Ok(resp) => Ok(resp),
            Err(e) if e.is_connection_corrupted() => {
                warn!(
                    "Broker {} returned protocol-corruption error ({}), force-closing connection",
                    broker_addr, e
                );
                self.broker_manager.mark_unhealthy(broker_addr);
                self.broker_manager
                    .force_close_connection(broker_addr)
                    .await;

                // Opportunistic refresh: the retry below still runs even if
                // the metadata refresh fails, but record the failure instead
                // of silently discarding it.
                if let Err(refresh_err) = self.refresh_metadata().await {
                    warn!(
                        "Failed to refresh metadata after protocol-corruption error on {}: {}",
                        broker_addr, refresh_err
                    );
                }

                let fresh_handle = self.broker_manager.get_connection(broker_addr).await?;
                let retry_result = fresh_handle.send_request(request).await;
                if let Err(ref e) = retry_result {
                    warn!(
                        "Retry to broker {} also failed: {}, api_key={}",
                        broker_addr,
                        e,
                        request.api_key(),
                    );
                }
                retry_result
            }
            Err(e) => {
                self.broker_manager.mark_unhealthy(broker_addr);
                Err(e)
            }
        }
    }

    /// Send a request to a broker without waiting for a response.
    pub(crate) async fn send_to_broker_no_response<Req>(
        &self,
        broker_addr: SocketAddr,
        request: &Req,
    ) -> Result<()>
    where
        Req: Request,
    {
        let handle = self.broker_manager.get_connection(broker_addr).await?;
        handle
            .send_no_response(request)
            .await
            .inspect_err(|_| self.broker_manager.mark_unhealthy(broker_addr))
    }

    /// Send a request to a specific broker **exactly once**.
    ///
    /// Unlike [`send_to_broker`](Self::send_to_broker), protocol/correlation
    /// errors are never retried and the request is not replayed on another
    /// connection: this entry point is for non-idempotent admin mutations
    /// where an ambiguous failure must be reported to the caller instead of
    /// being applied twice. The connection is still marked unhealthy so later
    /// requests transparently reconnect to a fresh socket.
    pub(crate) async fn send_to_broker_once<Req, Resp>(
        &self,
        broker_addr: SocketAddr,
        request: &Req,
    ) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        let handle = self.broker_manager.get_connection(broker_addr).await?;
        let result = handle.send_request(request).await;
        if result.is_err() {
            self.broker_manager.mark_unhealthy(broker_addr);
        }
        result
    }

    /// Negotiated API version for `api_key` on the connection to `broker_addr`.
    ///
    /// Returns `None` when the broker is unreachable or the API was not
    /// negotiated. Used by admin code that must distinguish response layouts
    /// whose shape depends on the negotiated version (e.g. OffsetFetch v8+).
    pub(crate) async fn api_version(&self, broker_addr: SocketAddr, api_key: i16) -> Option<i16> {
        let handle = match self.broker_manager.get_connection(broker_addr).await {
            Ok(handle) => handle,
            Err(error) => {
                // `api_version` reports "unknown" as `None`; log the underlying
                // connection failure so it is not silently lost.
                debug!(
                    broker = %broker_addr,
                    api_key = api_key,
                    error = %error,
                    "cannot look up negotiated API version: no broker connection"
                );
                return None;
            }
        };
        handle.negotiated().get_version(api_key)
    }

    /// Send request to any available broker
    ///
    /// Used for Metadata, FindCoordinator, CreateTopics, etc.
    /// Prefers healthy connected brokers, falls back to all known addresses.
    pub(crate) async fn send_to_any_broker<Req, Resp>(&self, request: &Req) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        let mut errors: Vec<crate::error::BrokerConnError> = Vec::new();

        // Try healthy broker first
        if let Some((addr, handle)) = self.broker_manager.get_any_healthy_broker() {
            match handle.send_request(request).await {
                Ok(resp) => return Ok(resp),
                Err(e) if e.is_connection_corrupted() => {
                    warn!(
                        "Broker {} protocol-corruption error ({}), force-closing",
                        addr, e
                    );
                    self.broker_manager.mark_unhealthy(addr);
                    self.broker_manager.force_close_connection(addr).await;
                    errors.push(crate::error::BrokerConnError {
                        addr: addr.to_string(),
                        error: e,
                    });
                }
                Err(e) => {
                    warn!("Request to healthy broker {} failed: {}", addr, e);
                    self.broker_manager.mark_unhealthy(addr);
                    errors.push(crate::error::BrokerConnError {
                        addr: addr.to_string(),
                        error: e,
                    });
                }
            }
        }

        // Try all known broker addresses
        let addresses: Vec<SocketAddr> = self.broker_manager.all_broker_addresses();

        for addr in addresses {
            // A broker that fails to connect must not abort the loop — record
            // the error and keep trying the remaining brokers.
            let handle = match self.broker_manager.get_connection(addr).await {
                Ok(handle) => handle,
                Err(e) => {
                    warn!(
                        "Request api_key: {} to broker {} failed to connect: {}",
                        request.api_key(),
                        addr,
                        e
                    );
                    errors.push(crate::error::BrokerConnError {
                        addr: addr.to_string(),
                        error: e,
                    });
                    continue;
                }
            };
            match handle.send_request(request).await {
                Ok(resp) => return Ok(resp),
                Err(e) if e.is_connection_corrupted() => {
                    warn!(
                        "Broker {} api_key {} protocol-corruption error ({}), force-closing",
                        addr,
                        request.api_key(),
                        e
                    );
                    self.broker_manager.mark_unhealthy(addr);
                    self.broker_manager.force_close_connection(addr).await;
                    errors.push(crate::error::BrokerConnError {
                        addr: addr.to_string(),
                        error: e,
                    });
                }
                Err(e) => {
                    warn!(
                        "Request api_key: {} to broker {} failed: {}",
                        request.api_key(),
                        addr,
                        e
                    );
                    self.broker_manager.mark_unhealthy(addr);
                    errors.push(crate::error::BrokerConnError {
                        addr: addr.to_string(),
                        error: e,
                    });
                }
            }
        }

        Err(KafkaError::NoBrokerAvailable(
            crate::error::BrokerConnErrors(errors),
        ))
    }

    /// Query a broker configuration value (e.g. "max.message.bytes").
    ///
    /// Uses the DescribeConfigs API (broker resource type 4, empty resource name
    /// = the target broker itself). Returns `None` if the config key is unknown
    /// or the broker doesn't support DescribeConfigs.
    pub(crate) async fn query_broker_config(&self, key: &str) -> Option<usize> {
        use protocol::describe_configs_request::{DescribeConfigsRequest, DescribeConfigsResource};
        use protocol::describe_configs_response::DescribeConfigsResponse;

        // Kafka 4.x (KRaft) accepts only the id of the broker handling the
        // request (or an empty string). Query each known broker directly with
        // its own id, falling back to the empty resource name.
        let mut candidates: Vec<(SocketAddr, String)> = Vec::new();
        for broker in self.metadata().get_all_brokers().await {
            if let Some(addr) = self.metadata().get_broker_address(broker.node_id).await {
                candidates.push((addr, broker.node_id.to_string()));
            }
        }
        if let Some((addr, _)) = candidates.first() {
            candidates.push((*addr, String::new()));
        }

        for (addr, resource_name) in candidates {
            let request = DescribeConfigsRequest {
                resources: vec![DescribeConfigsResource {
                    resource_type: 4, // broker
                    resource_name,
                    // No key filter: KRaft only reports explicitly-set
                    // broker configs, so we search the returned entries for
                    // the requested key instead of relying on the filter.
                    configuration_keys: None,
                }],
                include_synonyms: false,
                include_documentation: false,
            };

            let response: Result<DescribeConfigsResponse> =
                self.send_to_broker(addr, &request).await;
            match response {
                Ok(resp) => {
                    for result in resp.results {
                        if result.error_code != 0 {
                            warn!(
                                "DescribeConfigs({}) for broker resource failed: {}",
                                key,
                                KafkaErrorCode::from_i16(result.error_code)
                            );
                            continue;
                        }
                        for config in result.configs {
                            if config.name == key
                                && let Some(ref val) = config.value
                            {
                                debug!("Broker config {} = {}", key, val);
                                match val.parse::<usize>() {
                                    Ok(parsed) => return Some(parsed),
                                    Err(error) => {
                                        warn!(
                                            "Broker config '{}' has a non-numeric value '{}': {}",
                                            key, val, error
                                        );
                                        return None;
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Failed to query broker config '{}': {}", key, e);
                }
            }
        }
        None
    }

    // ================================================================
    // Metadata
    // ================================================================

    /// Get metadata cache reference
    pub(crate) fn metadata(&self) -> &Arc<MetadataCache> {
        &self.metadata
    }

    /// Get addresses of all currently known brokers (for admin operations).
    pub(crate) fn all_broker_addresses(&self) -> Vec<SocketAddr> {
        self.broker_manager.all_broker_addresses()
    }

    /// Force refresh cluster metadata
    pub(crate) async fn refresh_metadata(&self) -> Result<()> {
        let _guard = self.metadata.acquire_refresh_lock().await;

        let request = protocol::MetadataRequest {
            topics: None,
            allow_auto_topic_creation: true,
            include_cluster_authorized_operations: false,
            include_topic_authorized_operations: false,
        };

        let response: protocol::MetadataResponse = self.send_to_any_broker(&request).await?;
        self.broker_manager
            .refresh_from_metadata(response.brokers.clone())
            .await?;

        self.metadata.update(response).await;
        debug!("Metadata refreshed successfully");
        Ok(())
    }
}
