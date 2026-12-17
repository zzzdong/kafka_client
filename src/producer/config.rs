//! Producer configuration and its validation rules.
//!
//! [`ProducerConfig`] is the single place where producer tuning knobs live. It
//! is a plain value type: setters are pure and clamp values that would make the
//! producer panic or deadlock (for example a zero `linger_ms`, a zero buffer or
//! a zero in-flight limit), while [`ProducerConfig::validate`] rejects
//! configurations that are unusable or contradictory (zero buffers/batches,
//! unsupported `acks`, idempotence/transaction conflicts, out-of-range
//! timeouts). Construction validates first and returns
//! [`KafkaError::InvalidConfiguration`] instead of panicking. The accumulator
//! and the broker dispatcher only read the fields, so configuration bugs
//! cannot silently reach the network layer.

use kafka_client_protocol_core::CompressionType;

use crate::error::{KafkaError, Result};

use super::router::PartitionRouting;

/// Upper bound for `delivery_timeout_ms` (7 days).
///
/// Deadlines are computed as `Instant::now() + Duration::from_millis(timeout)`;
/// an unclamped value close to `u64::MAX` would overflow `Instant` and panic
/// inside the actor. The timeout is also the bound for control RPCs (PID
/// initialization, `EndTxn`, ...), so a very large value would make a stuck
/// transaction/close wait an unreasonable amount of time.
pub(crate) const MAX_DELIVERY_TIMEOUT_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Producer configuration.
///
/// The default is an idempotent producer (`acks = -1`, retries bounded by the
/// delivery timeout), matching modern Kafka client defaults. Disable
/// idempotence explicitly with [`with_idempotence(false)`](Self::with_idempotence)
/// when you need `acks = 0/1` or an older broker. See [`retries`](Self::retries)
/// for the retry-counting contract (`retries` excludes the initial attempt).
#[derive(Debug, Clone)]
pub struct ProducerConfig {
    /// Required acknowledgements from the broker.
    ///
    /// `-1` = all in-sync replicas (default), `1` = leader only, `0` =
    /// fire-and-forget. Values other than `-1`, `0` and `1` are rejected by
    /// [`validate`](Self::validate). Idempotence requires `-1`: setting `0` or
    /// `1` while idempotence is enabled is rejected at construction, so call
    /// [`with_idempotence(false)`](Self::with_idempotence) first to use them.
    pub acks: i16,
    /// Per-request timeout passed to the broker in `ProduceRequest.timeout_ms`.
    pub timeout_ms: i32,
    /// Partition routing strategy used when a record has no explicit partition.
    pub routing: PartitionRouting,
    /// Maximum number of retries for a failed send attempt.
    ///
    /// `retries` counts retries **after** the initial attempt, not the initial
    /// attempt itself: `0` means a failed record is attempted exactly once and
    /// never retried, while `1` allows exactly one additional attempt after the
    /// initial one.
    ///
    /// * Buffered sends (`send` / `send_batch`): the aggregated per-broker
    ///   `ProduceRequest` is the initial attempt. A partition that fails
    ///   retryably then gets up to `retries` per-partition retry attempts; the
    ///   retry tree refreshes metadata (bounded by the deadline) and
    ///   re-resolves the topic id and leader before retrying when the failure
    ///   indicates stale metadata.
    /// * `MESSAGE_TOO_LARGE` splits: each smaller sub-batch is a fresh chunk
    ///   with its own initial attempt plus `retries` retries.
    /// * `send_direct`: always a single request, never retried, regardless of
    ///   this value.
    ///
    /// Every retry is bounded by [`delivery_timeout_ms`](Self::delivery_timeout_ms)
    /// (measured from enqueue) and by the exponential backoff. The
    /// idempotent/transactional default is `i32::MAX` (effectively unbounded,
    /// bounded by the delivery timeout). Idempotence requires `retries > 0`
    /// (at least one retry; see [`validate`](Self::validate)).
    ///
    /// Transaction control-plane RPCs (`InitProducerId`, `AddPartitionsToTxn`,
    /// `AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`) are not produce sends:
    /// their loops perform `max(1, retries)` **total** attempts (at least one
    /// attempt, bounded by `delivery_timeout_ms`), so `retries = 0` and
    /// `retries = 1` both mean a single attempt with no retry for those RPCs.
    /// A transactional producer configured with `retries = 1` therefore gets
    /// one data-path retry after the initial send attempt, but only one attempt
    /// for control-plane RPCs.
    ///
    /// Default: `i32::MAX` (bounded by `delivery_timeout_ms`).
    pub retries: u32,
    /// Maximum total time (ms) for a send operation, including retries.
    ///
    /// The deadline starts when the record is **enqueued** (at command
    /// submission, before partition selection, buffer-space waiting or
    /// `send_direct` setup), not when it is first sent, so time spent waiting
    /// for buffer space, a free partition slot or a leader counts against it.
    /// Records that expire while pending, buffered or waiting for a leader fail
    /// with [`KafkaError::RequestTimeout`]. Once an attempt is in flight, the
    /// retry tree also stops at the deadline: it reports the last retryable
    /// failure (a failed or timed-out metadata refresh never replaces it), or
    /// [`KafkaError::RequestTimeout`] when no attempt was made.
    ///
    /// Clamped to `MAX_DELIVERY_TIMEOUT_MS` (7 days) to keep deadline
    /// arithmetic panic-free.
    ///
    /// [`KafkaError::RequestTimeout`]: crate::KafkaError::RequestTimeout
    /// Default: 120_000 (2 minutes).
    pub delivery_timeout_ms: u64,
    /// Accumulated bytes that trigger an automatic flush.
    ///
    /// This is a *batch trigger*, not a hard buffer limit; see
    /// [`buffer_memory`](Self::buffer_memory).
    pub batch_size: usize,
    /// Maximum time (ms) a record may sit in the buffer before a flush is
    /// triggered. `0` is clamped to `1`.
    pub linger_ms: u64,
    /// Maximum byte size of one partition's batch inside a ProduceRequest.
    /// Records exceeding this are split into multiple sequential requests.
    /// Default matches Kafka's default `max.message.bytes` (1 MiB).
    pub max_batch_bytes: usize,
    /// Enable the idempotent producer.
    ///
    /// When enabled, the producer automatically obtains a producer ID and
    /// epoch from the broker, and attaches per-partition sequence numbers to
    /// every batch. The broker deduplicates on `(PID, partition, sequence)`,
    /// preventing duplicates caused by retries.
    ///
    /// This also forces `acks = -1` (all) and effectively unbounded retries
    /// (bounded by `delivery_timeout_ms`).
    ///
    /// Default: `true`.
    pub enable_idempotence: bool,
    /// Transactional id (Kafka EOS).
    ///
    /// When set, the producer becomes transactional: messages can only be
    /// sent inside
    /// [`begin_transaction`](crate::Producer::begin_transaction) ...
    /// [`commit_transaction`](crate::Producer::commit_transaction) /
    /// [`abort_transaction`](crate::Producer::abort_transaction) blocks, and
    /// the broker guarantees exactly-once semantics for the transaction.
    /// Idempotence is implied.
    pub transactional_id: Option<String>,
    /// Transaction timeout in milliseconds (used by `InitProducerId`).
    pub transaction_timeout_ms: i32,
    /// Hard cap (bytes) on records buffered *and* in flight.
    ///
    /// `send`/`send_batch` block once this many bytes are outstanding
    /// (backpressure), and a single send whose records do not fit in the
    /// whole buffer fails with [`KafkaError::BufferLimitExceeded`]. Default: 32 MiB.
    ///
    /// [`KafkaError::BufferLimitExceeded`]: crate::KafkaError::BufferLimitExceeded
    pub buffer_memory: usize,
    /// Hard cap on the number of records buffered *and* in flight.
    ///
    /// Together with [`buffer_memory`](Self::buffer_memory) this bounds
    /// per-record overhead (delivery handles, timestamps, buffers). Default:
    /// 100_000 records.
    pub buffer_records: usize,
    /// Compression codec applied to every produced record batch.
    ///
    /// Default: [`CompressionType::None`].
    pub compression: CompressionType,
    /// Maximum number of in-flight ProduceRequests per broker.
    ///
    /// Each broker is limited independently, so a slow broker cannot exhaust
    /// the in-flight budget of the others. Partitions are additionally
    /// serialized (one in-flight batch per partition) to preserve order and
    /// idempotent sequence numbers. Default: 5.
    pub max_in_flight_requests: usize,
    /// Capacity of the producer's bounded command queue.
    ///
    /// `send`/`send_batch`/`flush` wait when the background actor has not yet
    /// caught up. This is the upper bound on queued *commands* (not records).
    /// Default: 1024.
    pub command_queue_capacity: usize,
}

impl ProducerConfig {
    /// Create a configuration with the documented defaults.
    pub fn new() -> Self {
        Self {
            // Idempotence is enabled by default: acks must be -1 and retries
            // are effectively unbounded (bounded by delivery_timeout_ms).
            acks: -1,
            timeout_ms: 5000,
            routing: PartitionRouting::HashKey,
            retries: i32::MAX as u32,
            delivery_timeout_ms: 120_000,
            batch_size: 16384,
            linger_ms: 100,
            max_batch_bytes: 1_048_576,
            enable_idempotence: true,
            transactional_id: None,
            transaction_timeout_ms: 60_000,
            buffer_memory: 32 * 1024 * 1024,
            buffer_records: 100_000,
            compression: CompressionType::None,
            max_in_flight_requests: 5,
            command_queue_capacity: 1024,
        }
    }

    /// Set the required acknowledgements (`-1`, `1` or `0`).
    ///
    /// Idempotent producers require `acks = -1`. Calling this with `0` or `1`
    /// while idempotence is enabled makes the configuration invalid
    /// ([`validate`](Self::validate) rejects it at construction); disable
    /// idempotence with [`with_idempotence(false)`](Self::with_idempotence)
    /// before selecting another `acks` level. Any value outside `-1`, `0`, `1`
    /// is rejected.
    pub fn with_acks(mut self, acks: i16) -> Self {
        self.acks = acks;
        self
    }

    /// Enable/disable the idempotent producer (default: enabled).
    ///
    /// Disable it only if you need `acks = 0/1` or target a broker older than
    /// Kafka 0.11. Idempotence implies `acks = -1` and effectively unbounded
    /// retries (bounded by the delivery timeout). Enabling idempotence resets
    /// `acks` to `-1` and `retries` to the maximum; an idempotent configuration
    /// with `acks != -1` or `retries == 0` (no retry after the initial attempt)
    /// is rejected by [`validate`](Self::validate).
    pub fn with_idempotence(mut self, enabled: bool) -> Self {
        self.enable_idempotence = enabled;
        if enabled {
            self.acks = -1;
            self.retries = i32::MAX as u32;
        }
        self
    }

    /// Set the broker-side produce request timeout (`ProduceRequest.timeout_ms`).
    pub fn with_timeout(mut self, timeout_ms: i32) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Set the partition routing strategy.
    pub fn with_routing(mut self, routing: PartitionRouting) -> Self {
        self.routing = routing;
        self
    }

    /// Set the maximum number of retries after the initial send attempt fails
    /// (see [`retries`](Self::retries)).
    ///
    /// `0` disables retries (a failed record is attempted once); `1` allows
    /// exactly one additional attempt after the initial one. Idempotent
    /// producers require at least `1`.
    pub fn with_retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// Set the delivery timeout in milliseconds (from enqueue to result).
    ///
    /// Clamped to `[1, MAX_DELIVERY_TIMEOUT_MS]` (7 days) so deadline
    /// arithmetic cannot overflow `Instant`; `0` means "as soon as possible"
    /// and is clamped to `1` (records still get one scheduling round).
    ///
    /// Default: 120_000 (2 minutes).
    pub fn with_delivery_timeout(mut self, timeout_ms: u64) -> Self {
        self.delivery_timeout_ms = timeout_ms.clamp(1, MAX_DELIVERY_TIMEOUT_MS);
        self
    }

    /// Validate the configuration before constructing a producer.
    ///
    /// [`Client::producer`](crate::Client::producer) and
    /// [`Client::producer_default`](crate::Client::producer_default) run this
    /// check before any broker RPC; an invalid configuration fails with
    /// [`KafkaError::InvalidConfiguration`] instead of being silently clamped
    /// or panicking in the background actor.
    ///
    /// # Rules
    ///
    /// * Buffers/batches: `buffer_memory > 0`, `buffer_records > 0`,
    ///   `batch_size > 0`, `max_batch_bytes > 0`, `command_queue_capacity > 0`
    ///   and `max_in_flight_requests >= 1` (a zero command queue would panic
    ///   `tokio::sync::mpsc::channel`, a zero batch limit would never flush).
    /// * `acks` must be `-1`, `0` or `1`.
    /// * Idempotence: `enable_idempotence` requires `acks == -1` and
    ///   `retries > 0` (Kafka refuses an idempotent producer with `acks = 0/1`
    ///   or no retries; at least one retry after the initial attempt is
    ///   required so an ambiguous failure can be resolved idempotently).
    /// * Transactions: a non-empty `transactional_id` requires idempotence to
    ///   be enabled (and therefore `acks == -1`); an empty `transactional_id`
    ///   is rejected.
    /// * Timeouts: `delivery_timeout_ms` must be in
    ///   `[1, MAX_DELIVERY_TIMEOUT_MS]` (7 days), `timeout_ms > 0` and
    ///   `transaction_timeout_ms > 0`.
    /// * `linger_ms` must not exceed `i32::MAX` milliseconds (the Kafka
    ///   `int32` linger range). `linger_ms == 0` is accepted and clamped to
    ///   `1` ms when the producer is constructed; the builder setters continue
    ///   to clamp zero values, so only fields assigned directly can violate
    ///   these rules.
    pub fn validate(&self) -> Result<()> {
        if self.buffer_memory == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "buffer_memory must be greater than zero".into(),
            ));
        }
        if self.buffer_records == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "buffer_records must be greater than zero".into(),
            ));
        }
        if self.batch_size == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "batch_size must be greater than zero".into(),
            ));
        }
        if self.max_batch_bytes == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "max_batch_bytes must be greater than zero".into(),
            ));
        }
        if self.command_queue_capacity == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "command_queue_capacity must be greater than zero".into(),
            ));
        }
        if self.max_in_flight_requests == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "max_in_flight_requests must be at least 1".into(),
            ));
        }
        if !(-1..=1).contains(&self.acks) {
            return Err(KafkaError::InvalidConfiguration(format!(
                "acks must be -1, 0 or 1 (got {})",
                self.acks
            )));
        }
        if self.enable_idempotence && self.acks != -1 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "idempotence requires acks=-1 (got acks={}); call \
                 `with_idempotence(false)` to use acks 0/1",
                self.acks
            )));
        }
        if self.enable_idempotence && self.retries == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "idempotence requires retries > 0 (the producer must retry to \
                 preserve exactly-once delivery)"
                    .into(),
            ));
        }
        if let Some(transactional_id) = self.transactional_id.as_deref() {
            if transactional_id.is_empty() {
                return Err(KafkaError::InvalidConfiguration(
                    "transactional_id must not be empty".into(),
                ));
            }
            if !self.enable_idempotence {
                return Err(KafkaError::InvalidConfiguration(
                    "transactional_id requires idempotence (enable_idempotence=true, acks=-1)"
                        .into(),
                ));
            }
        }
        if self.delivery_timeout_ms == 0 || self.delivery_timeout_ms > MAX_DELIVERY_TIMEOUT_MS {
            return Err(KafkaError::InvalidConfiguration(format!(
                "delivery_timeout_ms must be in [1, {MAX_DELIVERY_TIMEOUT_MS}] (got {})",
                self.delivery_timeout_ms
            )));
        }
        if self.timeout_ms <= 0 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "timeout_ms must be greater than zero (got {})",
                self.timeout_ms
            )));
        }
        if self.transaction_timeout_ms <= 0 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "transaction_timeout_ms must be greater than zero (got {})",
                self.transaction_timeout_ms
            )));
        }
        if self.linger_ms > i32::MAX as u64 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "linger_ms must not exceed i32::MAX milliseconds (got {})",
                self.linger_ms
            )));
        }
        Ok(())
    }

    /// Clamp direct field assignments into the supported range.
    ///
    /// `ProducerConfig` fields are public, so callers can bypass the setters.
    /// This is applied when the producer is constructed, after
    /// [`validate`](Self::validate) has rejected unusable configurations.
    pub(crate) fn normalized(mut self) -> Self {
        self.delivery_timeout_ms = self.delivery_timeout_ms.clamp(1, MAX_DELIVERY_TIMEOUT_MS);
        self.linger_ms = self.linger_ms.max(1);
        self.max_batch_bytes = self.max_batch_bytes.max(1);
        self.buffer_memory = self.buffer_memory.max(1);
        self.buffer_records = self.buffer_records.max(1);
        self.max_in_flight_requests = self.max_in_flight_requests.max(1);
        self.command_queue_capacity = self.command_queue_capacity.max(1);
        self
    }

    /// Set the batch-size trigger for automatic flushes.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Set the linger time in milliseconds.
    ///
    /// `0` means "flush as soon as possible" and is clamped to `1`, because
    /// `tokio::time::interval` panics on a zero period (regression C-12).
    pub fn with_linger(mut self, linger_ms: u64) -> Self {
        self.linger_ms = linger_ms.max(1);
        self
    }

    /// Set the maximum byte size of a single partition batch.
    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes.max(1);
        self
    }

    /// Enable the idempotent producer with a relaxed 5-minute delivery timeout.
    ///
    /// Prefer [`with_idempotence`](Self::with_idempotence) for explicit
    /// control; this method is kept for compatibility with older code.
    pub fn with_enable_idempotence(mut self) -> Self {
        self.enable_idempotence = true;
        self.acks = -1;
        self.retries = i32::MAX as u32;
        self.delivery_timeout_ms = 300_000; // 5 minutes
        self
    }

    /// Configure the producer as transactional (Kafka EOS).
    ///
    /// Implies idempotence (`acks = -1`, unbounded retries). Messages may
    /// only be sent between
    /// [`begin_transaction`](crate::Producer::begin_transaction) and
    /// [`commit_transaction`](crate::Producer::commit_transaction) /
    /// [`abort_transaction`](crate::Producer::abort_transaction). The
    /// transactional id must be non-empty and idempotence must remain enabled;
    /// otherwise [`validate`](Self::validate) rejects the configuration.
    pub fn with_transactional_id(mut self, transactional_id: impl Into<String>) -> Self {
        self.transactional_id = Some(transactional_id.into());
        self.enable_idempotence = true;
        self.acks = -1;
        self.retries = i32::MAX as u32;
        self
    }

    /// Set the transaction timeout in milliseconds (default 60000).
    pub fn with_transaction_timeout(mut self, timeout_ms: i32) -> Self {
        self.transaction_timeout_ms = timeout_ms;
        self
    }

    /// Set the hard buffer limit in bytes (default 32 MiB).
    ///
    /// A value of `0` is clamped to `1`; a single `send` whose record does not
    /// fit in the whole buffer fails with [`KafkaError::BufferLimitExceeded`].
    ///
    /// [`KafkaError::BufferLimitExceeded`]: crate::KafkaError::BufferLimitExceeded
    pub fn with_buffer_memory(mut self, buffer_memory: usize) -> Self {
        self.buffer_memory = buffer_memory.max(1);
        self
    }

    /// Set the hard buffer limit in records (default 100_000).
    ///
    /// A value of `0` is clamped to `1`.
    pub fn with_buffer_records(mut self, buffer_records: usize) -> Self {
        self.buffer_records = buffer_records.max(1);
        self
    }

    /// Set the compression codec applied to produced record batches
    /// (default: no compression).
    pub fn with_compression(mut self, compression: CompressionType) -> Self {
        self.compression = compression;
        self
    }

    /// Set the per-broker in-flight request limit (default 5).
    ///
    /// Values below `1` are clamped to `1`. Per-broker limits are independent
    /// of each other; per-partition ordering is always preserved.
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight_requests = max_in_flight.max(1);
        self
    }

    /// Set the bounded command queue capacity (default 1024).
    pub fn with_command_queue_capacity(mut self, capacity: usize) -> Self {
        self.command_queue_capacity = capacity.max(1);
        self
    }
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_idempotent_and_bounded() {
        let config = ProducerConfig::new();
        assert!(
            config.enable_idempotence,
            "idempotence should be on by default"
        );
        assert_eq!(config.acks, -1, "idempotence requires acks=-1");
        assert_eq!(config.retries, i32::MAX as u32);
        assert_eq!(config.transactional_id, None);
        assert_eq!(config.transaction_timeout_ms, 60_000);
        assert_eq!(config.buffer_memory, 32 * 1024 * 1024);
        assert_eq!(config.buffer_records, 100_000);
        assert_eq!(config.compression, CompressionType::None);
        assert_eq!(config.max_in_flight_requests, 5);
        assert_eq!(config.command_queue_capacity, 1024);
    }

    #[test]
    fn with_transactional_id_implies_idempotence() {
        let config = ProducerConfig::new().with_transactional_id("txn-1");
        assert_eq!(config.transactional_id.as_deref(), Some("txn-1"));
        assert!(config.enable_idempotence);
        assert_eq!(config.acks, -1);
    }

    #[test]
    fn with_idempotence_can_be_disabled_and_re_enabled() {
        let disabled = ProducerConfig::new().with_idempotence(false).with_acks(1);
        assert!(!disabled.enable_idempotence);
        assert_eq!(disabled.acks, 1);

        let reenabled = disabled.with_idempotence(true);
        assert!(reenabled.enable_idempotence);
        assert_eq!(reenabled.acks, -1);
    }

    #[test]
    fn linger_zero_is_clamped_to_one_millisecond() {
        let config = ProducerConfig::new().with_linger(0);
        assert_eq!(config.linger_ms, 1);
    }

    #[test]
    fn limits_are_clamped_to_sane_minimums() {
        let config = ProducerConfig::new()
            .with_buffer_memory(0)
            .with_buffer_records(0)
            .with_max_batch_bytes(0)
            .with_max_in_flight(0)
            .with_command_queue_capacity(0);
        assert_eq!(config.buffer_memory, 1);
        assert_eq!(config.buffer_records, 1);
        assert_eq!(config.max_batch_bytes, 1);
        assert_eq!(config.max_in_flight_requests, 1);
        assert_eq!(config.command_queue_capacity, 1);
    }

    #[test]
    fn delivery_timeout_is_clamped_to_safe_range() {
        assert_eq!(
            ProducerConfig::new()
                .with_delivery_timeout(u64::MAX)
                .delivery_timeout_ms,
            MAX_DELIVERY_TIMEOUT_MS
        );
        assert_eq!(
            ProducerConfig::new()
                .with_delivery_timeout(0)
                .delivery_timeout_ms,
            1
        );
        assert_eq!(
            ProducerConfig::new()
                .with_delivery_timeout(5_000)
                .delivery_timeout_ms,
            5_000
        );
    }

    #[test]
    fn normalized_clamps_fields_set_directly() {
        let mut config = ProducerConfig::new();
        config.delivery_timeout_ms = u64::MAX;
        config.buffer_memory = 0;
        config.buffer_records = 0;
        config.max_batch_bytes = 0;
        config.command_queue_capacity = 0;
        let config = config.normalized();
        assert_eq!(config.delivery_timeout_ms, MAX_DELIVERY_TIMEOUT_MS);
        assert_eq!(config.buffer_memory, 1);
        assert_eq!(config.buffer_records, 1);
        assert_eq!(config.max_batch_bytes, 1);
        assert_eq!(config.command_queue_capacity, 1);
    }

    #[test]
    fn compression_is_configurable() {
        let config = ProducerConfig::new().with_compression(CompressionType::Gzip);
        assert_eq!(config.compression, CompressionType::Gzip);
    }

    #[test]
    fn default_config_validates() {
        assert!(ProducerConfig::new().validate().is_ok());
        assert!(
            ProducerConfig::new()
                .with_transactional_id("txn-1")
                .validate()
                .is_ok()
        );
        assert!(
            ProducerConfig::new()
                .with_idempotence(false)
                .with_acks(0)
                .validate()
                .is_ok()
        );
        assert!(
            ProducerConfig::new()
                .with_idempotence(false)
                .with_acks(1)
                .with_retries(0)
                .validate()
                .is_ok(),
            "a non-idempotent producer may disable retries"
        );
    }

    #[test]
    fn validate_rejects_zero_limits() {
        let cases: Vec<(ProducerConfig, &str)> = vec![
            (
                ProducerConfig {
                    buffer_memory: 0,
                    ..ProducerConfig::new()
                },
                "buffer_memory",
            ),
            (
                ProducerConfig {
                    buffer_records: 0,
                    ..ProducerConfig::new()
                },
                "buffer_records",
            ),
            (
                ProducerConfig {
                    batch_size: 0,
                    ..ProducerConfig::new()
                },
                "batch_size",
            ),
            (
                ProducerConfig {
                    max_batch_bytes: 0,
                    ..ProducerConfig::new()
                },
                "max_batch_bytes",
            ),
            (
                ProducerConfig {
                    command_queue_capacity: 0,
                    ..ProducerConfig::new()
                },
                "command_queue_capacity",
            ),
            (
                ProducerConfig {
                    max_in_flight_requests: 0,
                    ..ProducerConfig::new()
                },
                "max_in_flight_requests",
            ),
        ];
        for (config, field) in cases {
            let err = config.validate().unwrap_err();
            assert!(matches!(err, KafkaError::InvalidConfiguration(_)));
            assert!(
                err.to_string().contains(field),
                "expected error for {field}, got: {err}"
            );
        }
    }

    #[test]
    fn validate_rejects_invalid_acks_and_idempotence_conflicts() {
        // Only -1, 0 and 1 are valid Kafka acks values.
        let mut config = ProducerConfig::new();
        config.acks = 2;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("acks"), "{err}");

        // Idempotence requires acks=-1.
        let config = ProducerConfig::new().with_acks(1);
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("idempotence requires acks=-1"),
            "{err}"
        );
        let config = ProducerConfig::new().with_acks(0);
        assert!(config.validate().is_err());

        // Idempotence requires retries > 0.
        let config = ProducerConfig::new().with_retries(0);
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("idempotence requires retries > 0"),
            "{err}"
        );
    }

    #[test]
    fn validate_rejects_transactional_conflicts() {
        // Transactional producer with idempotence forcibly disabled.
        let mut config = ProducerConfig::new().with_transactional_id("txn-1");
        config.enable_idempotence = false;
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("transactional_id requires idempotence"),
            "{err}"
        );

        // Empty transactional id.
        let config = ProducerConfig::new().with_transactional_id("");
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("transactional_id"), "{err}");

        // Direct field edit that breaks the transactional/acks invariant.
        let mut config = ProducerConfig::new().with_transactional_id("txn-1");
        config.acks = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn validate_rejects_out_of_range_timeouts() {
        let mut config = ProducerConfig::new();
        config.delivery_timeout_ms = 0;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("delivery_timeout_ms"), "{err}");

        let mut config = ProducerConfig::new();
        config.delivery_timeout_ms = MAX_DELIVERY_TIMEOUT_MS + 1;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("delivery_timeout_ms"), "{err}");

        let mut config = ProducerConfig::new();
        config.timeout_ms = 0;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("timeout_ms"), "{err}");

        let mut config = ProducerConfig::new();
        config.transaction_timeout_ms = 0;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("transaction_timeout_ms"), "{err}");

        let mut config = ProducerConfig::new();
        config.linger_ms = i32::MAX as u64 + 1;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("linger_ms"), "{err}");
    }
}
