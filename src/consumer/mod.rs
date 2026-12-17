//! Consumer — high-level Kafka message consumer.
//!
//! # Architecture
//!
//! ```text
//! Consumer (public facade, pull-based)
//!   └── cmd_tx → ConsumerOrchestrator (single tokio background task)
//!         ├── [group_id == None] Direct mode: fetch all partitions from metadata
//!         ├── [group_id == Some] Group mode: join/sync/heartbeat/commit
//!         ├── Fetcher: incremental fetch sessions (KIP-227), per-broker fetch
//!         │            requests, read-committed filtering, retry backoff
//!         ├── Positions: fetch vs delivered offsets
//!         └── GroupSession: commit / heartbeat / leave RPCs
//! ```
//!
//! Both modes share the same fetch pipeline; only partition assignment and
//! offset initialization differ.
//!
//! # Modules
//!
//! * [`orchestrator`] — event loop, commands, assignment lifecycle, shutdown
//! * [`fetcher`] — fetch scheduling, response processing, background fetch tasks
//! * [`fetch_state`] — buffered cursors, redelivery buffer, stalled partitions
//! * [`delivery`] — poll/reply hand-off that never loses records on cancellation
//! * [`epochs`] — assignment generation / per-partition request epochs
//! * [`fetch_session`] — KIP-227 incremental fetch session state machine
//! * [`read_committed`] — aborted-transaction tracking / filtering (KIP-98)
//! * [`positions`] — fetch/delivered position tracking and offset initialization
//! * [`group_rpc`] — group commit / heartbeat / leave RPC glue
//! * [`group_coordinator`] — join/sync protocol actor and heartbeat loop
//! * [`poll_state`] — `max.poll.interval` state machine
//! * [`backoff`] — exponential retry backoff

mod assignor;
mod backoff;
mod config;
mod delivery;
mod epochs;
mod fetch_session;
mod fetch_state;
mod fetcher;
mod group_coordinator;
mod group_rpc;
mod handles;
mod orchestrator;
mod poll_state;
mod positions;
mod read_committed;
mod types;
mod util;

// Re-export public API types
pub use config::{AutoOffsetReset, ConsumerConfig, IsolationLevel, PartitionAssignmentStrategy};
pub use handles::{GroupHandle, OffsetHandle};
pub use types::ConsumerRecord;

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use crate::cluster::ClusterClient;
use crate::consumer::orchestrator::spawn_consumer_task;
use crate::consumer::positions::validate_seek_offset;
use crate::error::{KafkaError, Result};

/// Upper bound for the facade-side `try_poll` round trip. The background task
/// answers from local buffers without network I/O; if it is busy with an inline
/// RPC, `try_poll` returns "no data" instead of blocking the caller.
const TRY_POLL_FACADE_TIMEOUT: Duration = Duration::from_millis(20);

/// Upper bound for consumer timeouts that are sent to the broker as `i32`
/// milliseconds (or converted with `as i32` internally).
const MAX_BROKER_TIMEOUT_MS: u128 = i32::MAX as u128;

/// Validate one duration that is transmitted as `i32` milliseconds.
fn validate_timeout_ms(name: &str, value: Duration) -> Result<()> {
    let millis = value.as_millis();
    if millis == 0 {
        return Err(KafkaError::InvalidConfiguration(format!(
            "{name} must be at least 1 ms (got {value:?})"
        )));
    }
    validate_timeout_upper_bound_ms(name, value)
}

/// Validate the upper bound of one duration that is transmitted as `i32`
/// milliseconds. Zero is allowed: `max_wait = 0` disables fetch long-polling
/// (the broker answers immediately), and `auto_commit_interval = 0` is valid
/// when auto-commit is inactive (direct mode or `auto_commit = false`).
fn validate_timeout_upper_bound_ms(name: &str, value: Duration) -> Result<()> {
    let millis = value.as_millis();
    if millis > MAX_BROKER_TIMEOUT_MS {
        return Err(KafkaError::InvalidConfiguration(format!(
            "{name} must fit in i32 milliseconds (max {MAX_BROKER_TIMEOUT_MS} ms, got {millis} ms)"
        )));
    }
    Ok(())
}

impl ConsumerConfig {
    /// Validate this configuration before constructing a consumer.
    ///
    /// [`Client::consumer`](crate::Client::consumer) and
    /// [`Client::consumer_default`](crate::Client::consumer_default) call this
    /// before spawning the background task; an invalid configuration fails
    /// with [`KafkaError::InvalidConfiguration`] instead of panicking or
    /// wedging the consumer. The same check is available to callers that want
    /// to validate a configuration up front.
    ///
    /// # Rules
    ///
    /// * `group_id`: when set, must be a non-empty string.
    /// * `max_poll_records` must be greater than zero.
    /// * `auto_commit_interval` must fit in `i32::MAX` ms; when auto-commit is
    ///   actually active (group mode with `auto_commit = true`) it must also be
    ///   at least 1 ms because it drives a `tokio::time::interval`. In direct
    ///   mode or with `auto_commit = false` the interval is not used and zero
    ///   is accepted.
    /// * `min_bytes >= 0`, `max_bytes > 0`, `partition_max_bytes > 0`.
    /// * `max_wait` must fit in `i32::MAX` ms; `0` is valid and disables fetch
    ///   long-polling (the broker returns immediately).
    /// * `max_poll_interval`, `session_timeout`, `rebalance_timeout` and
    ///   `heartbeat_interval` must be between 1 ms and `i32::MAX` ms, so the
    ///   broker-facing `i32` millisecond fields cannot overflow.
    /// * In group mode, `heartbeat_interval` must be shorter than
    ///   `session_timeout` (Kafka requires it; otherwise the member can be
    ///   evicted before its first heartbeat).
    /// * `retries >= 0`; `retry_backoff` must be between 1 ms and
    ///   `i32::MAX` ms so retry scheduling cannot overflow.
    ///
    /// `isolation_level` is a closed enum (`ReadUncommitted` / `ReadCommitted`),
    /// so an invalid isolation level cannot be expressed.
    pub fn validate(&self) -> Result<()> {
        if let Some(group_id) = self.group_id.as_deref()
            && group_id.is_empty()
        {
            return Err(KafkaError::InvalidConfiguration(
                "group_id must not be empty; use None for a direct-mode consumer".into(),
            ));
        }
        if self.max_poll_records == 0 {
            return Err(KafkaError::InvalidConfiguration(
                "max_poll_records must be greater than zero".into(),
            ));
        }
        // The auto-commit interval only needs a positive period when the
        // interval is actually created: group mode with auto-commit enabled.
        // Direct mode and `auto_commit = false` accept 0; the upper bound is
        // always enforced so retry/interval scheduling cannot overflow.
        if self.auto_commit && self.group_id.is_some() {
            validate_timeout_ms("auto_commit_interval", self.auto_commit_interval)?;
        } else {
            validate_timeout_upper_bound_ms("auto_commit_interval", self.auto_commit_interval)?;
        }
        if self.min_bytes < 0 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "min_bytes must be non-negative (got {})",
                self.min_bytes
            )));
        }
        if self.max_bytes <= 0 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "max_bytes must be greater than zero (got {})",
                self.max_bytes
            )));
        }
        if self.partition_max_bytes <= 0 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "partition_max_bytes must be greater than zero (got {})",
                self.partition_max_bytes
            )));
        }
        // max_wait = 0 is a valid Kafka configuration: no long-polling, the
        // broker returns immediately. Only the i32 millisecond bound applies.
        validate_timeout_upper_bound_ms("max_wait", self.max_wait)?;
        validate_timeout_ms("max_poll_interval", self.max_poll_interval)?;
        validate_timeout_ms("session_timeout", self.session_timeout)?;
        validate_timeout_ms("rebalance_timeout", self.rebalance_timeout)?;
        validate_timeout_ms("heartbeat_interval", self.heartbeat_interval)?;
        if self.group_id.is_some() && self.heartbeat_interval >= self.session_timeout {
            return Err(KafkaError::InvalidConfiguration(format!(
                "heartbeat_interval ({:?}) must be shorter than session_timeout ({:?})",
                self.heartbeat_interval, self.session_timeout
            )));
        }
        if self.retries < 0 {
            return Err(KafkaError::InvalidConfiguration(format!(
                "retries must be non-negative (got {})",
                self.retries
            )));
        }
        validate_timeout_ms("retry_backoff", self.retry_backoff)?;
        Ok(())
    }
}

// ===========================================================================
// ConsumerStream — auto-closing streaming wrapper
// ===========================================================================

/// What `ConsumerStream` should do when a poll returns an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamAction {
    /// Wait for the next record immediately (the consumer is recovering, e.g.
    /// after a `max.poll.interval` rejoin).
    Retry,
    /// Back off briefly, then keep waiting.
    RetryAfter(Duration),
    /// The stream cannot continue.
    End,
}

/// Classify a poll error for `ConsumerStream`.
///
/// The stream follows the central [`KafkaError::is_retryable`] policy:
/// retryable errors back off briefly and keep the stream alive; terminal errors
/// (authentication/authorization, invalid configuration, protocol decode,
/// non-retriable broker rejections, ...) end it. Two documented
/// context-specific refinements apply on top of the central policy:
///
/// * [`KafkaError::RebalanceRequired`] retries immediately (the coordinator is
///   already rejoining; a rebalance is not an error for the stream);
/// * [`KafkaError::NoOffsetStored`] waits briefly instead of ending the stream,
///   because `auto.offset.reset = none` must not look like EOF (a concurrent
///   seek/commit can still give the partition a position);
/// * [`KafkaError::ConnectionClosed`] ends the stream: at the consumer facade
///   this variant means the background consumer task has terminated, not that
///   a broker socket dropped (broker disconnects surface as retryable
///   fetch/group errors inside the task).
fn stream_error_action(error: &KafkaError) -> StreamAction {
    match error {
        KafkaError::RebalanceRequired => StreamAction::Retry,
        KafkaError::NoOffsetStored => StreamAction::RetryAfter(Duration::from_millis(200)),
        KafkaError::ConnectionClosed => StreamAction::End,
        _ if error.is_retryable() => StreamAction::RetryAfter(Duration::from_millis(50)),
        _ => StreamAction::End,
    }
}

/// A streaming wrapper that yields individual [`ConsumerRecord`] values.
///
/// The consumer's background task is automatically shut down when dropped.
///
/// Each record is fetched from the background task individually, so the
/// committed position advances only for records that were actually yielded.
/// Retryable errors ([`KafkaError::is_retryable`]), plus the documented
/// `RebalanceRequired` / `NoOffsetStored` refinements, are retried instead of
/// ending the stream; terminal errors or a terminated background task make
/// [`recv`](Self::recv) return `None`.
pub struct ConsumerStream {
    cmd_tx: mpsc::UnboundedSender<types::ConsumerCommand>,
}

impl ConsumerStream {
    /// Receive the next record.
    ///
    /// Returns `None` once the background consumer task has terminated or an
    /// unrecoverable error occurred.
    pub async fn recv(&mut self) -> Option<ConsumerRecord> {
        loop {
            let (tx, rx) = oneshot::channel();
            self.cmd_tx
                .send(types::ConsumerCommand::Poll {
                    max_records: 1,
                    timeout: None,
                    reply: tx,
                })
                .ok()?;
            match rx.await {
                Ok(Ok(records)) => {
                    if let Some(record) = records.into_iter().next() {
                        return Some(record);
                    }
                    // An empty poll is not EOF: keep waiting for the next record.
                }
                Ok(Err(error)) => match stream_error_action(&error) {
                    StreamAction::Retry => continue,
                    StreamAction::RetryAfter(delay) => {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    StreamAction::End => {
                        tracing::warn!("ConsumerStream stopping: {error}");
                        return None;
                    }
                },
                Err(_) => return None,
            }
        }
    }
}

impl Drop for ConsumerStream {
    fn drop(&mut self) {
        let _ = self
            .cmd_tx
            .send(types::ConsumerCommand::Shutdown { done: None });
    }
}

// ===========================================================================
// Consumer (unified facade)
// ===========================================================================
pub struct Consumer {
    cmd_tx: mpsc::UnboundedSender<types::ConsumerCommand>,
    offset_handle: handles::OffsetHandle,
    group_handle: handles::GroupHandle,
    is_group: bool,
    max_poll_records: usize,
}

impl Consumer {
    /// Create a consumer and start its background task.
    ///
    /// Validates `config` first; see [`ConsumerConfig::validate`] for the
    /// rules. Returns [`KafkaError::InvalidConfiguration`] for an invalid
    /// configuration without spawning a task.
    pub(crate) fn new(cluster: Arc<ClusterClient>, config: ConsumerConfig) -> Result<Self> {
        config.validate()?;
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();

        let is_group = config.group_id.is_some();
        let max_poll_records = config.max_poll_records.max(1);

        spawn_consumer_task(cluster, config, cmd_rx);

        let cmd_tx_clone = cmd_tx.clone();
        Ok(Self {
            cmd_tx,
            offset_handle: handles::OffsetHandle {
                cmd_tx: cmd_tx_clone.clone(),
            },
            group_handle: handles::GroupHandle {
                cmd_tx: cmd_tx_clone,
            },
            is_group,
            max_poll_records,
        })
    }

    /// Subscribe to topics.
    ///
    /// In **group mode** (non-empty `group_id`), this triggers a consumer group
    /// join to receive partition assignments from the group coordinator.
    ///
    /// In **direct mode** (empty `group_id`), this fetches all partitions of
    /// the given topics from the cluster metadata and starts consuming them.
    ///
    /// This method blocks until partition assignment and offset initialization
    /// are complete. In group mode, this may take up to the rebalance timeout.
    /// Offset initialization failures (for example ListOffsets errors, or a
    /// committed-offset lookup failure) are returned as an error instead of
    /// being silently treated as "no offsets".
    pub async fn subscribe(&mut self, topics: Vec<String>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::Subscribe {
                topics,
                reply: Some(tx),
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Manually assign specific partitions to consume (direct mode only).
    ///
    /// This is the direct-mode equivalent of `subscribe()`, giving you
    /// fine-grained control over which topic-partitions to consume.
    ///
    /// This method blocks until offset initialization completes.
    pub async fn assign(&mut self, topic: impl Into<String>, partitions: Vec<i32>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::Assign {
                topic: topic.into(),
                partitions,
                reply: Some(tx),
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Seek to a specific offset for a partition.
    ///
    /// The seek is applied asynchronously: the background task bumps the
    /// partition's request epoch (so in-flight fetch responses for the old
    /// position are discarded) and drops any buffered records of that partition.
    /// Use [`seek_and_wait`](Self::seek_and_wait) when you need to wait until the
    /// invalidation has happened before issuing the next `poll()`.
    ///
    /// The delivered position of the partition is set to `offset` as well, so a
    /// subsequent commit publishes the seek position; seeking backwards lowers
    /// the committed position accordingly.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::InvalidConfiguration`] for a negative offset.
    pub async fn seek(&self, topic: impl Into<String>, partition: i32, offset: i64) -> Result<()> {
        validate_seek_offset(offset)?;
        self.cmd_tx
            .send(types::ConsumerCommand::Seek {
                topic: topic.into(),
                partition,
                offset,
                reply: None,
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        Ok(())
    }

    /// Seek and wait until the seek has been acknowledged by the background task.
    ///
    /// Once this returns, any fetch response or buffered record for the
    /// partition that was produced *before* the seek is invalidated: the next
    /// `poll()` can only return records at or after `offset`. This is the
    /// deterministic variant of [`seek`](Self::seek) (which stays
    /// fire-and-forget for compatibility).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::InvalidConfiguration`] for a negative offset.
    pub async fn seek_and_wait(
        &self,
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        validate_seek_offset(offset)?;
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::Seek {
                topic: topic.into(),
                partition,
                offset,
                reply: Some(tx),
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Unsubscribe from all topics.
    ///
    /// In **direct mode**, this clears all partition assignments and offsets.
    /// In **group mode**, this also sends a LeaveGroup request and stops the
    /// heartbeat loop.
    ///
    /// After `unsubscribe()`, you can call `subscribe()` or `assign()` again
    /// to start consuming different topics.
    pub async fn unsubscribe(&mut self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::Unsubscribe { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Wait for the next batch of records.
    ///
    /// The first call also starts the fetch pipeline. At most
    /// `max_poll_records` (from [`ConsumerConfig`]) records are returned by a
    /// single call, and a call returns as soon as at least one record is
    /// available. Records of the same partition are always returned in offset
    /// order; across partitions the starting partition rotates between polls so
    /// no partition is starved when `max_poll_records` is small.
    ///
    /// A cancelled poll future never loses records: records are marked
    /// delivered (and therefore committed) only after the reply reached the
    /// caller, and a poll dropped mid-flight leaves the records buffered for the
    /// next poll.
    ///
    /// # `max.poll.interval`
    ///
    /// In group mode, if more than `max_poll_interval` (default 5 minutes)
    /// elapsed since the previous poll, the consumer voluntarily leaves the
    /// group and starts rejoining. This call then returns
    /// [`KafkaError::RebalanceRequired`]; the next `poll()` waits for the fresh
    /// assignment and resumes transparently. Heartbeats keep running while the
    /// application is not polling, exactly like the official clients, so the
    /// broker does not see the member as dead.
    ///
    /// # Errors
    ///
    /// * [`KafkaError::ConnectionClosed`] if the background consumer task has
    ///   terminated.
    /// * [`KafkaError::RebalanceRequired`] when `max.poll.interval` was
    ///   exceeded (see above).
    /// * [`KafkaError::NoOffsetStored`] if `auto.offset.reset = none` and a
    ///   partition has no valid position.
    pub async fn poll(&mut self) -> Result<Vec<ConsumerRecord>> {
        self.poll_records(None).await
    }

    /// Poll with a timeout.
    ///
    /// Waits up to `timeout` for records; returns an empty `Vec` on timeout.
    /// The timeout is enforced on both sides: the background task answers with
    /// an empty batch at the deadline, and the facade also caps the wait with a
    /// local timer, so `poll_timeout` returns within `timeout` even if the
    /// background task is busy with an inline broker RPC. Records that were not
    /// handed over before the deadline stay buffered and are returned by the
    /// next poll.
    ///
    /// The `max_poll_records` cap, partition ordering and `max.poll.interval`
    /// semantics are the same as for [`poll`](Self::poll).
    ///
    /// # Errors
    ///
    /// Same as [`poll`](Self::poll); in particular
    /// [`KafkaError::ConnectionClosed`] if the background consumer task has
    /// terminated.
    pub async fn poll_timeout(&mut self, timeout: Duration) -> Result<Vec<ConsumerRecord>> {
        match tokio::time::timeout(timeout, self.poll_records(Some(timeout))).await {
            Ok(result) => result,
            Err(_) => Ok(Vec::new()),
        }
    }

    /// Non-blocking poll: returns immediately with whatever is buffered.
    ///
    /// The background task answers from its local buffers only (no waiting for
    /// data, no network I/O); a short facade-side cap keeps the call
    /// non-blocking even if the task is busy with an inline broker RPC, in
    /// which case an empty `Vec` is returned. Returns an empty `Vec` if no data
    /// is currently buffered; this does NOT indicate a closed connection — use
    /// [`poll`](Self::poll) to distinguish "no data" from "consumer
    /// terminated". The `max_poll_records` cap applies here as well.
    ///
    /// The first `try_poll()` also starts the fetch pipeline in the background;
    /// data may arrive after it returns and is then available to the next
    /// `try_poll()` / `poll()`.
    pub async fn try_poll(&mut self) -> Result<Vec<ConsumerRecord>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::TryPoll {
                max_records: self.max_poll_records,
                reply: tx,
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        match tokio::time::timeout(TRY_POLL_FACADE_TIMEOUT, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(KafkaError::ConnectionClosed),
            Err(_) => Ok(Vec::new()),
        }
    }

    async fn poll_records(&mut self, timeout: Option<Duration>) -> Result<Vec<ConsumerRecord>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::Poll {
                max_records: self.max_poll_records,
                timeout,
                reply: tx,
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Close the consumer.
    ///
    /// Waits until the background task has finished its shutdown sequence:
    ///
    /// 1. a final commit of the delivered positions (group mode with
    ///    auto-commit enabled),
    /// 2. a LeaveGroup request so the group rebalances immediately,
    /// 3. closing fetch sessions with a final epoch,
    /// 4. stopping the fetch manager and group coordinator tasks.
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the task was already gone or
    /// its shutdown acknowledgement was lost.
    pub async fn close(&self) -> Result<()> {
        let (done_tx, done_rx) = oneshot::channel();
        self.cmd_tx
            .send(types::ConsumerCommand::Shutdown {
                done: Some(done_tx),
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        done_rx.await.map_err(|_| KafkaError::ConnectionClosed)
    }

    /// Access offset management handle.
    ///
    /// Every handle method returns a [`Result`]: once this consumer's
    /// background task has terminated, `get`/`set`/`commit` return
    /// [`KafkaError::ConnectionClosed`] instead of `None`, a silent no-op or a
    /// default value. A rejected request (for example a negative offset passed
    /// to [`OffsetHandle::set`]) is reported as an error as well.
    pub fn offsets(&self) -> &OffsetHandle {
        &self.offset_handle
    }

    /// Access group coordination handle.
    ///
    /// Query methods ([`GroupHandle::assignment`],
    /// [`GroupHandle::generation`], [`GroupHandle::member_id`]) and
    /// [`GroupHandle::heartbeat`]/[`GroupHandle::leave`]/[`GroupHandle::commit`]
    /// return a [`Result`], so a terminated consumer or a failed group RPC is
    /// observable instead of looking like an empty assignment, generation `0`
    /// or an empty member id.
    pub fn group(&self) -> &GroupHandle {
        &self.group_handle
    }

    /// Whether this consumer is in group mode.
    pub fn is_group(&self) -> bool {
        self.is_group
    }

    /// Convert this consumer into a streaming interface that yields individual
    /// [`ConsumerRecord`] values, one at a time.
    ///
    /// The returned [`ConsumerStream`] shuts down the background task
    /// automatically when dropped.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let mut stream = consumer.into_stream();
    /// while let Some(record) = stream.recv().await {
    ///     println!("Got offset: {}", record.offset);
    /// }
    /// ```
    pub fn into_stream(self) -> ConsumerStream {
        ConsumerStream {
            cmd_tx: self.cmd_tx.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{KafkaErrorCode, ProtocolFailureKind};
    use std::io;

    #[test]
    fn stream_keeps_waiting_on_recoverable_errors() {
        assert_eq!(
            stream_error_action(&KafkaError::RebalanceRequired),
            StreamAction::Retry,
            "a rebalance must not end the stream"
        );
        assert!(matches!(
            stream_error_action(&KafkaError::NoOffsetStored),
            StreamAction::RetryAfter(_)
        ));
        assert!(matches!(
            stream_error_action(&KafkaError::RequestTimeout),
            StreamAction::RetryAfter(_)
        ));
        // Retriable broker codes follow the central policy.
        assert!(matches!(
            stream_error_action(&KafkaError::GroupError {
                group_id: "g".into(),
                error: KafkaErrorCode::REBALANCE_IN_PROGRESS,
            }),
            StreamAction::RetryAfter(_)
        ));
        assert!(matches!(
            stream_error_action(&KafkaError::GroupError {
                group_id: "g".into(),
                error: KafkaErrorCode::NOT_COORDINATOR,
            }),
            StreamAction::RetryAfter(_)
        ));
        // Transient transport failures (connection reset, timeout) keep the
        // stream alive instead of terminating it.
        assert!(matches!(
            stream_error_action(&KafkaError::io(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "reset"
            ))),
            StreamAction::RetryAfter(_)
        ));
        assert!(matches!(
            stream_error_action(&KafkaError::protocol_kind(
                ProtocolFailureKind::Framing,
                "short frame"
            )),
            StreamAction::RetryAfter(_)
        ));
    }

    #[test]
    fn stream_ends_on_unrecoverable_errors() {
        // Context-specific exception: at the consumer facade `ConnectionClosed`
        // means the background task terminated.
        assert_eq!(
            stream_error_action(&KafkaError::ConnectionClosed),
            StreamAction::End
        );
        // A terminal fetch error is a structured broker-layer error whose code
        // is not retryable.
        assert_eq!(
            stream_error_action(&KafkaError::broker(
                "fetch(t/0)",
                KafkaErrorCode::TOPIC_AUTHORIZATION_FAILED,
                "terminal fetch error; not retried",
            )),
            StreamAction::End
        );
        // Non-retriable group errors end the stream instead of retrying
        // forever.
        assert_eq!(
            stream_error_action(&KafkaError::GroupError {
                group_id: "g".into(),
                error: KafkaErrorCode::GROUP_AUTHORIZATION_FAILED,
            }),
            StreamAction::End
        );
        // Authentication, configuration and protocol decode errors are
        // terminal under the central policy.
        assert_eq!(
            stream_error_action(&KafkaError::AuthenticationFailed("bad".into())),
            StreamAction::End
        );
        assert_eq!(
            stream_error_action(&KafkaError::InvalidConfiguration("bad".into())),
            StreamAction::End
        );
        assert_eq!(
            stream_error_action(&KafkaError::protocol_kind(
                ProtocolFailureKind::Decode,
                "bad response"
            )),
            StreamAction::End
        );
        assert_eq!(
            stream_error_action(&KafkaError::NoOffsetStored),
            StreamAction::RetryAfter(Duration::from_millis(200)),
            "NoOffsetStored keeps waiting rather than ending as EOF"
        );
    }

    #[test]
    fn default_consumer_config_validates() {
        assert!(ConsumerConfig::new().validate().is_ok());
        assert!(ConsumerConfig::new().with_group_id("g").validate().is_ok());
    }

    #[test]
    fn validate_rejects_zero_max_poll_records() {
        let err = ConsumerConfig::new()
            .with_max_poll_records(0)
            .validate()
            .unwrap_err();
        assert!(matches!(err, KafkaError::InvalidConfiguration(_)));
        assert!(err.to_string().contains("max_poll_records"), "{err}");
    }

    #[test]
    fn validate_rejects_zero_or_overflowing_durations() {
        let cases: Vec<(ConsumerConfig, &str)> = vec![
            (
                ConsumerConfig::new().with_max_poll_interval(Duration::ZERO),
                "max_poll_interval",
            ),
            (
                ConsumerConfig::new().with_session_timeout(Duration::ZERO),
                "session_timeout",
            ),
            (
                ConsumerConfig::new().with_rebalance_timeout(Duration::ZERO),
                "rebalance_timeout",
            ),
            (
                ConsumerConfig::new().with_heartbeat_interval(Duration::ZERO),
                "heartbeat_interval",
            ),
            (
                ConsumerConfig::new().with_max_wait(Duration::from_millis(i32::MAX as u64 + 1)),
                "max_wait",
            ),
            (
                ConsumerConfig::new()
                    .with_session_timeout(Duration::from_millis(i32::MAX as u64 + 1)),
                "session_timeout",
            ),
            (
                // Auto-commit interval zero is only rejected when the interval
                // is actually used (group mode + auto_commit = true).
                ConsumerConfig::new()
                    .with_group_id("g")
                    .with_auto_commit_interval(Duration::ZERO),
                "auto_commit_interval",
            ),
            (
                ConsumerConfig::new()
                    .with_auto_commit_interval(Duration::from_millis(i32::MAX as u64 + 1)),
                "auto_commit_interval",
            ),
            (
                ConsumerConfig::new().with_retry_backoff(Duration::ZERO),
                "retry_backoff",
            ),
            (
                ConsumerConfig::new()
                    .with_retry_backoff(Duration::from_millis(i32::MAX as u64 + 1)),
                "retry_backoff",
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
    fn validate_allows_zero_max_wait_and_inactive_auto_commit_interval() {
        // max_wait = 0 disables fetch long-polling (valid Kafka config), and an
        // unused auto_commit_interval may be zero in direct mode...
        let direct = ConsumerConfig::new()
            .with_max_wait(Duration::ZERO)
            .with_auto_commit_interval(Duration::ZERO);
        assert!(
            direct.validate().is_ok(),
            "direct mode accepts max_wait = 0 and auto_commit_interval = 0"
        );
        // ...or in group mode with auto-commit disabled.
        let group_no_auto = ConsumerConfig::new()
            .with_group_id("g")
            .with_auto_commit(false)
            .with_auto_commit_interval(Duration::ZERO)
            .with_max_wait(Duration::ZERO);
        assert!(
            group_no_auto.validate().is_ok(),
            "group mode with auto_commit = false accepts a zero auto_commit_interval"
        );
        // Group mode with auto-commit enabled still requires >= 1 ms.
        let group_auto = ConsumerConfig::new()
            .with_group_id("g")
            .with_auto_commit(true)
            .with_auto_commit_interval(Duration::ZERO);
        let err = group_auto.validate().unwrap_err();
        assert!(err.to_string().contains("auto_commit_interval"), "{err}");
        assert!(matches!(err, KafkaError::InvalidConfiguration(_)));

        // Upper bounds still apply regardless of mode.
        let overflow = Duration::from_millis(i32::MAX as u64 + 1);
        let direct_overflow = ConsumerConfig::new()
            .with_auto_commit(false)
            .with_auto_commit_interval(overflow);
        let err = direct_overflow.validate().unwrap_err();
        assert!(err.to_string().contains("auto_commit_interval"), "{err}");
        let wait_overflow = ConsumerConfig::new().with_max_wait(overflow);
        let err = wait_overflow.validate().unwrap_err();
        assert!(err.to_string().contains("max_wait"), "{err}");

        // The maximum encodable max_wait is accepted; only overflow is rejected.
        assert!(
            ConsumerConfig::new()
                .with_max_wait(Duration::from_millis(i32::MAX as u64))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn validate_rejects_invalid_fetch_sizes_and_group_settings() {
        let cases: Vec<(ConsumerConfig, &str)> = vec![
            (ConsumerConfig::new().with_min_bytes(-1), "min_bytes"),
            (ConsumerConfig::new().with_max_bytes(0), "max_bytes"),
            (
                ConsumerConfig::new().with_partition_max_bytes(0),
                "partition_max_bytes",
            ),
            (ConsumerConfig::new().with_group_id(""), "group_id"),
            (ConsumerConfig::new().with_retries(-1), "retries"),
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
    fn validate_requires_heartbeat_shorter_than_session_timeout_in_group_mode() {
        // Group mode: a heartbeat at/after the session timeout would evict the
        // member before it can heartbeat.
        let config = ConsumerConfig::new()
            .with_group_id("g")
            .with_session_timeout(Duration::from_secs(10))
            .with_heartbeat_interval(Duration::from_secs(10));
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("heartbeat_interval"), "{err}");

        // Direct mode does not use the heartbeat loop, so the same values are
        // accepted there.
        let direct = ConsumerConfig::new()
            .with_session_timeout(Duration::from_secs(10))
            .with_heartbeat_interval(Duration::from_secs(10));
        assert!(direct.validate().is_ok());
    }
}
