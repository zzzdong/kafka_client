//! Internal consumer types — shared between the background orchestrator and the
//! public `Consumer` facade.
//!
//! The delivery path is pull-based: the facade sends a [`ConsumerCommand::Poll`]
//! and the orchestrator answers it with at most `max_records` records. This
//! removes the internal record queue entirely, so a `seek()` can invalidate
//! pending data deterministically and a poll can never return more records than
//! `max_poll_records`.

use bytes::Bytes;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::oneshot;

use crate::error::Result;
use crate::protocol::{FetchRequest, FetchResponse};
use kafka_client_protocol::RecordBatch;

// ---------------------------------------------------------------------------
// Modes
// ---------------------------------------------------------------------------
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConsumerMode {
    /// No consumer group — fetch all assigned partitions directly
    Direct,
    /// Consumer group — join/sync + heartbeat + commit
    Group,
}

// ---------------------------------------------------------------------------
// Commands sent via mpsc to the background orchestrator
// ---------------------------------------------------------------------------
pub(crate) enum ConsumerCommand {
    /// Subscribe to topics (group mode: join group; direct mode: get all partitions)
    /// `reply` is resolved when partition assignment and offset initialization complete.
    Subscribe {
        topics: Vec<String>,
        reply: Option<oneshot::Sender<Result<()>>>,
    },
    /// Manually assign specific partitions (direct mode only)
    /// `reply` is resolved when offset initialization completes.
    Assign {
        topic: String,
        partitions: Vec<i32>,
        reply: Option<oneshot::Sender<Result<()>>>,
    },
    /// Set the next fetch offset of a partition.
    ///
    /// A `reply` (used by `seek_and_wait`) is resolved once the in-flight fetch
    /// for that partition has been invalidated and its buffered records dropped.
    /// A negative offset is rejected.
    Seek {
        topic: String,
        partition: i32,
        offset: i64,
        reply: Option<oneshot::Sender<Result<()>>>,
    },
    /// Ask for up to `max_records` records.
    ///
    /// * `timeout = None` waits indefinitely.
    /// * `timeout = Some(d)` answers with an empty vector after `d`.
    Poll {
        max_records: usize,
        timeout: Option<Duration>,
        reply: oneshot::Sender<Result<Vec<ConsumerRecord>>>,
    },
    /// Non-blocking poll: answer immediately from the local buffers (or with an
    /// empty batch), without waiting for data or network I/O.
    TryPoll {
        max_records: usize,
        reply: oneshot::Sender<Result<Vec<ConsumerRecord>>>,
    },
    /// Commit current (delivered) offsets (group mode only)
    Commit { reply: oneshot::Sender<Result<()>> },
    /// Get the next fetch offset for a partition
    GetOffset {
        topic: String,
        partition: i32,
        reply: oneshot::Sender<Result<Option<i64>>>,
    },
    /// Set the next fetch offset for a partition (internal use / fast-forward)
    SetOffset {
        topic: String,
        partition: i32,
        offset: i64,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Send a heartbeat (group mode only)
    Heartbeat { reply: oneshot::Sender<Result<()>> },
    /// Leave the consumer group
    Leave { reply: oneshot::Sender<Result<()>> },
    /// Get current partition assignment
    GetAssignment {
        reply: oneshot::Sender<Result<HashMap<String, Vec<i32>>>>,
    },
    /// Get the group's current generation and member id (for transactional
    /// offset commits).
    GetGroupMetadata {
        reply: oneshot::Sender<Result<(i32, String)>>,
    },
    /// Shutdown the background task. When `done` is set it is resolved after
    /// the final offset commit, group leave, fetch-session close and task
    /// teardown have completed.
    Shutdown { done: Option<oneshot::Sender<()>> },
    /// Unsubscribe from all topics (direct mode: clear assignment;
    /// group mode: also leave the group)
    Unsubscribe { reply: oneshot::Sender<Result<()>> },
}

// ---------------------------------------------------------------------------
// Fetch parameters
// ---------------------------------------------------------------------------
#[derive(Debug, Clone)]
pub(crate) struct FetchParams {
    pub timeout_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub partition_max_bytes: i32,
    /// 0 = read_uncommitted, 1 = read_committed (FetchRequest v4+).
    pub isolation_level: i8,
}

// ---------------------------------------------------------------------------
// Fetch pipeline messages
// ---------------------------------------------------------------------------

/// A fetch request handed to the background fetch manager.
pub(crate) struct FetchRequestTask {
    /// Unique id of this request; the response is reported back under this id so
    /// per-partition request epochs can be validated.
    pub id: u64,
    pub broker: SocketAddr,
    pub request: FetchRequest,
}

/// Result of a single fetch request handed back to the orchestrator.
pub(crate) struct FetchOutcome {
    pub id: u64,
    pub broker: SocketAddr,
    pub result: Result<FetchResponse>,
}

// ---------------------------------------------------------------------------
// Record types
// ---------------------------------------------------------------------------
#[derive(Debug, Clone)]
pub struct Header {
    pub key: String,
    pub value: Bytes,
}

#[derive(Debug, Clone)]
pub struct ConsumerRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    /// Record key, or `None` when the record was produced without a key.
    pub key: Option<Bytes>,
    /// Record value.
    ///
    /// `Some(bytes)` is a normal value; `None` is a **tombstone** (the record
    /// was produced with a null value, which Kafka encodes as a `-1` length).
    /// A tombstone is distinct from `Some(Bytes::new())`, which is a
    /// zero-length value (encoded with length `0`). Compaction uses tombstones
    /// to delete older values for the same key.
    pub value: Option<Bytes>,
    /// Record headers. Unlike the record value, a header value is always
    /// exposed as bytes (`None` on the wire is surfaced as empty bytes for
    /// backwards compatibility).
    pub headers: Vec<Header>,
}

// ---------------------------------------------------------------------------
// Pipelining types
// ---------------------------------------------------------------------------

/// Cursor over a single RecordBatch, consuming records one at a time.
pub(crate) struct RecordBatchCursor {
    topic: String,
    partition: i32,
    base_offset: i64,
    /// First offset the caller asked for; records below it belong to the same
    /// batch but were already consumed (e.g. after a mid-batch seek or a
    /// committed offset), so they must not be yielded again.
    min_offset: i64,
    first_timestamp: i64,
    records: std::vec::IntoIter<kafka_client_protocol::Record>,
}

impl RecordBatchCursor {
    pub(crate) fn new(topic: String, partition: i32, batch: RecordBatch, min_offset: i64) -> Self {
        Self {
            base_offset: batch.base_offset,
            min_offset,
            first_timestamp: batch.first_timestamp,
            records: batch.records.into_iter(),
            topic,
            partition,
        }
    }

    pub(crate) fn next(&mut self) -> Option<ConsumerRecord> {
        loop {
            let rec = self.records.next()?;
            let offset = self.base_offset + rec.offset_delta as i64;
            if offset < self.min_offset {
                continue;
            }
            return Some(ConsumerRecord {
                topic: self.topic.clone(),
                partition: self.partition,
                offset,
                timestamp: self.first_timestamp + rec.timestamp_delta,
                key: rec.key,
                // Preserve the null/empty distinction end to end: a record
                // decoded with `value = None` is a tombstone, while
                // `Some(Bytes::new())` is an empty value.
                value: rec.value,
                headers: rec
                    .headers
                    .into_iter()
                    .map(|h| Header {
                        key: h.key,
                        value: h.value.unwrap_or_default(),
                    })
                    .collect(),
            });
        }
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.records.as_slice().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_client_protocol::{Record, RecordBatch};

    fn batch_with_offsets(base: i64, count: i32) -> RecordBatch {
        let mut batch = RecordBatch::new(base);
        for i in 0..count {
            batch.add_record(Record::new(i, 0).with_value(Bytes::from(vec![i as u8])));
        }
        batch
    }

    #[test]
    fn cursor_skips_records_before_requested_offset() {
        let batch = batch_with_offsets(100, 3);
        let mut cursor = RecordBatchCursor::new("topic".to_string(), 0, batch, 101);

        assert_eq!(cursor.next().expect("record 101").offset, 101);
        assert_eq!(cursor.next().expect("record 102").offset, 102);
        assert!(cursor.next().is_none());
    }

    #[test]
    fn cursor_starts_at_base_offset_when_requested_at_batch_start() {
        let batch = batch_with_offsets(100, 2);
        let mut cursor = RecordBatchCursor::new("topic".to_string(), 0, batch, 100);

        assert_eq!(cursor.next().expect("record 100").offset, 100);
        assert_eq!(cursor.next().expect("record 101").offset, 101);
    }

    #[test]
    fn exhausted_cursor_reports_completion() {
        let batch = batch_with_offsets(0, 1);
        let mut cursor = RecordBatchCursor::new("t".to_string(), 0, batch, 0);
        assert!(!cursor.is_exhausted());
        assert!(cursor.next().is_some());
        assert!(cursor.is_exhausted());
    }

    #[test]
    fn cursor_preserves_tombstone_versus_empty_value() {
        let mut batch = RecordBatch::new(0);
        // A record with no value at all (null value on the wire) ...
        batch.add_record(Record::new(0, 0).with_key(Bytes::from_static(b"k")));
        // ... and a record with an explicit zero-length value.
        batch.add_record(
            Record::new(1, 0)
                .with_key(Bytes::from_static(b"k"))
                .with_value(Bytes::new()),
        );
        let mut cursor = RecordBatchCursor::new("t".to_string(), 0, batch, 0);

        let tombstone = cursor.next().expect("tombstone");
        assert_eq!(tombstone.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(tombstone.value, None, "null value must stay None");

        let empty = cursor.next().expect("empty value");
        assert_eq!(empty.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(
            empty.value,
            Some(Bytes::new()),
            "zero-length value must stay Some(empty)"
        );
    }
}
