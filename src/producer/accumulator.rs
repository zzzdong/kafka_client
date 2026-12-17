//! Bounded record accumulator and batch assembly.
//!
//! The accumulator is the producer's in-memory staging area. It owns the
//! central invariant from C-11: **every buffered record has exactly one
//! delivery sender**, because both live in one [`PendingRecord`]. Any path
//! that takes ownership of a record also owns its sender and must resolve it.
//!
//! Two independent limits bound the staging area:
//!
//! * [`BufferBudget`] — a byte budget and a record budget, implemented with
//!   semaphores. Records hold their reservation until their delivery outcome
//!   is reported, so `send`/`send_batch` naturally block (backpressure) while
//!   I/O is outstanding instead of growing without bound.
//! * [`ProducerConfig::batch_size`](super::ProducerConfig::batch_size) — the
//!   *trigger* for an automatic flush, not a hard limit.
//!
//! Draining the accumulator produces [`PartitionChunk`]s: per-partition,
//! wire-size bounded groups of records that can be retried, split on
//! `MESSAGE_TOO_LARGE`, or resolved independently while keeping record ↔
//! sender pairing intact.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::time::Instant;

use tokio::sync::oneshot;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{BufferResource, KafkaError, Result};

use super::retry::delivery_deadline;
use super::{ProducerRecord, RecordMetadata};

/// Final delivery outcome of one record.
pub(crate) type DeliveryResult = Result<RecordMetadata>;

/// The sending half of a per-record delivery channel.
pub(crate) type DeliverySender = oneshot::Sender<DeliveryResult>;

/// Logical Kafka partition key.
pub(crate) type PartitionKey = (String, i32);

/// Bytes accounted for a record in the buffer / batch-size heuristic.
///
/// The constant overhead approximates the wire encoding (length prefixes,
/// timestamp, offset deltas, headers) so a buffer full of tiny records still
/// consumes budget.
pub(crate) fn record_wire_size(record: &ProducerRecord) -> usize {
    // A tombstone (`None`) contributes no value bytes; it is still accounted
    // for by the fixed per-record overhead below.
    record.value.as_ref().map(|v| v.len()).unwrap_or(0)
        + record.key.as_ref().map(|k| k.len()).unwrap_or(0)
        + record
            .headers
            .iter()
            .map(|h| h.key.len() + h.value.len())
            .sum::<usize>()
        + 64
}

/// The permits kept alive by a group of buffered records.
///
/// Permits are released when the last record sharing this reservation resolves
/// (delivery success, delivery error, discard or task cancellation), which is
/// what wakes up blocked `send` calls.
pub(crate) struct Reservation {
    _bytes: OwnedSemaphorePermit,
    _records: OwnedSemaphorePermit,
}

/// Result of a non-blocking reservation attempt.
pub(crate) enum ReserveOutcome {
    /// The requested budget was reserved.
    Reserved(Arc<Reservation>),
    /// The request is valid but the buffer is currently full.
    Full,
}

/// Byte and record budget shared by the accumulator and the I/O tasks.
///
/// Senders reserve before buffering; the reservation travels with the records
/// into the broker tasks and is released on delivery.
pub(crate) struct BufferBudget {
    bytes: Arc<Semaphore>,
    records: Arc<Semaphore>,
    max_bytes: usize,
    max_records: usize,
}

impl BufferBudget {
    /// Create a budget.
    ///
    /// Values are clamped to at least `1` and at most `u32::MAX`, the range
    /// supported by tokio's semaphore permits.
    pub(crate) fn new(max_bytes: usize, max_records: usize) -> Self {
        let max_bytes = max_bytes.clamp(1, u32::MAX as usize);
        let max_records = max_records.clamp(1, u32::MAX as usize);
        Self {
            bytes: Arc::new(Semaphore::new(max_bytes)),
            records: Arc::new(Semaphore::new(max_records)),
            max_bytes,
            max_records,
        }
    }

    /// Bytes currently available (diagnostics and unit tests).
    #[cfg(test)]
    pub(crate) fn available_bytes(&self) -> usize {
        self.bytes.available_permits()
    }

    /// Records currently available (diagnostics and unit tests).
    #[cfg(test)]
    pub(crate) fn available_records(&self) -> usize {
        self.records.available_permits()
    }

    /// Check whether a group can ever fit in the budget.
    ///
    /// Used at command submission so an oversized `send`/`send_batch` fails
    /// fast with [`KafkaError::BufferLimitExceeded`] instead of being queued as a
    /// pending admission that can never be admitted.
    pub(crate) fn check_fits(&self, bytes: usize, records: usize) -> Result<()> {
        self.validate(bytes, records)
    }

    /// Try to reserve `bytes` and `records` without waiting.
    ///
    /// Returns [`KafkaError::BufferLimitExceeded`] when the group can never fit in
    /// the budget (so callers fail fast instead of blocking forever), and
    /// [`ReserveOutcome::Full`] when it would fit but the buffer is currently
    /// occupied by other records.
    pub(crate) fn try_reserve(&self, bytes: usize, records: usize) -> Result<ReserveOutcome> {
        self.validate(bytes, records)?;
        let bytes_permit = match self.bytes.clone().try_acquire_many_owned(bytes as u32) {
            Ok(permit) => permit,
            Err(_) => return Ok(ReserveOutcome::Full),
        };
        let records_permit = match self.records.clone().try_acquire_many_owned(records as u32) {
            Ok(permit) => permit,
            Err(_) => {
                // Roll back the byte reservation by dropping it.
                drop(bytes_permit);
                return Ok(ReserveOutcome::Full);
            }
        };
        Ok(ReserveOutcome::Reserved(Arc::new(Reservation {
            _bytes: bytes_permit,
            _records: records_permit,
        })))
    }

    /// Reserve `bytes` and `records`, waiting for outstanding records to
    /// resolve if the buffer is full.
    ///
    /// The actor itself never blocks on the budget (waiting would deadlock
    /// against its own completion channel); it queues pending sends instead.
    /// This blocking form is kept for budget unit tests.
    #[cfg(test)]
    pub(crate) async fn reserve(&self, bytes: usize, records: usize) -> Result<Arc<Reservation>> {
        self.validate(bytes, records)?;
        // Acquire in a fixed order (bytes then records) so two waiters cannot
        // hold one budget while waiting for the other; outstanding records
        // always release both permits together, so a waiter cannot deadlock.
        let bytes_permit = self
            .bytes
            .clone()
            .acquire_many_owned(bytes as u32)
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        let records_permit = self
            .records
            .clone()
            .acquire_many_owned(records as u32)
            .await
            .map_err(|_| KafkaError::ConnectionClosed)?;
        Ok(Arc::new(Reservation {
            _bytes: bytes_permit,
            _records: records_permit,
        }))
    }

    fn validate(&self, bytes: usize, records: usize) -> Result<()> {
        if bytes > self.max_bytes {
            return Err(KafkaError::BufferLimitExceeded {
                resource: BufferResource::Memory,
                limit: self.max_bytes,
                requested: bytes,
            });
        }
        if records > self.max_records {
            return Err(KafkaError::BufferLimitExceeded {
                resource: BufferResource::Records,
                limit: self.max_records,
                requested: records,
            });
        }
        Ok(())
    }
}

/// A buffered record together with the channel that reports its delivery.
///
/// Record and sender are paired in one struct on purpose: the producer's core
/// invariant is that **every buffered record has exactly one delivery
/// sender**. Paths that take ownership of a record also own its sender, and
/// must either [`succeed`](Self::succeed) or [`fail`](Self::fail) it.
pub(crate) struct PendingRecord {
    pub(crate) record: ProducerRecord,
    pub(crate) delivery: DeliverySender,
    /// When the record entered the producer. Delivery timeout is measured
    /// from this instant, not from the first network attempt.
    pub(crate) enqueued_at: Instant,
    /// Monotonic submission sequence used to attribute failures to flushes.
    pub(crate) enqueue_seq: u64,
    /// Keeps the buffer budget reserved until this record resolves.
    _reservation: Arc<Reservation>,
}

impl PendingRecord {
    pub(crate) fn new(
        record: ProducerRecord,
        delivery: DeliverySender,
        enqueued_at: Instant,
        enqueue_seq: u64,
        reservation: Arc<Reservation>,
    ) -> Self {
        Self {
            record,
            delivery,
            enqueued_at,
            enqueue_seq,
            _reservation: reservation,
        }
    }

    /// Resolve this record as delivered.
    pub(crate) fn succeed(self, metadata: RecordMetadata) {
        // The handle may have been dropped: delivery is still attempted, the
        // outcome is just unobserved. Dropping the sender is then correct.
        let _ = self.delivery.send(Ok(metadata));
    }

    /// Resolve this record as failed.
    pub(crate) fn fail(self, error: &KafkaError) {
        let _ = self.delivery.send(Err(error.clone()));
    }
}

/// A group of records for a single partition, ready to be encoded into one
/// record batch / one ProduceRequest partition entry.
pub(crate) struct PartitionChunk {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) entries: Vec<PendingRecord>,
}

impl PartitionChunk {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn key(&self) -> PartitionKey {
        (self.topic.clone(), self.partition)
    }

    /// Highest submission sequence among the chunk's records.
    ///
    /// Used to attribute a chunk failure to open `flush` waiters: a waiter
    /// that only waits for records submitted earlier must not report an error
    /// that happened to a later record.
    pub(crate) fn max_enqueue_seq(&self) -> u64 {
        self.entries
            .iter()
            .map(|pending| pending.enqueue_seq)
            .max()
            .unwrap_or(0)
    }

    /// Lowest submission sequence among the chunk's records.
    ///
    /// Used to order a partition's buffered chunks against queued direct
    /// sends: whichever was submitted first is dispatched first.
    pub(crate) fn min_enqueue_seq(&self) -> u64 {
        self.entries
            .iter()
            .map(|pending| pending.enqueue_seq)
            .min()
            .unwrap_or(0)
    }

    /// Delivery deadline of the oldest record in the chunk.
    pub(crate) fn deadline(&self, delivery_timeout_ms: u64) -> Instant {
        self.entries
            .iter()
            .map(|pending| delivery_deadline(pending.enqueued_at, delivery_timeout_ms))
            .min()
            .unwrap_or_else(Instant::now)
    }

    /// Clone just the records for a ProduceRequest.
    ///
    /// The chunk keeps ownership of the [`PendingRecord`]s so it can retry
    /// (split) or fail them once the request completes.
    pub(crate) fn wire_records(&self) -> Vec<ProducerRecord> {
        self.entries
            .iter()
            .map(|pending| pending.record.clone())
            .collect()
    }

    /// Resolve every record in the chunk as delivered, deriving each record's
    /// offset from the batch's base offset.
    pub(crate) fn resolve(self, base: &RecordMetadata) {
        for (index, pending) in self.entries.into_iter().enumerate() {
            let metadata = RecordMetadata {
                // acks=0 has no broker-assigned offset; keep the sentinel.
                offset: if base.offset < 0 {
                    base.offset
                } else {
                    base.offset + index as i64
                },
                ..base.clone()
            };
            pending.succeed(metadata);
        }
    }

    /// Resolve every record in the chunk as failed.
    pub(crate) fn fail(self, error: &KafkaError) {
        for pending in self.entries {
            pending.fail(error);
        }
    }
}

/// Split a chunk in half, preserving record ↔ delivery-sender pairing.
pub(crate) fn split_chunk(mut chunk: PartitionChunk) -> (PartitionChunk, PartitionChunk) {
    let mid = chunk.entries.len() / 2;
    let right = chunk.entries.split_off(mid);
    (
        PartitionChunk {
            topic: chunk.topic.clone(),
            partition: chunk.partition,
            entries: chunk.entries,
        },
        PartitionChunk {
            topic: chunk.topic,
            partition: chunk.partition,
            entries: right,
        },
    )
}

/// Buffered records, grouped by partition and bounded by a [`BufferBudget`].
pub(crate) struct Accumulator {
    buffer: HashMap<PartitionKey, Vec<PendingRecord>>,
    buffered_bytes: usize,
    buffered_records: usize,
    /// Oldest enqueue timestamp among buffered records, used to schedule
    /// delivery-timeout expiry even when the linger timer is far away.
    earliest_enqueued_at: Option<Instant>,
    budget: Arc<BufferBudget>,
}

impl Accumulator {
    pub(crate) fn new(budget: Arc<BufferBudget>) -> Self {
        Self {
            buffer: HashMap::new(),
            buffered_bytes: 0,
            buffered_records: 0,
            earliest_enqueued_at: None,
            budget,
        }
    }

    pub(crate) fn budget(&self) -> &Arc<BufferBudget> {
        &self.budget
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buffered_records == 0
    }

    /// Number of records currently buffered (not in flight).
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.buffered_records
    }

    /// Bytes currently buffered (not in flight).
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Whether the configured batch-size trigger has been reached.
    pub(crate) fn should_flush(&self, batch_size: usize) -> bool {
        self.buffered_bytes >= batch_size
    }

    /// Oldest enqueue time among buffered records (for deadline scheduling).
    pub(crate) fn earliest_enqueued_at(&self) -> Option<Instant> {
        self.earliest_enqueued_at
    }

    /// Append one record + delivery sender to its partition buffer.
    ///
    /// `enqueued_at` is the command-submission time, not the admission time,
    /// so time spent waiting for buffer budget counts against the delivery
    /// timeout.
    pub(crate) fn push(
        &mut self,
        partition: i32,
        record: ProducerRecord,
        delivery: DeliverySender,
        enqueued_at: Instant,
        enqueue_seq: u64,
        reservation: Arc<Reservation>,
    ) {
        self.buffered_bytes += record_wire_size(&record);
        self.buffered_records += 1;
        self.earliest_enqueued_at = Some(match self.earliest_enqueued_at {
            Some(existing) => existing.min(enqueued_at),
            None => enqueued_at,
        });
        self.buffer
            .entry((record.topic.clone(), partition))
            .or_default()
            .push(PendingRecord::new(
                record,
                delivery,
                enqueued_at,
                enqueue_seq,
                reservation,
            ));
    }

    /// Drain the buffer into per-partition chunks.
    ///
    /// Each chunk stays within `max_batch_bytes` (unless it contains a single
    /// larger record, which is handled by the broker task's
    /// `MESSAGE_TOO_LARGE` split/fail path). Chunks are returned in partition
    /// order and, within a partition, in submission order: the dispatcher only
    /// sends one chunk per partition at a time, so splitting no longer risks
    /// out-of-order sequences.
    pub(crate) fn drain_chunks(&mut self, max_batch_bytes: usize) -> Vec<PartitionChunk> {
        self.buffered_bytes = 0;
        self.buffered_records = 0;
        self.earliest_enqueued_at = None;
        let buffer = std::mem::take(&mut self.buffer);

        let mut partitions: Vec<(PartitionKey, Vec<PendingRecord>)> = buffer.into_iter().collect();
        // Deterministic order makes request construction (and tests) stable.
        partitions.sort_by(|a, b| a.0.cmp(&b.0));

        let mut chunks = Vec::new();
        for ((topic, partition), entries) in partitions {
            let mut chunk_entries: Vec<PendingRecord> = Vec::new();
            let mut chunk_bytes = 0usize;

            for pending in entries {
                let record_bytes = record_wire_size(&pending.record);
                if !chunk_entries.is_empty() && chunk_bytes + record_bytes > max_batch_bytes {
                    chunks.push(PartitionChunk {
                        topic: topic.clone(),
                        partition,
                        entries: std::mem::take(&mut chunk_entries),
                    });
                    chunk_bytes = 0;
                }
                chunk_bytes += record_bytes;
                chunk_entries.push(pending);
            }

            if !chunk_entries.is_empty() {
                chunks.push(PartitionChunk {
                    topic,
                    partition,
                    entries: chunk_entries,
                });
            }
        }
        chunks
    }

    /// Drop all buffered records, failing every delivery handle.
    ///
    /// Returns the submission sequences of the discarded records so the actor
    /// can attribute the failure to open flush waiters and update its resolved
    /// counter. Records already in flight are not affected (the caller waits
    /// for them separately).
    pub(crate) fn discard_all(&mut self, reason: &KafkaError) -> Vec<u64> {
        self.buffered_bytes = 0;
        self.buffered_records = 0;
        self.earliest_enqueued_at = None;
        let buffer = std::mem::take(&mut self.buffer);
        let mut discarded = Vec::new();
        for (_, records) in buffer {
            for pending in records {
                discarded.push(pending.enqueue_seq);
                pending.fail(reason);
            }
        }
        discarded
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::time::Duration;

    fn record(topic: &str, value: &str, seq: u64) -> (ProducerRecord, u64) {
        (
            ProducerRecord::new(topic, Bytes::from(value.to_string())),
            seq,
        )
    }

    fn delivery_pair() -> (DeliverySender, oneshot::Receiver<DeliveryResult>) {
        oneshot::channel()
    }

    #[test]
    fn budget_rejects_oversized_groups() {
        let budget = BufferBudget::new(100, 5);
        assert!(matches!(
            budget.try_reserve(101, 1),
            Err(KafkaError::BufferLimitExceeded {
                resource: BufferResource::Memory,
                limit: 100,
                requested: 101
            })
        ));
        assert!(matches!(
            budget.try_reserve(10, 6),
            Err(KafkaError::BufferLimitExceeded {
                resource: BufferResource::Records,
                limit: 5,
                requested: 6
            })
        ));
        assert!(matches!(
            budget.try_reserve(100, 5).unwrap(),
            ReserveOutcome::Reserved(_)
        ));
    }

    #[tokio::test]
    async fn budget_applies_backpressure_and_resumes() {
        let budget = Arc::new(BufferBudget::new(100, 10));
        let first = budget.reserve(80, 1).await.unwrap();
        assert!(matches!(
            budget.try_reserve(30, 1).unwrap(),
            ReserveOutcome::Full
        ));

        let budget2 = Arc::clone(&budget);
        let waiter = tokio::spawn(async move {
            let reservation = budget2.reserve(30, 1).await.unwrap();
            drop(reservation);
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !waiter.is_finished(),
            "reserve must wait while the buffer is full"
        );

        drop(first);
        waiter.await.unwrap();
        assert_eq!(budget.available_bytes(), 100);
        assert_eq!(budget.available_records(), 10);
    }

    #[test]
    fn record_count_limit_is_enforced_independently_of_bytes() {
        let budget = BufferBudget::new(1_000_000, 2);
        let a = budget.try_reserve(1, 1).unwrap();
        let b = budget.try_reserve(1, 1).unwrap();
        assert!(matches!(a, ReserveOutcome::Reserved(_)));
        assert!(matches!(b, ReserveOutcome::Reserved(_)));
        assert!(matches!(
            budget.try_reserve(1, 1).unwrap(),
            ReserveOutcome::Full
        ));
    }

    #[test]
    fn drain_chunks_respects_max_batch_bytes_and_order() {
        let budget = Arc::new(BufferBudget::new(1_000_000, 100));
        let mut accumulator = Accumulator::new(Arc::clone(&budget));
        // 10-byte values -> record_wire_size == 10 + 64 == 74.
        for i in 0..5u64 {
            let (rec, seq) = record("t", "0123456789", i);
            let (tx, _rx) = delivery_pair();
            let reservation = budget.try_reserve(record_wire_size(&rec), 1).unwrap();
            let ReserveOutcome::Reserved(reservation) = reservation else {
                panic!("budget should be available");
            };
            accumulator.push(0, rec, tx, Instant::now(), seq, reservation);
        }
        assert_eq!(accumulator.len(), 5);
        assert!(!accumulator.should_flush(usize::MAX));

        // 200 bytes fits two 74-byte records (148) but not three (222).
        let chunks = accumulator.drain_chunks(200);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].len(), 2);
        assert_eq!(chunks[1].len(), 2);
        assert_eq!(chunks[2].len(), 1);
        for chunk in &chunks {
            let bytes: usize = chunk
                .entries
                .iter()
                .map(|pending| record_wire_size(&pending.record))
                .sum();
            assert!(bytes <= 200);
            assert_eq!(chunk.topic, "t");
            assert_eq!(chunk.partition, 0);
        }
        assert!(accumulator.is_empty());
        assert_eq!(accumulator.bytes(), 0);
        assert_eq!(accumulator.len(), 0);
    }

    #[test]
    fn should_flush_uses_batch_size_trigger() {
        let budget = Arc::new(BufferBudget::new(1_000_000, 100));
        let mut accumulator = Accumulator::new(Arc::clone(&budget));
        let (rec, seq) = record("t", "payload", 0);
        let (tx, _rx) = delivery_pair();
        let ReserveOutcome::Reserved(reservation) =
            budget.try_reserve(record_wire_size(&rec), 1).unwrap()
        else {
            panic!("budget should be available");
        };
        accumulator.push(0, rec, tx, Instant::now(), seq, reservation);
        assert!(!accumulator.should_flush(1024));
        assert!(accumulator.should_flush(accumulator.bytes()));
    }

    #[test]
    fn discard_all_fails_handles_and_releases_budget() {
        let budget = Arc::new(BufferBudget::new(1_000_000, 100));
        let mut accumulator = Accumulator::new(Arc::clone(&budget));
        let mut receivers = Vec::new();
        for i in 0..3u64 {
            let (rec, seq) = record("t", "v", i);
            let (tx, rx) = delivery_pair();
            let ReserveOutcome::Reserved(reservation) =
                budget.try_reserve(record_wire_size(&rec), 1).unwrap()
            else {
                panic!("budget should be available");
            };
            accumulator.push((i % 2) as i32, rec, tx, Instant::now(), seq, reservation);
            receivers.push(rx);
        }
        assert_eq!(budget.available_records(), 97);

        let mut seqs =
            accumulator.discard_all(&KafkaError::InvalidTransactionState("abort".into()));
        seqs.sort_unstable();
        assert_eq!(seqs, vec![0, 1, 2]);
        assert_eq!(budget.available_records(), 100);
        assert_eq!(budget.available_bytes(), 1_000_000);

        for rx in receivers {
            let result = futures::executor::block_on(rx).unwrap();
            assert!(matches!(
                result,
                Err(KafkaError::InvalidTransactionState(_))
            ));
        }
    }

    #[test]
    fn resolve_derives_per_record_offsets() {
        let budget = Arc::new(BufferBudget::new(1_000_000, 100));
        let mut accumulator = Accumulator::new(budget.clone());
        let mut receivers = Vec::new();
        for i in 0..3u64 {
            let (rec, seq) = record("t", "v", i);
            let (tx, rx) = delivery_pair();
            let ReserveOutcome::Reserved(reservation) =
                budget.try_reserve(record_wire_size(&rec), 1).unwrap()
            else {
                panic!("budget should be available");
            };
            accumulator.push(0, rec, tx, Instant::now(), seq, reservation);
            receivers.push(rx);
        }
        let chunks = accumulator.drain_chunks(1_000_000);
        assert_eq!(chunks.len(), 1);
        chunks.into_iter().next().unwrap().resolve(&RecordMetadata {
            topic: "t".into(),
            partition: 0,
            offset: 100,
            timestamp: 7,
        });
        let offsets: Vec<i64> = receivers
            .into_iter()
            .map(|rx| futures::executor::block_on(rx).unwrap().unwrap().offset)
            .collect();
        assert_eq!(offsets, vec![100, 101, 102]);
    }

    #[test]
    fn split_chunk_preserves_record_delivery_pairing() {
        let budget = Arc::new(BufferBudget::new(1_000_000, 100));
        let mut accumulator = Accumulator::new(budget.clone());
        let mut receivers = Vec::new();
        for i in 0..5u64 {
            let (rec, seq) = record("t", &format!("v{i}"), i);
            let (tx, rx) = delivery_pair();
            let ReserveOutcome::Reserved(reservation) =
                budget.try_reserve(record_wire_size(&rec), 1).unwrap()
            else {
                panic!("budget should be available");
            };
            accumulator.push(0, rec, tx, Instant::now(), seq, reservation);
            receivers.push(rx);
        }
        let chunk = accumulator.drain_chunks(1_000_000).pop().unwrap();
        let (left, right) = split_chunk(chunk);
        assert_eq!(left.entries.len(), 2);
        assert_eq!(right.entries.len(), 3);
        assert_eq!(left.entries[0].record.value.as_deref(), Some(&b"v0"[..]));
        assert_eq!(right.entries[2].record.value.as_deref(), Some(&b"v4"[..]));

        let base = RecordMetadata {
            topic: "t".into(),
            partition: 0,
            offset: 100,
            timestamp: 0,
        };
        left.resolve(&base);
        right.resolve(&base);

        // Receivers are in creation order, so a pairing bug would surface as a
        // mismatched offset / record order.
        let offsets: Vec<i64> = receivers
            .into_iter()
            .map(|rx| futures::executor::block_on(rx).unwrap().unwrap().offset)
            .collect();
        assert_eq!(offsets, vec![100, 101, 100, 101, 102]);
    }

    #[test]
    fn chunk_deadline_uses_oldest_enqueued_record() {
        let budget = Arc::new(BufferBudget::new(1_000_000, 100));
        let mut accumulator = Accumulator::new(budget.clone());
        let (rec, seq) = record("t", "v", 0);
        let (tx, _rx) = delivery_pair();
        let ReserveOutcome::Reserved(reservation) =
            budget.try_reserve(record_wire_size(&rec), 1).unwrap()
        else {
            panic!("budget should be available");
        };
        accumulator.push(0, rec, tx, Instant::now(), seq, reservation);
        let chunk = accumulator.drain_chunks(1_000_000).pop().unwrap();
        let deadline = chunk.deadline(1_000);
        assert!(deadline > Instant::now());
        assert!(deadline <= Instant::now() + Duration::from_millis(1_000));
        assert_eq!(chunk.max_enqueue_seq(), 0);
    }
}
