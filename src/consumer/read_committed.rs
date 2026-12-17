//! Read-committed transaction filtering (KIP-98).
//!
//! A broker serving a `READ_COMMITTED` fetch only returns records below the
//! partition's last stable offset (LSO), and reports the aborted executions
//! that overlap the response in `PartitionData::aborted_transactions`. The
//! consumer is responsible for discarding the records of those aborted
//! transactions until it observes the corresponding abort marker (a *control
//! batch* written by the transaction coordinator right after the transaction's
//! last data record).
//!
//! This module keeps that state per partition and classifies each fetched
//! record batch:
//!
//! * control batches (commit/abort markers) are never delivered; an abort
//!   marker ends the aborted range of its producer;
//! * transactional batches whose producer id has an aborted range starting at or
//!   before the batch's base offset are discarded;
//! * non-transactional batches and committed transactional batches are
//!   delivered.
//!
//! Aborted ranges are remembered across fetches and cleared when the position
//! jumps (seek / offset reset / rebalance), because the next fetch response
//! re-reports every aborted transaction that overlaps the new position.
//!
//! The batch classifier is pure and unit tested by constructing record batches
//! and aborted-transaction lists directly.

use std::collections::HashMap;

use kafka_client_protocol::RecordBatch;
use kafka_client_protocol::api::fetch_response::AbortedTransaction;

use crate::protocol_core::record_batch::attributes::TRANSACTIONAL;

use crate::consumer::config::IsolationLevel;

/// What should happen to a fetched record batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchDisposition {
    /// The batch contains records visible to the caller.
    Deliver,
    /// A transaction control batch (commit/abort marker): carries no user
    /// records, but its offsets must be skipped.
    Control,
    /// Records belonging to an aborted transaction: must not be delivered.
    Aborted,
}

/// A transaction control marker type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ControlMarker {
    Abort,
    Commit,
}

/// One aborted transaction: the producer that aborted and the first offset of
/// its aborted data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AbortedRange {
    producer_id: i64,
    first_offset: i64,
}

/// Per-partition read-committed filtering state.
#[derive(Debug)]
pub(crate) struct TransactionFilter {
    read_committed: bool,
    ranges: HashMap<(String, i32), Vec<AbortedRange>>,
}

impl TransactionFilter {
    pub(crate) fn new(level: IsolationLevel) -> Self {
        Self {
            read_committed: level.is_read_committed(),
            ranges: HashMap::new(),
        }
    }

    /// Record the aborted transactions reported by a fetch response for one
    /// partition.
    ///
    /// Entries are idempotent; the list is kept sorted by first offset so the
    /// filtering decision is deterministic.
    pub(crate) fn observe_aborted(
        &mut self,
        topic: &str,
        partition: i32,
        aborted: Option<&[AbortedTransaction]>,
    ) {
        if !self.read_committed {
            return;
        }
        let Some(aborted) = aborted else {
            return;
        };
        if aborted.is_empty() {
            return;
        }
        let ranges = self
            .ranges
            .entry((topic.to_string(), partition))
            .or_default();
        for txn in aborted {
            let entry = AbortedRange {
                producer_id: txn.producer_id,
                first_offset: txn.first_offset,
            };
            if !ranges.contains(&entry) {
                ranges.push(entry);
            }
        }
        ranges.sort_by_key(|r| (r.first_offset, r.producer_id));
    }

    /// Classify a fetched batch.
    ///
    /// `batch.base_offset` is the offset of the batch's first record. Control
    /// batches update the aborted-range state (their marker ends the aborted
    /// transaction of the producer), so classification must be called in fetch
    /// order.
    pub(crate) fn classify(
        &mut self,
        topic: &str,
        partition: i32,
        batch: &RecordBatch,
    ) -> BatchDisposition {
        if batch.is_control_batch() {
            if self.read_committed {
                let marker = control_marker(batch);
                let marker_offset = batch.base_offset;
                if let Some(ranges) = self.ranges.get_mut(&(topic.to_string(), partition)) {
                    // A marker at offset M ends every aborted range of the same
                    // producer that started before M. Ranges starting at or
                    // after M belong to later transactions and must be kept.
                    ranges.retain(|r| {
                        !(r.producer_id == batch.producer_id && r.first_offset < marker_offset)
                    });
                    if ranges.is_empty() {
                        self.ranges.remove(&(topic.to_string(), partition));
                    }
                }
                tracing::debug!(
                    topic,
                    partition,
                    producer_id = batch.producer_id,
                    offset = marker_offset,
                    marker = ?marker,
                    "skipping transaction control batch"
                );
            }
            return BatchDisposition::Control;
        }

        if !self.read_committed || !is_transactional(batch) {
            return BatchDisposition::Deliver;
        }

        let aborted = self
            .ranges
            .get(&(topic.to_string(), partition))
            .is_some_and(|ranges| {
                ranges.iter().any(|r| {
                    r.producer_id == batch.producer_id && r.first_offset <= batch.base_offset
                })
            });
        if aborted {
            BatchDisposition::Aborted
        } else {
            BatchDisposition::Deliver
        }
    }

    /// Forget the aborted ranges of a partition (seek / offset reset).
    ///
    /// The next fetch response from the new position re-populates the state.
    pub(crate) fn clear_partition(&mut self, topic: &str, partition: i32) {
        self.ranges.remove(&(topic.to_string(), partition));
    }

    /// Forget every aborted range (rebalance / unsubscribe / close).
    pub(crate) fn clear_all(&mut self) {
        self.ranges.clear();
    }

    /// Drop state for partitions that are no longer assigned.
    pub(crate) fn retain_partitions(&mut self, assigned: &HashMap<String, Vec<i32>>) {
        self.ranges.retain(|(topic, partition), _| {
            assigned
                .get(topic)
                .is_some_and(|partitions| partitions.contains(partition))
        });
    }

    /// Number of partitions with remembered aborted ranges (tests / diagnostics).
    #[cfg(test)]
    pub(crate) fn tracked_partitions(&self) -> usize {
        self.ranges.len()
    }
}

/// Whether the batch belongs to a transaction (`TRANSACTIONAL` attribute bit).
fn is_transactional(batch: &RecordBatch) -> bool {
    batch.attributes & TRANSACTIONAL != 0
}

/// Parse the marker type of a control batch.
///
/// A control record's key is `version: int16` followed by `type: int16`, where
/// type 0 is ABORT and type 1 is COMMIT (Kafka `ControlRecordType`).
pub(crate) fn control_marker(batch: &RecordBatch) -> Option<ControlMarker> {
    let key = batch.records.first()?.key.as_ref()?;
    if key.len() < 4 {
        return None;
    }
    let record_type = i16::from_be_bytes([key[2], key[3]]);
    match record_type {
        0 => Some(ControlMarker::Abort),
        1 => Some(ControlMarker::Commit),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol_core::record_batch::attributes::{CONTROL_BATCH, TRANSACTIONAL};
    use bytes::Bytes;
    use kafka_client_protocol::{Record, RecordBatch};

    const TOPIC: &str = "t";
    const P: i32 = 0;

    fn txn_batch(base: i64, count: i32, producer_id: i64, values: &[&str]) -> RecordBatch {
        let mut batch = RecordBatch::new(base);
        batch.producer_id = producer_id;
        batch.producer_epoch = 0;
        batch.attributes |= TRANSACTIONAL;
        for (i, value) in values.iter().enumerate().take(count as usize) {
            batch.add_record(Record::new(i as i32, 0).with_value(Bytes::from(value.to_string())));
        }
        batch
    }

    fn plain_batch(base: i64, values: &[&str]) -> RecordBatch {
        let mut batch = RecordBatch::new(base);
        for (i, value) in values.iter().enumerate() {
            batch.add_record(Record::new(i as i32, 0).with_value(Bytes::from(value.to_string())));
        }
        batch
    }

    fn marker_batch(base: i64, producer_id: i64, record_type: i16) -> RecordBatch {
        let mut key = Vec::with_capacity(4);
        key.extend_from_slice(&0i16.to_be_bytes()); // control record version
        key.extend_from_slice(&record_type.to_be_bytes());
        let mut batch = RecordBatch::new(base);
        batch.producer_id = producer_id;
        batch.producer_epoch = 0;
        batch.attributes |= TRANSACTIONAL | CONTROL_BATCH;
        batch.add_record(
            Record::new(0, 0)
                .with_key(Bytes::from(key))
                .with_value(Bytes::from(vec![0u8; 6])),
        );
        batch
    }

    fn aborted(producer_id: i64, first_offset: i64) -> Vec<AbortedTransaction> {
        vec![AbortedTransaction {
            producer_id,
            first_offset,
        }]
    }

    fn read_committed() -> TransactionFilter {
        TransactionFilter::new(IsolationLevel::ReadCommitted)
    }

    #[test]
    fn aborted_prefix_is_filtered_then_commit_is_visible() {
        let mut filter = read_committed();
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 100)));

        // Aborted transaction data at 100..102.
        let aborted_batch = txn_batch(100, 3, 7, &["a", "b", "c"]);
        assert_eq!(
            filter.classify(TOPIC, P, &aborted_batch),
            BatchDisposition::Aborted
        );

        // Abort marker at 103 ends the aborted range.
        let abort_marker = marker_batch(103, 7, 0);
        assert_eq!(
            filter.classify(TOPIC, P, &abort_marker),
            BatchDisposition::Control
        );
        assert_eq!(filter.tracked_partitions(), 0);

        // A later committed transaction from the same producer becomes visible.
        let committed = txn_batch(104, 2, 7, &["d", "e"]);
        assert_eq!(
            filter.classify(TOPIC, P, &committed),
            BatchDisposition::Deliver
        );
        let commit_marker = marker_batch(106, 7, 1);
        assert_eq!(
            filter.classify(TOPIC, P, &commit_marker),
            BatchDisposition::Control
        );
        assert_eq!(
            filter.classify(TOPIC, P, &plain_batch(107, &["f"])),
            BatchDisposition::Deliver
        );
    }

    #[test]
    fn committed_transaction_after_abort_is_not_filtered() {
        let mut filter = read_committed();
        // The response reports an aborted transaction starting at 110, while the
        // first batch in the response is the commit marker (offset 105) of an
        // earlier, committed transaction of the same producer.
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 110)));

        let commit_marker = marker_batch(105, 7, 1);
        assert_eq!(
            filter.classify(TOPIC, P, &commit_marker),
            BatchDisposition::Control
        );
        // The commit marker at 105 must not clear the range starting at 110.
        let committed = txn_batch(100, 2, 7, &["committed-a", "committed-b"]);
        assert_eq!(
            filter.classify(TOPIC, P, &committed),
            BatchDisposition::Deliver
        );
        // The later aborted transaction is still filtered.
        let aborted_batch = txn_batch(110, 2, 7, &["bad-a", "bad-b"]);
        assert_eq!(
            filter.classify(TOPIC, P, &aborted_batch),
            BatchDisposition::Aborted
        );
        let abort_marker = marker_batch(112, 7, 0);
        assert_eq!(
            filter.classify(TOPIC, P, &abort_marker),
            BatchDisposition::Control
        );
        // And after the abort marker, the producer's next transaction is visible.
        let next = txn_batch(113, 1, 7, &["ok"]);
        assert_eq!(filter.classify(TOPIC, P, &next), BatchDisposition::Deliver);
    }

    #[test]
    fn non_transactional_records_pass_through() {
        let mut filter = read_committed();
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 100)));
        let plain = plain_batch(100, &["plain-a", "plain-b"]);
        assert_eq!(filter.classify(TOPIC, P, &plain), BatchDisposition::Deliver);
        // A non-transactional (e.g. idempotent-only) batch with a producer id
        // that happens to match is still delivered: only transactional batches
        // can be part of an aborted transaction.
        let mut idempotent = plain_batch(103, &["idem"]);
        idempotent.producer_id = 7;
        assert_eq!(
            filter.classify(TOPIC, P, &idempotent),
            BatchDisposition::Deliver
        );
    }

    #[test]
    fn batch_before_aborted_first_offset_is_visible() {
        let mut filter = read_committed();
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 110)));
        let earlier = txn_batch(100, 2, 7, &["before"]);
        assert_eq!(
            filter.classify(TOPIC, P, &earlier),
            BatchDisposition::Deliver
        );
        let aborted_batch = txn_batch(110, 1, 7, &["after"]);
        assert_eq!(
            filter.classify(TOPIC, P, &aborted_batch),
            BatchDisposition::Aborted
        );
    }

    #[test]
    fn aborted_ranges_are_per_producer_and_partition() {
        let mut filter = read_committed();
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 100)));
        // Different producer id: not aborted.
        let other = txn_batch(100, 1, 8, &["other-producer"]);
        assert_eq!(filter.classify(TOPIC, P, &other), BatchDisposition::Deliver);
        // Same producer id on another partition: not aborted.
        let other_partition = txn_batch(100, 1, 7, &["other-partition"]);
        assert_eq!(
            filter.classify(TOPIC, 1, &other_partition),
            BatchDisposition::Deliver
        );
    }

    #[test]
    fn observe_aborted_is_idempotent() {
        let mut filter = read_committed();
        let list = aborted(7, 100);
        filter.observe_aborted(TOPIC, P, Some(&list));
        filter.observe_aborted(TOPIC, P, Some(&list));
        assert_eq!(filter.ranges[&(TOPIC.to_string(), P)].len(), 1);
    }

    #[test]
    fn read_uncommitted_never_filters_user_records() {
        let mut filter = TransactionFilter::new(IsolationLevel::ReadUncommitted);
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 100)));
        let aborted_batch = txn_batch(100, 2, 7, &["a", "b"]);
        assert_eq!(
            filter.classify(TOPIC, P, &aborted_batch),
            BatchDisposition::Deliver
        );
        // Control batches are skipped regardless of the isolation level.
        let marker = marker_batch(102, 7, 0);
        assert_eq!(
            filter.classify(TOPIC, P, &marker),
            BatchDisposition::Control
        );
        assert_eq!(filter.tracked_partitions(), 0);
    }

    #[test]
    fn clearing_partition_state_rebuilds_from_next_response() {
        let mut filter = read_committed();
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 100)));
        filter.clear_partition(TOPIC, P);
        // Without the aborted metadata the batch is delivered (the broker did
        // not report it for this fetch).
        let batch = txn_batch(100, 1, 7, &["x"]);
        assert_eq!(filter.classify(TOPIC, P, &batch), BatchDisposition::Deliver);
        // A subsequent response re-populates the state after a seek/reset.
        filter.observe_aborted(TOPIC, P, Some(&aborted(7, 100)));
        assert_eq!(filter.classify(TOPIC, P, &batch), BatchDisposition::Aborted);
    }

    #[test]
    fn retain_partitions_drops_unassigned_topics() {
        let mut filter = read_committed();
        filter.observe_aborted(TOPIC, 0, Some(&aborted(7, 100)));
        filter.observe_aborted(TOPIC, 1, Some(&aborted(7, 100)));
        let assigned = HashMap::from([(TOPIC.to_string(), vec![0])]);
        filter.retain_partitions(&assigned);
        assert_eq!(filter.tracked_partitions(), 1);
        let batch = txn_batch(100, 1, 7, &["a"]);
        assert_eq!(filter.classify(TOPIC, 0, &batch), BatchDisposition::Aborted);
        assert_eq!(filter.classify(TOPIC, 1, &batch), BatchDisposition::Deliver);
    }

    #[test]
    fn control_marker_parses_abort_and_commit() {
        assert_eq!(
            control_marker(&marker_batch(0, 1, 0)),
            Some(ControlMarker::Abort)
        );
        assert_eq!(
            control_marker(&marker_batch(0, 1, 1)),
            Some(ControlMarker::Commit)
        );
        // Unknown type or malformed key.
        assert_eq!(control_marker(&marker_batch(0, 1, 9)), None);
        let plain = plain_batch(0, &["x"]);
        assert_eq!(control_marker(&plain), None);
    }
}
