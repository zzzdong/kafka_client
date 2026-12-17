//! Pure fetch-side state: buffered cursors, redelivery buffer, request epochs,
//! read-committed filter and stalled partitions.
//!
//! Everything here is independent of the network and of the `ClusterClient`, so
//! the tricky invariants (record retention across cancelled polls, incremental
//! `assign()` keeping prefetched records, seek invalidation, per-partition
//! batch bounds, drain fairness) can be unit tested directly.

use std::collections::{HashMap, HashSet, VecDeque};

use crate::consumer::config::IsolationLevel;
use crate::consumer::epochs::RequestEpochs;
use crate::consumer::read_committed::{BatchDisposition, TransactionFilter};
use crate::consumer::types::{ConsumerRecord, RecordBatchCursor};
use kafka_client_protocol::RecordBatch;

/// At most this many batches are buffered per partition: the batch currently
/// being delivered plus at most one prefetched batch ahead of it.
///
/// A third batch arriving while the queue is full is not stored; the fetch
/// position and the broker-side session offset are left at the batch's start
/// offset, so the broker re-sends it on a later fetch instead of the consumer
/// losing data.
pub(crate) const MAX_BUFFERED_BATCHES_PER_PARTITION: usize = 2;

/// Decision for one fetched partition payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchPlan {
    /// The header is invalid (negative base offset or delta): advance one
    /// offset so the same corrupt batch cannot be fetched forever.
    InvalidHeader { next_offset: i64 },
    /// Control/aborted/empty batch: advance the position past its offset range
    /// and deliver nothing.
    Advance { next_offset: i64 },
    /// Deliverable batch: buffer it to be delivered from `min_offset`, and
    /// advance the fetch position to `next_offset`.
    Buffer { min_offset: i64, next_offset: i64 },
    /// The per-partition buffer is full: keep the fetch position unchanged so
    /// the broker re-sends the batch after a slot frees up.
    Defer,
    /// The batch lies before the current fetch position and carries nothing
    /// deliverable: leave the position unchanged.
    Ignore,
}

/// Decide what to do with one fetched batch.
///
/// Pure function so the offset-progress rules (empty batches, control/aborted
/// batches, invalid headers, deferred batches) can be unit tested:
///
/// * control and aborted batches always advance past their offset range;
/// * an empty batch (`records_count == 0`, possibly with a non-zero
///   `last_offset_delta`) also advances past `base_offset..=base+delta`, so the
///   same offset is not fetched in a hot loop;
/// * a full buffer leaves the position at the batch start so the batch is
///   re-fetched instead of lost.
pub(crate) fn plan_batch(
    batch: &RecordBatch,
    fetch_offset: i64,
    disposition: BatchDisposition,
    queue_full: bool,
) -> BatchPlan {
    if batch.base_offset < 0 || batch.last_offset_delta < 0 {
        return BatchPlan::InvalidHeader {
            next_offset: fetch_offset.saturating_add(1),
        };
    }
    let batch_end = batch
        .base_offset
        .saturating_add(i64::from(batch.last_offset_delta));
    let next_offset = batch_end.saturating_add(1).max(fetch_offset);

    match disposition {
        BatchDisposition::Control | BatchDisposition::Aborted => {
            return BatchPlan::Advance { next_offset };
        }
        BatchDisposition::Deliver => {}
    }

    if batch.records.is_empty() {
        return if next_offset > fetch_offset {
            BatchPlan::Advance { next_offset }
        } else {
            BatchPlan::Ignore
        };
    }

    if batch_end < fetch_offset {
        return BatchPlan::Ignore;
    }

    if queue_full {
        return BatchPlan::Defer;
    }

    BatchPlan::Buffer {
        min_offset: fetch_offset.max(batch.base_offset),
        next_offset,
    }
}

/// Mutable fetch-side state shared by the fetcher and the delivery code.
pub(crate) struct FetchState {
    /// Buffered batches per partition; the front cursor is the one being
    /// delivered.
    cursors: HashMap<(String, i32), VecDeque<RecordBatchCursor>>,
    /// Records that were taken for a poll whose reply could not be delivered
    /// (the caller dropped/cancelled the poll future). They are returned by the
    /// next poll before any cursor is read.
    redelivery: VecDeque<ConsumerRecord>,
    /// Rotation offset for round-robin draining: advanced on every poll so two
    /// partitions with data make progress alternately even when
    /// `max_poll_records == 1`.
    rotation: usize,
    /// Assignment generation and per-partition request epochs.
    epochs: RequestEpochs,
    /// Read-committed transaction filtering state.
    filter: TransactionFilter,
    /// Partitions with no position because `auto.offset.reset = none`: kept out
    /// of fetch scheduling and out of `unavailable` retry logic until a seek or
    /// offset change gives them a position.
    stalled: HashSet<(String, i32)>,
}

impl FetchState {
    pub(crate) fn new(isolation_level: IsolationLevel) -> Self {
        Self {
            cursors: HashMap::new(),
            redelivery: VecDeque::new(),
            rotation: 0,
            epochs: RequestEpochs::new(),
            filter: TransactionFilter::new(isolation_level),
            stalled: HashSet::new(),
        }
    }

    // ------------------------------------------------------------------
    // Epochs / filter / assignment
    // ------------------------------------------------------------------

    pub(crate) fn epochs(&self) -> &RequestEpochs {
        &self.epochs
    }

    pub(crate) fn filter_mut(&mut self) -> &mut TransactionFilter {
        &mut self.filter
    }

    /// Whole-assignment invalidation: drop every buffered record, bump the
    /// assignment generation and clear filter/stall state.
    ///
    /// Used by `subscribe()` / rebalance / unsubscribe, *not* by incremental
    /// `assign()` (which must keep prefetched records of retained partitions).
    pub(crate) fn begin_new_assignment(&mut self) {
        self.epochs.begin_new_assignment();
        self.cursors.clear();
        self.redelivery.clear();
        self.filter.clear_all();
        self.stalled.clear();
        self.rotation = 0;
    }

    /// Drop state of partitions that are no longer assigned.
    pub(crate) fn retain_assignment(&mut self, assigned: &HashMap<String, Vec<i32>>) {
        let belongs = |topic: &str, partition: i32| {
            assigned
                .get(topic)
                .is_some_and(|partitions| partitions.contains(&partition))
        };
        self.cursors
            .retain(|(topic, partition), _| belongs(topic, *partition));
        self.redelivery
            .retain(|record| belongs(&record.topic, record.partition));
        self.epochs.retain_assignment(assigned);
        self.filter.retain_partitions(assigned);
        self.stalled
            .retain(|(topic, partition)| belongs(topic, *partition));
    }

    /// Invalidate one partition: bump its request epoch, drop its buffered
    /// batches (including redelivery records) and its aborted-transaction
    /// state. In-flight responses for the partition are discarded on arrival
    /// because their request epoch no longer matches.
    pub(crate) fn invalidate_partition(&mut self, topic: &str, partition: i32) {
        self.epochs.invalidate_partition(topic, partition);
        self.cursors.remove(&(topic.to_string(), partition));
        self.redelivery
            .retain(|record| !(record.topic == topic && record.partition == partition));
        self.filter.clear_partition(topic, partition);
        self.stalled.remove(&(topic.to_string(), partition));
    }

    // ------------------------------------------------------------------
    // Stalled (auto.offset.reset = none) partitions
    // ------------------------------------------------------------------

    /// Mark partitions that have no position and cannot get one from
    /// `auto.offset.reset`; they are skipped by scheduling until a seek sets a
    /// position.
    pub(crate) fn mark_stalled(&mut self, partitions: &[(String, i32)]) {
        for partition in partitions {
            self.stalled.insert(partition.clone());
        }
    }

    /// Clear the stalled marker for a partition (a position was set).
    pub(crate) fn clear_stalled_partition(&mut self, topic: &str, partition: i32) {
        self.stalled.remove(&(topic.to_string(), partition));
    }

    /// Clear all stalled markers (all positions are initialized).
    pub(crate) fn clear_stalled(&mut self) {
        self.stalled.clear();
    }

    pub(crate) fn is_stalled(&self, topic: &str, partition: i32) -> bool {
        self.stalled.contains(&(topic.to_string(), partition))
    }

    #[cfg(test)]
    pub(crate) fn stalled_count(&self) -> usize {
        self.stalled.len()
    }

    // ------------------------------------------------------------------
    // Buffering / draining
    // ------------------------------------------------------------------

    /// Whether any record is ready to be delivered (buffered or redelivery).
    pub(crate) fn has_buffered(&self) -> bool {
        !self.redelivery.is_empty() || self.cursors.values().any(|queue| !queue.is_empty())
    }

    /// Whether a specific partition has records waiting (buffered or in the
    /// redelivery buffer).
    pub(crate) fn partition_has_buffered(&self, topic: &str, partition: i32) -> bool {
        if self
            .cursors
            .get(&(topic.to_string(), partition))
            .is_some_and(|queue| !queue.is_empty())
        {
            return true;
        }
        self.redelivery
            .iter()
            .any(|record| record.topic == topic && record.partition == partition)
    }

    /// Whether the per-partition buffer cannot accept another batch.
    pub(crate) fn batch_queue_full(&self, topic: &str, partition: i32) -> bool {
        self.cursors
            .get(&(topic.to_string(), partition))
            .is_some_and(|queue| queue.len() >= MAX_BUFFERED_BATCHES_PER_PARTITION)
    }

    /// Buffer one batch for a partition.
    ///
    /// Returns `false` (and stores nothing) when the per-partition queue is
    /// already full; the caller then leaves the fetch position unchanged so the
    /// broker re-sends the batch later.
    pub(crate) fn push_batch(
        &mut self,
        topic: &str,
        partition: i32,
        batch: RecordBatch,
        min_offset: i64,
    ) -> bool {
        let queue = self
            .cursors
            .entry((topic.to_string(), partition))
            .or_default();
        if queue.len() >= MAX_BUFFERED_BATCHES_PER_PARTITION {
            return false;
        }
        queue.push_back(RecordBatchCursor::new(
            topic.to_string(),
            partition,
            batch,
            min_offset,
        ));
        true
    }

    /// Take up to `max_records` records: redelivery first, then buffered
    /// cursors in a rotating round-robin order.
    ///
    /// Within a partition the record order is always preserved. The rotation
    /// start advances on every call so repeated polls with a small
    /// `max_poll_records` serve the partitions fairly.
    pub(crate) fn take(&mut self, max_records: usize) -> Vec<ConsumerRecord> {
        let mut records = Vec::new();
        if max_records == 0 {
            return records;
        }

        while records.len() < max_records {
            let Some(record) = self.redelivery.pop_front() else {
                break;
            };
            records.push(record);
        }
        if records.len() >= max_records {
            return records;
        }

        // Stable order so the rotation is deterministic across polls.
        let mut keys: Vec<(String, i32)> = self.cursors.keys().cloned().collect();
        keys.sort();
        if keys.is_empty() {
            return records;
        }
        self.rotation = self.rotation.wrapping_add(1);
        let start = self.rotation % keys.len();
        let mut exhausted: Vec<(String, i32)> = Vec::new();
        let mut made_progress = true;
        while records.len() < max_records && made_progress {
            made_progress = false;
            for step in 0..keys.len() {
                if records.len() >= max_records {
                    break;
                }
                let key = &keys[(start + step) % keys.len()];
                let Some(queue) = self.cursors.get_mut(key) else {
                    continue;
                };
                while queue.front().is_some_and(|cursor| cursor.is_exhausted()) {
                    queue.pop_front();
                }
                let Some(cursor) = queue.front_mut() else {
                    if !exhausted.contains(key) {
                        exhausted.push(key.clone());
                    }
                    continue;
                };
                if let Some(record) = cursor.next() {
                    records.push(record);
                    made_progress = true;
                }
                if cursor.is_exhausted() {
                    queue.pop_front();
                    if queue.is_empty() && !exhausted.contains(key) {
                        exhausted.push(key.clone());
                    }
                }
            }
        }
        for key in exhausted {
            if self.cursors.get(&key).is_some_and(|queue| queue.is_empty()) {
                self.cursors.remove(&key);
            }
        }
        records
    }

    /// Put back records that could not be handed to the caller (the reply
    /// channel was dropped after they were taken).
    ///
    /// The records are placed at the front of the redelivery buffer in their
    /// original order, so the next poll returns them first and no committed
    /// position advances for them.
    pub(crate) fn reclaim(&mut self, records: Vec<ConsumerRecord>) {
        for record in records.into_iter().rev() {
            self.redelivery.push_front(record);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol_core::record_batch::attributes::CONTROL_BATCH;
    use bytes::Bytes;
    use kafka_client_protocol::{Record, RecordBatch};

    fn batch(base: i64, count: i32) -> RecordBatch {
        let mut batch = RecordBatch::new(base);
        for i in 0..count {
            batch.add_record(Record::new(i, 0).with_value(Bytes::from(format!("{base}-{i}"))));
        }
        batch
    }

    fn assigned(pairs: &[(&str, &[i32])]) -> HashMap<String, Vec<i32>> {
        pairs
            .iter()
            .map(|(topic, partitions)| (topic.to_string(), partitions.to_vec()))
            .collect()
    }

    #[test]
    fn incremental_assign_keeps_buffered_records_of_retained_partitions() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 3), 0);
        let epoch_before = state.epochs().current_partition_epoch("t", 0);

        // `assign()` adds a partition to the assignment: it retains the
        // existing assignment state instead of starting a new generation, so
        // the prefetched batch of partition 0 is still deliverable.
        state.retain_assignment(&assigned(&[("t", &[0, 1])]));

        assert!(state.has_buffered());
        assert!(state.partition_has_buffered("t", 0));
        assert!(
            !state.partition_has_buffered("t", 1),
            "new partition has no records yet"
        );
        let offsets: Vec<i64> = state.take(10).iter().map(|r| r.offset).collect();
        assert_eq!(
            offsets,
            vec![0, 1, 2],
            "prefetched records must not be lost"
        );
        assert_eq!(
            state.epochs().current_partition_epoch("t", 0),
            epoch_before,
            "incremental assign keeps the partition epoch"
        );
    }

    #[test]
    fn whole_assignment_change_drops_buffered_records() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 3), 0);
        state.begin_new_assignment();
        assert!(!state.has_buffered());
    }

    #[test]
    fn seek_invalidates_cursor_epoch_and_redelivery_for_the_partition() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 3), 0);
        state.push_batch("t", 1, batch(10, 2), 10);
        state.reclaim(vec![ConsumerRecord {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            timestamp: 0,
            key: None,
            value: Some(Bytes::new()),
            headers: Vec::new(),
        }]);
        let old_epoch = state.epochs().current_partition_epoch("t", 0);
        let other_epoch = state.epochs().current_partition_epoch("t", 1);

        state.invalidate_partition("t", 0);

        assert!(
            !state.partition_has_buffered("t", 0),
            "buffered/redelivered records of the seeked partition are dropped"
        );
        assert!(
            state.partition_has_buffered("t", 1),
            "other partitions stay buffered"
        );
        assert!(!state.epochs().is_current_partition_epoch("t", 0, old_epoch));
        assert!(
            state
                .epochs()
                .is_current_partition_epoch("t", 1, other_epoch)
        );
        let offsets: Vec<i64> = state.take(10).iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![10, 11]);
    }

    #[test]
    fn take_rotates_starting_partition_across_polls() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 2), 0);
        state.push_batch("t", 1, batch(10, 2), 10);

        // max_poll_records = 1: consecutive polls must alternate partitions so
        // neither partition is starved.
        let mut order = Vec::new();
        for _ in 0..4 {
            let records = state.take(1);
            assert_eq!(records.len(), 1);
            order.push(records[0].partition);
        }
        order.sort_unstable();
        assert_eq!(order, vec![0, 0, 1, 1], "both partitions served");
        // Strict alternation: first two polls must be different partitions.
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 5), 0);
        state.push_batch("t", 1, batch(10, 5), 10);
        let first = state.take(1)[0].partition;
        let second = state.take(1)[0].partition;
        assert_ne!(
            first, second,
            "round-robin rotation must not always start at the same partition"
        );
    }

    #[test]
    fn take_preserves_per_partition_order_under_small_caps() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 5), 0);
        state.push_batch("t", 1, batch(100, 5), 100);
        let mut p0 = Vec::new();
        let mut p1 = Vec::new();
        while state.has_buffered() {
            for record in state.take(2) {
                if record.partition == 0 {
                    p0.push(record.offset);
                } else {
                    p1.push(record.offset);
                }
            }
        }
        assert_eq!(p0, vec![0, 1, 2, 3, 4]);
        assert_eq!(p1, vec![100, 101, 102, 103, 104]);
    }

    #[test]
    fn batch_queue_is_bounded_and_dropped_batch_is_not_lost() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        assert!(state.push_batch("t", 0, batch(0, 2), 0));
        assert!(state.push_batch("t", 0, batch(2, 2), 2));
        assert!(
            !state.push_batch("t", 0, batch(4, 2), 4),
            "third batch must be refused while two are buffered"
        );
        let offsets: Vec<i64> = state.take(10).iter().map(|r| r.offset).collect();
        assert_eq!(
            offsets,
            vec![0, 1, 2, 3],
            "only accepted batches are delivered"
        );
        assert!(!state.has_buffered());
    }

    #[test]
    fn next_batch_is_promoted_after_the_front_cursor_drains() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 2), 0);
        state.push_batch("t", 0, batch(2, 2), 2);
        let first = state.take(2);
        assert_eq!(
            first.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert!(state.partition_has_buffered("t", 0));
        let rest = state.take(10);
        assert_eq!(
            rest.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert!(!state.has_buffered());
    }

    #[test]
    fn reclaim_returns_records_in_order_on_the_next_take() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 3), 0);
        let taken = state.take(2);
        assert_eq!(taken.len(), 2);
        state.reclaim(taken);
        let again = state.take(10);
        let offsets: Vec<i64> = again.iter().map(|r| r.offset).collect();
        assert_eq!(
            offsets,
            vec![0, 1, 2],
            "reclaimed records are delivered first, in order, followed by the cursor"
        );
    }

    #[test]
    fn stalled_partitions_tracked_and_cleared_by_assign_or_seek() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.mark_stalled(&[("t".to_string(), 0)]);
        assert!(state.is_stalled("t", 0));
        assert_eq!(state.stalled_count(), 1);
        state.invalidate_partition("t", 0);
        assert!(!state.is_stalled("t", 0), "seek/unstall clears the marker");
        state.mark_stalled(&[("t".to_string(), 0)]);
        state.clear_stalled();
        assert!(!state.is_stalled("t", 0));
    }

    fn txn_batch(base: i64, count: i32, attributes: i16) -> RecordBatch {
        let mut batch = batch(base, count);
        batch.attributes |= attributes;
        batch
    }

    #[test]
    fn plan_batch_advances_past_control_and_aborted_batches() {
        // Control batch (commit/abort marker) occupies offsets and is skipped.
        let control = txn_batch(50, 1, CONTROL_BATCH);
        assert_eq!(
            plan_batch(&control, 50, BatchDisposition::Control, false),
            BatchPlan::Advance { next_offset: 51 }
        );
        // Aborted transaction data is skipped and its offsets consumed.
        let aborted = txn_batch(40, 3, 0);
        assert_eq!(
            plan_batch(&aborted, 40, BatchDisposition::Aborted, false),
            BatchPlan::Advance { next_offset: 43 }
        );
        // Even when the buffer is full, control/aborted batches are consumed so
        // their state changes (abort marker) are never dropped.
        assert_eq!(
            plan_batch(&control, 50, BatchDisposition::Control, true),
            BatchPlan::Advance { next_offset: 51 }
        );
    }

    #[test]
    fn plan_batch_advances_past_empty_batches() {
        // records_count = 0 but last_offset_delta = 4: occupies 10..=14.
        let mut empty = RecordBatch::new(10);
        empty.last_offset_delta = 4;
        assert_eq!(
            plan_batch(&empty, 10, BatchDisposition::Deliver, false),
            BatchPlan::Advance { next_offset: 15 },
            "an empty batch with a non-zero delta must advance the fetch position"
        );

        // records_count = 0 and delta = 0: occupies offset 10 alone.
        let mut single = RecordBatch::new(10);
        single.last_offset_delta = 0;
        assert_eq!(
            plan_batch(&single, 10, BatchDisposition::Deliver, false),
            BatchPlan::Advance { next_offset: 11 },
            "an empty single-offset batch must advance, otherwise the offset hot-loops"
        );

        // Empty batch before the fetch offset: nothing to do.
        let mut stale = RecordBatch::new(10);
        stale.last_offset_delta = 4;
        assert_eq!(
            plan_batch(&stale, 20, BatchDisposition::Deliver, false),
            BatchPlan::Ignore
        );
    }

    #[test]
    fn plan_batch_buffers_deliverable_batches_from_the_requested_offset() {
        let batch = batch(100, 3);
        // Requested from the middle of the batch: records below 101 are skipped
        // by the cursor's min_offset.
        assert_eq!(
            plan_batch(&batch, 101, BatchDisposition::Deliver, false),
            BatchPlan::Buffer {
                min_offset: 101,
                next_offset: 103
            }
        );
        // Requested before the batch start (possible with session fetches).
        assert_eq!(
            plan_batch(&batch, 90, BatchDisposition::Deliver, false),
            BatchPlan::Buffer {
                min_offset: 100,
                next_offset: 103
            }
        );
        // Buffer full: defer, keeping the fetch position at the batch start.
        assert_eq!(
            plan_batch(&batch, 100, BatchDisposition::Deliver, true),
            BatchPlan::Defer
        );
    }

    #[test]
    fn plan_batch_ignores_stale_batches_and_breaks_invalid_headers() {
        // Batch 100..102 received while the fetch position is already 110.
        let stale = batch(100, 3);
        assert_eq!(
            plan_batch(&stale, 110, BatchDisposition::Deliver, false),
            BatchPlan::Ignore
        );

        // Negative last_offset_delta: corrupt header, advance one offset to
        // break the loop instead of trusting the delta.
        let mut corrupt = batch(10, 2);
        corrupt.last_offset_delta = -1;
        assert_eq!(
            plan_batch(&corrupt, 10, BatchDisposition::Deliver, false),
            BatchPlan::InvalidHeader { next_offset: 11 }
        );
        let mut negative_base = batch(0, 1);
        negative_base.base_offset = -5;
        assert_eq!(
            plan_batch(&negative_base, 10, BatchDisposition::Deliver, false),
            BatchPlan::InvalidHeader { next_offset: 11 }
        );
    }

    #[test]
    fn retain_assignment_drops_state_of_removed_partitions() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch("t", 0, batch(0, 2), 0);
        state.push_batch("t", 1, batch(10, 2), 10);
        state.mark_stalled(&[("t".to_string(), 1)]);
        state.retain_assignment(&assigned(&[("t", &[0])]));
        assert!(state.partition_has_buffered("t", 0));
        assert!(!state.partition_has_buffered("t", 1));
        assert!(!state.is_stalled("t", 1));
    }
}
