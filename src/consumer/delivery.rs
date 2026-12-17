//! Poll delivery: matching a `Poll` request with buffered records without ever
//! losing a record when the caller cancels the poll future.
//!
//! Rules enforced here (B1):
//!
//! * a pending poll whose reply receiver is already gone is dropped *before*
//!   anything is drained, so buffered records stay in the cursors;
//! * records are marked delivered (and therefore committed) only after the
//!   reply was successfully sent to the caller;
//! * if the reply channel disappears between draining and sending, the records
//!   are put back into the redelivery buffer and returned by the next poll.

use tokio::sync::oneshot;

use crate::consumer::fetch_state::FetchState;
use crate::consumer::positions::Positions;
use crate::consumer::types::ConsumerRecord;
use crate::error::{KafkaError, Result};
use tracing::{debug, warn};

/// Upper bound for queued poll errors, so a permanently failing partition
/// cannot grow the queue while the application is not polling.
const MAX_PENDING_ERRORS: usize = 8;

/// A bounded, duplicate-suppressing queue of errors to be returned by the next
/// poll.
///
/// Fetch errors that are reported through this queue (terminal broker errors,
/// `NoOffsetStored`, exhausted offset-initialization retries) are surfaced to
/// the application exactly like the official clients do; duplicates and excess
/// entries are dropped so an unbounded backlog is impossible.
#[derive(Debug, Default)]
pub(crate) struct ErrorQueue {
    items: Vec<KafkaError>,
}

impl ErrorQueue {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Queue an error (bounded; identical messages are deduplicated).
    pub(crate) fn push(&mut self, error: KafkaError) {
        if self.items.len() >= MAX_PENDING_ERRORS {
            return;
        }
        let message = error.to_string();
        if self
            .items
            .iter()
            .any(|existing| existing.to_string() == message)
        {
            return;
        }
        self.items.push(error);
    }

    /// Pop the oldest queued error.
    pub(crate) fn pop(&mut self) -> Option<KafkaError> {
        if self.items.is_empty() {
            None
        } else {
            Some(self.items.remove(0))
        }
    }

    /// Drop all queued errors (e.g. when the assignment changes).
    pub(crate) fn clear(&mut self) {
        self.items.clear();
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }
}

/// A `poll()` call waiting for records.
pub(crate) struct PendingPoll {
    pub(crate) reply: oneshot::Sender<Result<Vec<ConsumerRecord>>>,
    pub(crate) max_records: usize,
    pub(crate) deadline: Option<tokio::time::Instant>,
}

/// Try to answer a pending poll from buffered records.
///
/// Returns `true` when the poll slot was consumed (answered or dropped because
/// the caller is gone), `false` when the poll must keep waiting.
pub(crate) fn try_answer(
    poll: &mut Option<PendingPoll>,
    state: &mut FetchState,
    positions: &mut Positions,
) -> bool {
    let Some(pending) = poll.as_ref() else {
        return false;
    };
    if pending.reply.is_closed() {
        // The caller cancelled the poll future: do NOT drain, keep the records
        // buffered and the delivered position untouched.
        debug!("dropping cancelled poll without draining buffered records");
        *poll = None;
        return true;
    }
    if !state.has_buffered() {
        return false;
    }
    let pending = poll.take().expect("checked above");
    let records = state.take(pending.max_records);
    send_records(pending.reply, records, state, positions);
    true
}

/// Answer a poll immediately from local buffers (non-blocking `try_poll`).
///
/// Never waits for the network; returns an empty batch when nothing is
/// buffered.
pub(crate) fn answer_now(
    reply: oneshot::Sender<Result<Vec<ConsumerRecord>>>,
    max_records: usize,
    state: &mut FetchState,
    positions: &mut Positions,
) {
    if reply.is_closed() {
        return;
    }
    let records = if state.has_buffered() {
        state.take(max_records)
    } else {
        Vec::new()
    };
    send_records(reply, records, state, positions);
}

/// Answer a poll whose timeout elapsed.
///
/// Records that arrived in the meantime are still returned rather than being
/// dropped; otherwise an empty batch is sent.
pub(crate) fn answer_timeout(poll: PendingPoll, state: &mut FetchState, positions: &mut Positions) {
    if poll.reply.is_closed() {
        return;
    }
    let records = if state.has_buffered() {
        state.take(poll.max_records)
    } else {
        Vec::new()
    };
    send_records(poll.reply, records, state, positions);
}

/// Fail a pending poll (or reply) with an error.
pub(crate) fn fail(poll: PendingPoll, error: KafkaError) {
    fail_reply(poll.reply, error);
}

/// Send an error to a reply channel, ignoring a receiver that is already gone.
pub(crate) fn fail_reply(reply: oneshot::Sender<Result<Vec<ConsumerRecord>>>, error: KafkaError) {
    if reply.is_closed() {
        return;
    }
    if reply.send(Err(error)).is_err() {
        debug!("poll receiver gone before error could be delivered");
    }
}

/// Send records to the caller and update the delivered position only on
/// success.
fn send_records(
    reply: oneshot::Sender<Result<Vec<ConsumerRecord>>>,
    records: Vec<ConsumerRecord>,
    state: &mut FetchState,
    positions: &mut Positions,
) {
    let updates = Positions::delivered_updates(&records);
    match reply.send(Ok(records)) {
        Ok(()) => {
            positions.apply_delivered(&updates);
        }
        Err(Ok(records)) => {
            // The poll future was dropped between the `is_closed` check and the
            // send (e.g. `select!` cancellation): re-queue the records so the
            // next poll returns them, and leave the delivered position alone.
            debug!(
                "poll receiver dropped while delivering {} records; re-queueing them",
                records.len()
            );
            state.reclaim(records);
        }
        Err(Err(error)) => {
            // We only ever send `Ok`; this arm exists for completeness.
            warn!("unexpected error value when delivering records: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::config::IsolationLevel;
    use crate::consumer::types::Header;
    use bytes::Bytes;
    use kafka_client_protocol::{Record, RecordBatch};
    use std::collections::HashMap;

    fn batch(base: i64, count: i32) -> RecordBatch {
        let mut batch = RecordBatch::new(base);
        for i in 0..count {
            batch.add_record(Record::new(i, 0).with_value(Bytes::from(format!("{base}-{i}"))));
        }
        batch
    }

    fn state_with_records(
        topic: &str,
        partition: i32,
        base: i64,
        count: i32,
    ) -> (FetchState, Positions) {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.push_batch(topic, partition, batch(base, count), base);
        let mut positions = Positions::new();
        positions.set_position(topic, partition, base);
        (state, positions)
    }

    fn committed(positions: &Positions, topic: &str, partition: i32) -> Option<i64> {
        let assigned = HashMap::from([(topic.to_string(), vec![partition])]);
        positions
            .commit_payload(&assigned)
            .get(topic)
            .and_then(|parts| parts.iter().find(|(p, _)| *p == partition))
            .map(|(_, offset)| *offset)
    }

    type PollChannel = (
        oneshot::Sender<Result<Vec<ConsumerRecord>>>,
        oneshot::Receiver<Result<Vec<ConsumerRecord>>>,
    );

    fn poll(_max_records: usize) -> PollChannel {
        oneshot::channel()
    }

    #[test]
    fn cancelled_poll_keeps_records_and_does_not_mark_delivered() {
        let (mut state, mut positions) = state_with_records("t", 0, 0, 3);
        assert_eq!(committed(&positions, "t", 0), Some(0));

        // Poll future dropped before the orchestrator answers: the reply
        // receiver is closed.
        let (tx, rx) = poll(10);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 10,
            deadline: None,
        });
        drop(rx);

        assert!(
            try_answer(&mut pending, &mut state, &mut positions),
            "cancelled poll slot is consumed"
        );
        assert!(pending.is_none());
        assert!(state.has_buffered(), "records must remain buffered");
        assert_eq!(
            committed(&positions, "t", 0),
            Some(0),
            "a cancelled poll must not advance the commit position"
        );

        // A later poll gets all the records, and only then is the position
        // advanced.
        let (tx, mut rx) = poll(10);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 10,
            deadline: None,
        });
        assert!(try_answer(&mut pending, &mut state, &mut positions));
        let delivered = rx.try_recv().expect("reply delivered").expect("ok");
        let offsets: Vec<i64> = delivered.iter().map(|r| r.offset).collect();
        assert_eq!(
            offsets,
            vec![0, 1, 2],
            "records from the cancelled poll appear next time"
        );
        assert_eq!(committed(&positions, "t", 0), Some(3));
        assert!(!state.has_buffered());
    }

    #[test]
    fn cancelled_poll_without_buffered_records_is_dropped() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        let mut positions = Positions::new();
        let (tx, rx) = poll(10);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 10,
            deadline: None,
        });
        drop(rx);
        assert!(try_answer(&mut pending, &mut state, &mut positions));
        assert!(pending.is_none());
    }

    #[test]
    fn send_failure_reclaims_records_without_advancing_delivered() {
        let (mut state, mut positions) = state_with_records("t", 0, 0, 3);

        // Simulate the narrow race: records are drained first, then the reply
        // send fails because the receiver was dropped.
        let records = state.take(2);
        assert_eq!(records.len(), 2);
        let (tx, rx) = poll(10);
        drop(rx);
        send_records(tx, records, &mut state, &mut positions);

        assert_eq!(
            committed(&positions, "t", 0),
            Some(0),
            "failed send must not advance the commit position"
        );
        // Next poll returns the reclaimed records first, in order, followed by
        // the remaining buffered record.
        let (tx, mut rx) = poll(10);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 10,
            deadline: None,
        });
        assert!(try_answer(&mut pending, &mut state, &mut positions));
        let delivered = rx.try_recv().expect("reply delivered").expect("ok");
        let offsets: Vec<i64> = delivered.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![0, 1, 2]);
        assert_eq!(committed(&positions, "t", 0), Some(3));
    }

    #[test]
    fn timeout_with_no_data_returns_empty_batch() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        let mut positions = Positions::new();
        let (tx, mut rx) = poll(10);
        answer_timeout(
            PendingPoll {
                reply: tx,
                max_records: 10,
                deadline: None,
            },
            &mut state,
            &mut positions,
        );
        let delivered = rx.try_recv().expect("reply delivered").expect("ok");
        assert!(delivered.is_empty());
    }

    #[test]
    fn timeout_returns_records_that_arrived_before_it_fired() {
        let (mut state, mut positions) = state_with_records("t", 0, 5, 2);
        let (tx, mut rx) = poll(10);
        answer_timeout(
            PendingPoll {
                reply: tx,
                max_records: 10,
                deadline: None,
            },
            &mut state,
            &mut positions,
        );
        let delivered = rx.try_recv().expect("reply delivered").expect("ok");
        let offsets: Vec<i64> = delivered.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![5, 6]);
        assert_eq!(committed(&positions, "t", 0), Some(7));
    }

    #[test]
    fn try_answer_waits_when_buffer_is_empty() {
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        let mut positions = Positions::new();
        let (tx, _rx) = poll(10);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 10,
            deadline: None,
        });
        assert!(!try_answer(&mut pending, &mut state, &mut positions));
        assert!(pending.is_some(), "poll stays pending until records arrive");
    }

    #[test]
    fn answer_now_returns_buffered_records_without_waiting() {
        let (mut state, mut positions) = state_with_records("t", 0, 0, 2);
        let (tx, mut rx) = poll(10);
        answer_now(tx, 10, &mut state, &mut positions);
        let delivered = rx.try_recv().expect("reply delivered").expect("ok");
        let offsets: Vec<i64> = delivered.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![0, 1]);
        assert_eq!(committed(&positions, "t", 0), Some(2));

        // Nothing buffered: empty result, immediate.
        let (tx, mut rx) = poll(10);
        answer_now(tx, 10, &mut state, &mut positions);
        let delivered = rx.try_recv().expect("reply delivered").expect("ok");
        assert!(delivered.is_empty());
    }

    #[test]
    fn fail_and_fail_reply_tolerate_a_cancelled_receiver() {
        let (tx, rx) = poll(1);
        drop(rx);
        fail(
            PendingPoll {
                reply: tx,
                max_records: 1,
                deadline: None,
            },
            KafkaError::ConnectionClosed,
        );
        let (tx, rx) = poll(1);
        drop(rx);
        fail_reply(tx, KafkaError::NoOffsetStored);

        // Open receiver still receives the error.
        let (tx, mut rx) = poll(1);
        fail_reply(tx, KafkaError::NoOffsetStored);
        assert!(matches!(rx.try_recv(), Ok(Err(KafkaError::NoOffsetStored))));
    }

    #[test]
    fn delivered_records_survive_cancelled_first_poll_then_partial_second() {
        let (mut state, mut positions) = state_with_records("t", 0, 0, 5);
        // Cancelled poll.
        let (tx, rx) = poll(3);
        drop(rx);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 3,
            deadline: None,
        });
        assert!(try_answer(&mut pending, &mut state, &mut positions));
        assert_eq!(committed(&positions, "t", 0), Some(0));

        // Next poll asks for 2: gets the first two records, commit moves to 2.
        let (tx, mut rx) = poll(2);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 2,
            deadline: None,
        });
        assert!(try_answer(&mut pending, &mut state, &mut positions));
        let first = rx.try_recv().expect("reply").expect("ok");
        assert_eq!(
            first.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert_eq!(committed(&positions, "t", 0), Some(2));

        // Rest arrives later.
        let (tx, mut rx) = poll(10);
        let mut pending = Some(PendingPoll {
            reply: tx,
            max_records: 10,
            deadline: None,
        });
        assert!(try_answer(&mut pending, &mut state, &mut positions));
        let rest = rx.try_recv().expect("reply").expect("ok");
        assert_eq!(
            rest.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        assert_eq!(committed(&positions, "t", 0), Some(5));
    }

    #[test]
    fn error_queue_deduplicates_and_pops_in_order() {
        let mut queue = ErrorQueue::new();
        queue.push(KafkaError::NoOffsetStored);
        queue.push(KafkaError::NoOffsetStored);
        queue.push(KafkaError::ConnectionClosed);
        assert_eq!(queue.len(), 2, "duplicate messages are suppressed");
        assert!(matches!(queue.pop(), Some(KafkaError::NoOffsetStored)));
        assert!(matches!(queue.pop(), Some(KafkaError::ConnectionClosed)));
        assert!(queue.pop().is_none());
    }

    #[test]
    fn error_queue_is_capped_and_clearable() {
        let mut queue = ErrorQueue::new();
        for i in 0..(MAX_PENDING_ERRORS + 5) {
            queue.push(KafkaError::protocol(format!("error-{i}")));
        }
        assert_eq!(queue.len(), MAX_PENDING_ERRORS, "queue is bounded");
        // The oldest errors are kept, the excess was dropped.
        assert_eq!(queue.pop().unwrap().to_string(), "Protocol error: error-0");
        queue.clear();
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn header_import_is_used_for_reclaimed_records() {
        // Guards the `Header` import path used by reclaimed records in tests
        // above; a reclaimed record keeps its metadata unchanged.
        let record = ConsumerRecord {
            topic: "t".into(),
            partition: 0,
            offset: 7,
            timestamp: 1,
            key: None,
            value: Some(Bytes::from_static(b"v")),
            headers: vec![Header {
                key: "h".into(),
                value: Bytes::from_static(b"x"),
            }],
        };
        let mut state = FetchState::new(IsolationLevel::ReadUncommitted);
        state.reclaim(vec![record]);
        let taken = state.take(1);
        assert_eq!(taken[0].headers[0].key, "h");
    }
}
