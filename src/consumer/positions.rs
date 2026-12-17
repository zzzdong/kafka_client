//! Offset / position tracking.
//!
//! Two positions are tracked per partition:
//!
//! * **fetch position** (`next`): the next offset the fetcher asks the broker
//!   for. It advances as soon as a batch is received, i.e. it also covers
//!   prefetched records that have not been handed to the caller yet.
//! * **delivered position** (`delivered`): the position right after the last
//!   record actually returned by `poll()` / `ConsumerStream`. Only this position
//!   is ever committed, so a crash cannot skip prefetched-but-undelivered
//!   records.
//!
//! Offset initialization (committed offsets, `auto.offset.reset`, ListOffsets)
//! lives here as well. Errors are propagated instead of being treated as "no
//! committed offset" (Q-03).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use crate::cluster::ClusterClient;
use crate::consumer::config::{AutoOffsetReset, ConsumerConfig};
use crate::consumer::types::ConsumerRecord;
use crate::consumer::util::{fetch_committed_offsets_raw, list_offset_for};
use crate::error::{KafkaError, Result};

/// ListOffsets sentinel: latest available offset.
pub(crate) const LATEST_TIMESTAMP: i64 = -1;
/// ListOffsets sentinel: earliest available offset.
pub(crate) const EARLIEST_TIMESTAMP: i64 = -2;

/// Next-fetch and delivered positions for every assigned partition.
#[derive(Debug, Default)]
pub(crate) struct Positions {
    next: HashMap<String, HashMap<i32, i64>>,
    delivered: HashMap<String, HashMap<i32, i64>>,
}

impl Positions {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Next offset the fetcher will request for a partition, if known.
    pub(crate) fn next_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        self.next
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .copied()
    }

    /// Set the fetch position of a partition.
    pub(crate) fn set_next(&mut self, topic: &str, partition: i32, offset: i64) {
        self.next
            .entry(topic.to_string())
            .or_default()
            .insert(partition, offset);
    }

    /// Set both the fetch and the delivered position (assignment / seek).
    ///
    /// The delivered position is overwritten exactly, not max-merged: seeking
    /// or resetting a partition backwards must also lower the position that a
    /// commit publishes, otherwise the commit would claim records that were
    /// never delivered at the new position.
    pub(crate) fn set_position(&mut self, topic: &str, partition: i32, offset: i64) {
        self.set_next(topic, partition, offset);
        self.set_delivered_exact(topic, partition, offset);
    }

    /// Overwrite the delivered position of a partition.
    pub(crate) fn set_delivered_exact(&mut self, topic: &str, partition: i32, offset: i64) {
        self.delivered
            .entry(topic.to_string())
            .or_default()
            .insert(partition, offset);
    }

    /// Compute the delivered-position updates for a batch of records without
    /// applying them.
    ///
    /// The caller applies the updates only after the records were successfully
    /// handed to the application (see `delivery`), so a cancelled poll never
    /// advances the commit position.
    pub(crate) fn delivered_updates(records: &[ConsumerRecord]) -> Vec<(String, i32, i64)> {
        let mut by_partition: HashMap<(String, i32), i64> = HashMap::new();
        for record in records {
            let next = record.offset + 1;
            let entry = by_partition
                .entry((record.topic.clone(), record.partition))
                .or_insert(next);
            *entry = (*entry).max(next);
        }
        by_partition
            .into_iter()
            .map(|((topic, partition), offset)| (topic, partition, offset))
            .collect()
    }

    /// Apply the monotonic (max) delivered-position updates produced by
    /// [`Self::delivered_updates`].
    pub(crate) fn apply_delivered(&mut self, updates: &[(String, i32, i64)]) {
        for (topic, partition, offset) in updates {
            let delivered = self.delivered.entry(topic.clone()).or_default();
            let entry = delivered.entry(*partition).or_insert(*offset);
            *entry = (*entry).max(*offset);
        }
    }

    /// Record that `records` were handed to the caller.
    ///
    /// This is the only place where the delivered position moves forward
    /// monotonically; seeks/initialization use [`Self::set_position`].
    #[cfg(test)]
    pub(crate) fn mark_delivered(&mut self, records: &[ConsumerRecord]) {
        let updates = Self::delivered_updates(records);
        self.apply_delivered(&updates);
    }

    /// Whether a partition has a usable (non-negative) fetch position.
    pub(crate) fn has_position(&self, topic: &str, partition: i32) -> bool {
        self.next_offset(topic, partition).is_some_and(|o| o >= 0)
    }

    /// Drop all positions (rebalance / unsubscribe).
    pub(crate) fn clear(&mut self) {
        self.next.clear();
        self.delivered.clear();
    }

    /// Keep only positions of partitions that remain assigned.
    pub(crate) fn retain_assignment(&mut self, assigned: &HashMap<String, Vec<i32>>) {
        self.next.retain(|topic, parts| {
            if let Some(assigned_partitions) = assigned.get(topic) {
                parts.retain(|p, _| assigned_partitions.contains(p));
                !parts.is_empty()
            } else {
                false
            }
        });
        self.delivered.retain(|topic, parts| {
            if let Some(assigned_partitions) = assigned.get(topic) {
                parts.retain(|p, _| assigned_partitions.contains(p));
                !parts.is_empty()
            } else {
                false
            }
        });
    }

    /// Snapshot of the delivered positions for the partitions still assigned.
    ///
    /// This is exactly what an offset commit should publish: partitions that
    /// were reassigned away are never committed, and prefetched records are not
    /// included.
    pub(crate) fn commit_payload(
        &self,
        assigned: &HashMap<String, Vec<i32>>,
    ) -> HashMap<String, Vec<(i32, i64)>> {
        let mut payload = HashMap::new();
        for (topic, parts) in &self.delivered {
            let Some(assigned_partitions) = assigned.get(topic) else {
                continue;
            };
            let filtered: Vec<(i32, i64)> = parts
                .iter()
                .filter(|(p, _)| assigned_partitions.contains(p))
                .map(|(p, o)| (*p, *o))
                .collect();
            if !filtered.is_empty() {
                payload.insert(topic.clone(), filtered);
            }
        }
        payload
    }
}

/// Validate a caller-provided seek offset.
///
/// Kafka offsets are non-negative; a negative value is a programming error and
/// would otherwise be treated as a "latest/earliest" sentinel and silently
/// fetch from the wrong position.
pub(crate) fn validate_seek_offset(offset: i64) -> Result<()> {
    if offset < 0 {
        return Err(KafkaError::InvalidConfiguration(format!(
            "seek offset must be non-negative, got {offset}"
        )));
    }
    Ok(())
}

/// Resolve the ListOffsets timestamp for a partition that has no usable
/// position yet.
///
/// `None` means `auto.offset.reset = none`: the partition has no position and
/// the caller must surface [`KafkaError::NoOffsetStored`] to the application
/// (the Kafka semantics are "poll throws", not "assign fails").
fn reset_timestamp(config: &ConsumerConfig) -> Option<i64> {
    match config.auto_offset_reset {
        AutoOffsetReset::Earliest => Some(EARLIEST_TIMESTAMP),
        AutoOffsetReset::Latest => Some(LATEST_TIMESTAMP),
        AutoOffsetReset::None => None,
    }
}

/// Resolve the offset to start fetching from after `auto.offset.reset` applies.
///
/// Used for OFFSET_OUT_OF_RANGE handling.
pub(crate) async fn resolve_reset_offset(
    cluster: &Arc<ClusterClient>,
    config: &ConsumerConfig,
    topic: &str,
    partition: i32,
) -> Result<i64> {
    let timestamp = reset_timestamp(config).ok_or(KafkaError::NoOffsetStored)?;
    list_offset_for(
        cluster,
        topic,
        partition,
        timestamp,
        config.isolation_level.as_i8(),
    )
    .await
}

/// Partitions that could not be given a position.
///
/// The only reason is `auto.offset.reset = none` with no committed offset: the
/// orchestrator reports [`KafkaError::NoOffsetStored`] on the next `poll()`
/// instead of failing the assignment or skipping the partition silently.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct InitOutcome {
    pub unresolved: Vec<(String, i32)>,
}

/// Initialise fetch/delivered positions for a direct-mode assignment.
///
/// Partitions without a position are resolved through ListOffsets according to
/// `auto.offset.reset`. Broker/ListOffsets failures are returned to the caller
/// so `subscribe()` / `assign()` can report them instead of silently leaving a
/// partition unfetchable. Partitions that cannot be resolved because
/// `auto.offset.reset = none` are reported in [`InitOutcome::unresolved`].
pub(crate) async fn init_direct_positions(
    cluster: &Arc<ClusterClient>,
    config: &ConsumerConfig,
    assigned: &HashMap<String, Vec<i32>>,
    positions: &mut Positions,
) -> Result<InitOutcome> {
    let mut outcome = InitOutcome::default();
    let mut missing: Vec<(String, i32)> = Vec::new();
    for (topic, partitions) in assigned {
        for partition in partitions {
            if !positions.has_position(topic, *partition) {
                missing.push((topic.clone(), *partition));
            }
        }
    }
    for (topic, partition) in missing {
        let Some(timestamp) = reset_timestamp(config) else {
            outcome.unresolved.push((topic, partition));
            continue;
        };
        let offset = list_offset_for(
            cluster,
            &topic,
            partition,
            timestamp,
            config.isolation_level.as_i8(),
        )
        .await?;
        positions.set_position(&topic, partition, offset);
    }
    Ok(outcome)
}

/// Initialise positions for a group-mode assignment.
///
/// Committed offsets are fetched from the group coordinator; partitions without
/// a committed offset fall back to `auto.offset.reset`. Protocol or broker
/// errors are propagated — an offset-fetch failure is never interpreted as "no
/// committed offset" (Q-03), because that would silently skip data by resetting
/// to latest.
pub(crate) async fn init_group_positions(
    cluster: &Arc<ClusterClient>,
    config: &ConsumerConfig,
    group_id: &str,
    coordinator: SocketAddr,
    assigned: &HashMap<String, Vec<i32>>,
    positions: &mut Positions,
) -> Result<InitOutcome> {
    let mut outcome = InitOutcome::default();
    let mut missing: Vec<(String, i32)> = Vec::new();
    for (topic, partitions) in assigned {
        for partition in partitions {
            if !positions.has_position(topic, *partition) {
                missing.push((topic.clone(), *partition));
            }
        }
    }
    if missing.is_empty() {
        return Ok(outcome);
    }

    // Only ask the coordinator when at least one partition has no position yet.
    // READ_COMMITTED requires stable offsets (`require_stable = true`).
    let committed = fetch_committed_offsets_raw(
        cluster,
        group_id,
        coordinator,
        assigned,
        config.isolation_level.is_read_committed(),
    )
    .await?;

    for (topic, partition) in missing {
        if let Some(offset) = committed
            .get(&topic)
            .and_then(|parts| parts.get(&partition))
            .copied()
            .filter(|offset| *offset >= 0)
        {
            positions.set_position(&topic, partition, offset);
        } else if let Some(timestamp) = reset_timestamp(config) {
            let offset = list_offset_for(
                cluster,
                &topic,
                partition,
                timestamp,
                config.isolation_level.as_i8(),
            )
            .await?;
            positions.set_position(&topic, partition, offset);
        } else {
            outcome.unresolved.push((topic, partition));
        }
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::types::ConsumerRecord;
    use bytes::Bytes;

    fn record(topic: &str, partition: i32, offset: i64) -> ConsumerRecord {
        ConsumerRecord {
            topic: topic.to_string(),
            partition,
            offset,
            timestamp: 0,
            key: None,
            value: Some(Bytes::new()),
            headers: Vec::new(),
        }
    }

    fn assigned(pairs: &[(&str, &[i32])]) -> HashMap<String, Vec<i32>> {
        pairs
            .iter()
            .map(|(t, ps)| (t.to_string(), ps.to_vec()))
            .collect()
    }

    #[test]
    fn negative_seek_offsets_are_rejected() {
        assert!(validate_seek_offset(0).is_ok());
        assert!(validate_seek_offset(42).is_ok());
        let err = validate_seek_offset(-1).expect_err("negative seek offset");
        assert!(matches!(err, KafkaError::InvalidConfiguration(_)));
        assert!(err.to_string().contains("non-negative"));
    }

    #[test]
    fn delivered_position_advances_only_on_delivery() {
        let mut positions = Positions::new();
        positions.set_position("t", 0, 10);
        positions.set_next("t", 0, 15);
        assert_eq!(positions.next_offset("t", 0), Some(15));

        positions.mark_delivered(&[record("t", 0, 10), record("t", 0, 11)]);
        let payload = positions.commit_payload(&assigned(&[("t", &[0])]));
        assert_eq!(
            payload["t"],
            vec![(0, 12)],
            "only delivered records are committed"
        );
    }

    #[test]
    fn mark_delivered_is_monotonic() {
        let mut positions = Positions::new();
        positions.set_position("t", 0, 10);
        positions.mark_delivered(&[record("t", 0, 20)]);
        positions.mark_delivered(&[record("t", 0, 15)]);
        let payload = positions.commit_payload(&assigned(&[("t", &[0])]));
        assert_eq!(payload["t"], vec![(0, 21)]);
    }

    #[test]
    fn seek_backward_lowers_delivered_position() {
        let mut positions = Positions::new();
        positions.set_position("t", 0, 10);
        // Deliver records 10 and 11: the delivered position becomes 12.
        positions.mark_delivered(&[record("t", 0, 10), record("t", 0, 11)]);
        assert_eq!(
            positions.commit_payload(&assigned(&[("t", &[0])]))["t"],
            vec![(0, 12)]
        );

        // Seek back to offset 4: the commit position must move back to 4 so a
        // crash after the seek cannot commit past undelivered records.
        positions.set_position("t", 0, 4);
        assert_eq!(positions.next_offset("t", 0), Some(4));
        assert_eq!(
            positions.commit_payload(&assigned(&[("t", &[0])]))["t"],
            vec![(0, 4)],
            "seek backwards must lower the delivered position"
        );

        // Delivering new records from the seek position advances it again.
        positions.mark_delivered(&[record("t", 0, 4)]);
        assert_eq!(
            positions.commit_payload(&assigned(&[("t", &[0])]))["t"],
            vec![(0, 5)]
        );
    }

    #[test]
    fn delivered_updates_only_apply_when_committed() {
        let records = [record("t", 0, 10), record("t", 0, 11), record("t", 1, 0)];
        let updates = Positions::delivered_updates(&records);
        let mut positions = Positions::new();
        positions.set_position("t", 0, 10);
        positions.set_position("t", 1, 0);
        // Updates computed but not applied: commit payload stays at the
        // initialization positions.
        let mut initial = positions.commit_payload(&assigned(&[("t", &[0, 1])]))["t"].clone();
        initial.sort_unstable();
        assert_eq!(initial, vec![(0, 10), (1, 0)]);
        positions.apply_delivered(&updates);
        let mut payload = positions.commit_payload(&assigned(&[("t", &[0, 1])]))["t"].clone();
        payload.sort_unstable();
        assert_eq!(payload, vec![(0, 12), (1, 1)]);
    }

    #[test]
    fn commit_payload_skips_unassigned_partitions() {
        let mut positions = Positions::new();
        positions.set_position("t", 0, 5);
        positions.set_position("t", 1, 7);
        positions.set_position("other", 0, 9);
        let payload = positions.commit_payload(&assigned(&[("t", &[0])]));
        assert_eq!(payload.len(), 1);
        assert_eq!(payload["t"], vec![(0, 5)]);
    }

    #[test]
    fn retain_assignment_drops_reassigned_partitions() {
        let mut positions = Positions::new();
        positions.set_position("t", 0, 5);
        positions.set_position("t", 1, 7);
        positions.retain_assignment(&assigned(&[("t", &[0])]));
        assert_eq!(positions.next_offset("t", 0), Some(5));
        assert_eq!(positions.next_offset("t", 1), None);
        let payload = positions.commit_payload(&assigned(&[("t", &[0])]));
        assert_eq!(payload["t"], vec![(0, 5)]);
    }

    #[test]
    fn has_position_requires_non_negative_offset() {
        let mut positions = Positions::new();
        assert!(!positions.has_position("t", 0));
        positions.set_next("t", 0, -1);
        assert!(!positions.has_position("t", 0));
        positions.set_next("t", 0, 0);
        assert!(positions.has_position("t", 0));
    }
}
