//! Request epoch tracking for fetch invalidation.
//!
//! Two levels of invalidation are needed:
//!
//! * **assignment generation** — bumped whenever the whole assignment changes
//!   (subscribe / assign / rebalance). Every in-flight response from the
//!   previous assignment is discarded.
//! * **partition epoch** — bumped by `seek()` / offset resets. Only the
//!   affected partition's in-flight response and buffered batch are discarded;
//!   other partitions of the same fetch response stay valid.
//!
//! Keeping this state in a small dedicated type makes the invalidation rules
//! unit testable without a broker.

use std::collections::HashMap;

/// Generations and per-partition epochs of fetch requests.
#[derive(Debug, Default)]
pub(crate) struct RequestEpochs {
    generation: u64,
    partitions: HashMap<(String, i32), u64>,
}

impl RequestEpochs {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Current assignment generation.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Invalidate every in-flight request and return the new generation.
    pub(crate) fn begin_new_assignment(&mut self) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.generation
    }

    /// Whether a response tagged with `generation` still belongs to the current
    /// assignment.
    pub(crate) fn is_current_generation(&self, generation: u64) -> bool {
        generation == self.generation
    }

    /// Epoch to tag the next request for a partition (creating the entry if
    /// needed).
    #[cfg(test)]
    pub(crate) fn partition_epoch(&mut self, topic: &str, partition: i32) -> u64 {
        *self
            .partitions
            .entry((topic.to_string(), partition))
            .or_insert(0)
    }

    /// Invalidate the in-flight requests of one partition and return its new
    /// epoch.
    pub(crate) fn invalidate_partition(&mut self, topic: &str, partition: i32) -> u64 {
        let epoch = self
            .partitions
            .entry((topic.to_string(), partition))
            .or_insert(0);
        *epoch = epoch.wrapping_add(1);
        *epoch
    }

    /// Current epoch of a partition without creating an entry (0 if never
    /// bumped).
    pub(crate) fn current_partition_epoch(&self, topic: &str, partition: i32) -> u64 {
        self.partitions
            .get(&(topic.to_string(), partition))
            .copied()
            .unwrap_or(0)
    }

    /// Whether a response for `topic/partition` tagged with `epoch` is still
    /// valid.
    pub(crate) fn is_current_partition_epoch(
        &self,
        topic: &str,
        partition: i32,
        epoch: u64,
    ) -> bool {
        self.current_partition_epoch(topic, partition) == epoch
    }

    /// Drop epochs of partitions that are no longer assigned.
    pub(crate) fn retain_assignment(&mut self, assigned: &HashMap<String, Vec<i32>>) {
        self.partitions.retain(|(topic, partition), _| {
            assigned
                .get(topic)
                .is_some_and(|partitions| partitions.contains(partition))
        });
    }

    /// Number of tracked partitions (tests / diagnostics).
    #[cfg(test)]
    pub(crate) fn tracked_partitions(&self) -> usize {
        self.partitions.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assigned(pairs: &[(&str, &[i32])]) -> HashMap<String, Vec<i32>> {
        pairs
            .iter()
            .map(|(topic, partitions)| (topic.to_string(), partitions.to_vec()))
            .collect()
    }

    #[test]
    fn new_partitions_start_at_epoch_zero() {
        let mut epochs = RequestEpochs::new();
        assert_eq!(epochs.partition_epoch("t", 0), 0);
        assert_eq!(epochs.generation(), 0);
    }

    #[test]
    fn seek_invalidates_only_the_seeked_partition() {
        let mut epochs = RequestEpochs::new();
        let partition_0 = epochs.partition_epoch("t", 0);
        let partition_1 = epochs.partition_epoch("t", 1);

        let new_epoch = epochs.invalidate_partition("t", 0);
        assert_eq!(new_epoch, partition_0 + 1);
        assert!(
            !epochs.is_current_partition_epoch("t", 0, partition_0),
            "in-flight response for the seeked partition is stale"
        );
        assert!(
            epochs.is_current_partition_epoch("t", 0, new_epoch),
            "response from after the seek is valid"
        );
        assert!(
            epochs.is_current_partition_epoch("t", 1, partition_1),
            "other partitions of the same response stay valid"
        );
    }

    #[test]
    fn rebalance_invalidates_every_in_flight_request() {
        let mut epochs = RequestEpochs::new();
        let partition_0 = epochs.partition_epoch("t", 0);
        let partition_1 = epochs.partition_epoch("t", 1);
        let generation = epochs.generation();

        epochs.begin_new_assignment();
        assert_eq!(epochs.generation(), generation + 1);
        assert!(!epochs.is_current_generation(generation));
        assert!(epochs.is_current_generation(generation + 1));
        // Per-partition epochs are independent of the generation and are
        // re-checked against the assignment.
        assert!(epochs.is_current_partition_epoch("t", 0, partition_0));
        assert!(epochs.is_current_partition_epoch("t", 1, partition_1));
    }

    #[test]
    fn retain_assignment_drops_reassigned_partitions() {
        let mut epochs = RequestEpochs::new();
        epochs.partition_epoch("t", 0);
        epochs.partition_epoch("t", 1);
        assert_eq!(epochs.tracked_partitions(), 2);
        epochs.retain_assignment(&assigned(&[("t", &[0])]));
        assert_eq!(epochs.tracked_partitions(), 1);
        assert_eq!(
            epochs.partition_epoch("t", 1),
            0,
            "re-added partition starts fresh"
        );
    }

    #[test]
    fn epoch_bumps_survive_wrapping() {
        let mut epochs = RequestEpochs::new();
        epochs.partitions.insert(("t".to_string(), 0), u64::MAX);
        assert_eq!(epochs.invalidate_partition("t", 0), 0);
    }
}
