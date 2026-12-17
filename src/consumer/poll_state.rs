//! `max.poll.interval` tracking.
//!
//! The official Kafka clients enforce `max.poll.interval.ms` on the client side:
//! the heartbeat thread keeps the group membership alive, but when the
//! application stops calling `poll()` for longer than the interval the consumer
//! is expected to leave the group and rejoin on the next poll. This module
//! contains the pure state machine for that decision so it can be unit tested
//! without a broker or a network.

use std::time::{Duration, Instant};

/// Tracks the time of the last poll and reports when the configured maximum
/// poll interval has been exceeded.
#[derive(Debug)]
pub(crate) struct PollIntervalTracker {
    max_interval: Duration,
    last_poll_at: Option<Instant>,
}

impl PollIntervalTracker {
    pub(crate) fn new(max_interval: Duration) -> Self {
        Self {
            max_interval,
            last_poll_at: None,
        }
    }

    /// Record a poll at `now` and return whether the gap since the previous poll
    /// exceeded `max_interval`.
    ///
    /// The first poll never exceeds the interval. After an exceeded interval the
    /// clock restarts at `now`, so the next poll starts a fresh window.
    pub(crate) fn observe(&mut self, now: Instant) -> bool {
        let exceeded = self
            .last_poll_at
            .map(|last| now.saturating_duration_since(last) > self.max_interval)
            .unwrap_or(false);
        self.last_poll_at = Some(now);
        exceeded
    }

    /// Reset the polling clock (e.g. when the assignment is reset).
    pub(crate) fn reset(&mut self) {
        self.last_poll_at = None;
    }
}

/// Counts consecutive offset-initialization failures so the orchestrator can
/// report a persistent initialization error to a waiting poll instead of only
/// logging and retrying forever.
#[derive(Debug)]
pub(crate) struct InitFailureTracker {
    failures: u32,
    threshold: u32,
}

impl InitFailureTracker {
    pub(crate) fn new(threshold: u32) -> Self {
        Self {
            failures: 0,
            threshold: threshold.max(1),
        }
    }

    /// Record a failure. Returns `true` once the failure streak reached the
    /// threshold (i.e. the error should be surfaced to the caller).
    pub(crate) fn on_failure(&mut self) -> bool {
        self.failures = self.failures.saturating_add(1);
        self.failures >= self.threshold
    }

    /// Reset the streak after a successful initialization.
    pub(crate) fn on_success(&mut self) {
        self.failures = 0;
    }

    #[cfg(test)]
    pub(crate) fn failures(&self) -> u32 {
        self.failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn first_poll_never_exceeds() {
        let mut tracker = PollIntervalTracker::new(secs(10));
        let t0 = Instant::now();
        assert!(!tracker.observe(t0));
    }

    #[test]
    fn gap_within_interval_is_allowed() {
        let mut tracker = PollIntervalTracker::new(secs(10));
        let t0 = Instant::now();
        assert!(!tracker.observe(t0));
        assert!(!tracker.observe(t0 + secs(5)));
        assert!(!tracker.observe(t0 + secs(14)));
    }

    #[test]
    fn exact_interval_boundary_is_allowed() {
        let mut tracker = PollIntervalTracker::new(secs(10));
        let t0 = Instant::now();
        assert!(!tracker.observe(t0));
        // `>` not `>=`: a poll exactly at the boundary is still in time.
        assert!(!tracker.observe(t0 + secs(10)));
    }

    #[test]
    fn gap_beyond_interval_exceeds_once_and_restarts_clock() {
        let mut tracker = PollIntervalTracker::new(secs(10));
        let t0 = Instant::now();
        assert!(!tracker.observe(t0));

        let t1 = t0 + secs(30);
        assert!(tracker.observe(t1), "30s gap exceeds a 10s interval");

        // The clock restarted at t1: the next poll is evaluated against t1,
        // not against the original t0.
        assert!(!tracker.observe(t1 + secs(4)));
        assert!(tracker.observe(t1 + secs(20)));
    }

    #[test]
    fn reset_clears_the_previous_timestamp() {
        let mut tracker = PollIntervalTracker::new(secs(1));
        let t0 = Instant::now();
        assert!(!tracker.observe(t0));
        tracker.reset();
        assert!(!tracker.observe(t0 + secs(60)));
    }
}

#[cfg(test)]
mod init_failure_tests {
    use super::*;

    #[test]
    fn initialization_errors_are_reported_only_after_the_threshold() {
        let mut tracker = InitFailureTracker::new(3);
        assert!(!tracker.on_failure(), "1st failure: retry quietly");
        assert!(!tracker.on_failure(), "2nd failure: retry quietly");
        assert!(tracker.on_failure(), "3rd failure: report to the poll");
        assert!(
            tracker.on_failure(),
            "persistent failure keeps being reported"
        );
        assert_eq!(tracker.failures(), 4);
    }

    #[test]
    fn a_successful_initialization_resets_the_streak() {
        let mut tracker = InitFailureTracker::new(3);
        assert!(!tracker.on_failure());
        assert!(!tracker.on_failure());
        tracker.on_success();
        assert_eq!(tracker.failures(), 0);
        assert!(!tracker.on_failure(), "streak restarts after success");
        assert!(!tracker.on_failure());
        assert!(tracker.on_failure());
    }

    #[test]
    fn threshold_of_one_reports_immediately() {
        let mut tracker = InitFailureTracker::new(0);
        assert!(tracker.on_failure());
    }
}
