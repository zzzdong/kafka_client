//! Exponential backoff used to schedule fetch retries.
//!
//! Failed fetches must not be retried in a hot loop: this tracker produces an
//! exponentially growing deadline (capped), which the orchestrator uses as the
//! next fetch wake-up time.

use std::time::{Duration, Instant};

/// Exponential backoff with a cap.
#[derive(Debug, Clone)]
pub(crate) struct Backoff {
    base: Duration,
    max: Duration,
    failures: u32,
    until: Option<Instant>,
}

impl Backoff {
    pub(crate) fn new(base: Duration, max: Duration) -> Self {
        Self {
            base,
            max,
            failures: 0,
            until: None,
        }
    }

    /// Delay after `failures` consecutive failures (1-based). The first failure
    /// waits `base`, then the delay doubles, capped at `max`.
    pub(crate) fn delay_after(failures: u32, base: Duration, max: Duration) -> Duration {
        let exponent = failures.saturating_sub(1).min(16);
        let factor = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
        base.saturating_mul(factor).min(max)
    }

    /// Whether a new attempt is allowed at `now`.
    pub(crate) fn ready(&self, now: Instant) -> bool {
        self.until.is_none_or(|until| now >= until)
    }

    /// Deadline of the pending backoff window, if any.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.until
    }

    /// Record a failure and arm the next attempt at `now + delay`.
    ///
    /// Returns the delay that was applied.
    pub(crate) fn fail(&mut self, now: Instant) -> Duration {
        self.failures = self.failures.saturating_add(1);
        let delay = Self::delay_after(self.failures, self.base, self.max);
        self.until = Some(now + delay);
        delay
    }

    /// Clear the backoff after a successful request.
    pub(crate) fn succeed(&mut self) {
        self.failures = 0;
        self.until = None;
    }

    /// Number of consecutive failures recorded since the last success.
    #[cfg(test)]
    pub(crate) fn failures(&self) -> u32 {
        self.failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: Duration = Duration::from_millis(100);
    const MAX: Duration = Duration::from_secs(3);

    #[test]
    fn backoff_is_exponential_then_capped() {
        assert_eq!(Backoff::delay_after(1, BASE, MAX), BASE);
        assert_eq!(Backoff::delay_after(2, BASE, MAX), BASE * 2);
        assert_eq!(Backoff::delay_after(3, BASE, MAX), BASE * 4);
        // 100ms * 2^4 = 1.6s is still below the cap ...
        assert_eq!(Backoff::delay_after(5, BASE, MAX), BASE * 16);
        // ... while 100ms * 2^5 = 3.2s is capped, as is 2s * 2^5.
        assert_eq!(Backoff::delay_after(6, BASE, MAX), MAX);
        assert_eq!(
            Backoff::delay_after(6, BASE, Duration::from_secs(2)),
            Duration::from_secs(2)
        );
        assert_eq!(
            Backoff::delay_after(u32::MAX, BASE, MAX),
            MAX,
            "overflow must not panic and must saturate at the cap"
        );
    }

    #[test]
    fn first_failure_blocks_until_deadline() {
        let mut backoff = Backoff::new(BASE, MAX);
        let t0 = Instant::now();
        assert!(backoff.ready(t0));
        assert_eq!(backoff.fail(t0), BASE);
        assert!(!backoff.ready(t0));
        assert!(!backoff.ready(t0 + BASE / 2));
        assert!(backoff.ready(t0 + BASE));
        assert_eq!(backoff.deadline(), Some(t0 + BASE));
    }

    #[test]
    fn consecutive_failures_grow_and_success_resets() {
        let mut backoff = Backoff::new(BASE, MAX);
        let t0 = Instant::now();
        assert_eq!(backoff.fail(t0), BASE);
        assert_eq!(backoff.fail(t0 + BASE), BASE * 2);
        assert_eq!(backoff.fail(t0 + BASE * 3), BASE * 4);
        assert_eq!(backoff.failures(), 3);

        backoff.succeed();
        assert_eq!(backoff.failures(), 0);
        assert!(backoff.deadline().is_none());
        assert!(backoff.ready(t0));
        assert_eq!(backoff.fail(t0), BASE, "delay restarts at base");
    }
}
