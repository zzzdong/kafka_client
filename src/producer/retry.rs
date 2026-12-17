//! Backoff policy and delivery deadlines.
//!
//! The producer retries at the *partition chunk* level. Whether an error is
//! worth retrying is decided by the central [`KafkaError::is_retryable`]
//! policy (see [`crate::error`]); this module owns only the *timing*: jittered
//! exponential backoff and the enqueue-anchored delivery deadline. Producer
//! code that needs the decision calls `error.is_retryable()` directly instead
//! of keeping a second classification table here.
//!
//! [`ProducerConfig::retries`](super::ProducerConfig::retries) counts retries
//! **after** the initial attempt; [`fresh_chunk_attempts`] turns it into the
//! total attempt budget for a chunk that has not been attempted yet.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

/// Upper bound for a single backoff sleep.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// Jittered exponential backoff for a zero-based retry attempt.
///
/// `100ms, 200ms, 400ms, ...` with up to 100% jitter, capped at
/// [`MAX_BACKOFF`].
pub(crate) fn retry_delay(attempt: u32) -> Duration {
    let base_ms = 100u64.saturating_mul(1u64 << attempt.min(6));
    let jitter = rand::random_range(0..base_ms);
    Duration::from_millis(base_ms + jitter).min(MAX_BACKOFF)
}

/// Delivery deadline anchored at the record's enqueue time.
pub(crate) fn delivery_deadline(enqueued_at: Instant, delivery_timeout_ms: u64) -> Instant {
    enqueued_at + Duration::from_millis(delivery_timeout_ms)
}

/// Remaining time until `deadline`, or `None` once it has passed.
pub(crate) fn remaining_until(deadline: Instant) -> Option<Duration> {
    let now = Instant::now();
    (now < deadline).then(|| deadline.saturating_duration_since(now))
}

/// Total send attempts allowed for a chunk that has not been attempted yet.
///
/// `retries` counts retries **after** the initial attempt: `retries = 0` means
/// one initial attempt and no retries, `retries = 1` means the initial attempt
/// plus exactly one retry. A `MESSAGE_TOO_LARGE` split starts fresh chunks, so
/// each half gets this full budget. The addition saturates at `u32::MAX`; the
/// idempotent default `retries = i32::MAX` stays well below that, and every
/// attempt is additionally bounded by the chunk's delivery deadline.
pub(crate) fn fresh_chunk_attempts(retries: u32) -> u32 {
    retries.saturating_add(1)
}

/// Current wall-clock time in milliseconds since the Unix epoch.
pub(crate) fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::KafkaError;
    use kafka_client_protocol::KafkaErrorCode;
    use std::io;

    #[test]
    fn producer_retry_uses_the_central_classification() {
        // Errors the producer retries keep coming from the central policy; this
        // test pins the producer's expectations to it so a policy regression is
        // caught here too.
        assert!(
            KafkaError::io(io::Error::new(io::ErrorKind::ConnectionReset, "reset")).is_retryable()
        );
        assert!(KafkaError::ConnectionClosed.is_retryable());
        assert!(KafkaError::RequestTimeout.is_retryable());
        assert!(KafkaError::PartitionNotFound("t".into(), 0).is_retryable());
        assert!(KafkaError::TopicNotFound("t".into()).is_retryable());
        assert!(!KafkaError::InvalidConfiguration("bad".into()).is_retryable());
        // A decode/config I/O error (for example an oversized frame) is not a
        // transient transport failure.
        assert!(
            !KafkaError::io(io::Error::new(
                io::ErrorKind::InvalidData,
                "frame too large"
            ))
            .is_retryable()
        );
    }

    #[test]
    fn broker_error_codes_use_protocol_classification() {
        assert!(KafkaError::ProduceError(KafkaErrorCode::NOT_LEADER_OR_FOLLOWER).is_retryable());
        assert!(KafkaError::ProduceError(KafkaErrorCode::REQUEST_TIMED_OUT).is_retryable());
        assert!(KafkaError::ProduceError(KafkaErrorCode::from_i16(-1)).is_retryable());
        assert!(!KafkaError::ProduceError(KafkaErrorCode::MESSAGE_TOO_LARGE).is_retryable());
        assert!(!KafkaError::ProduceError(KafkaErrorCode::INVALID_REQUIRED_ACKS).is_retryable());
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        let first = retry_delay(0);
        let fourth = retry_delay(3);
        assert!(first >= Duration::from_millis(100));
        assert!(fourth >= Duration::from_millis(800));
        assert!(retry_delay(30) <= MAX_BACKOFF);
    }

    #[test]
    fn delivery_deadline_is_anchored_at_enqueue_time() {
        let enqueued = Instant::now();
        let deadline = delivery_deadline(enqueued, 50);
        assert!(deadline > enqueued);
        assert!(remaining_until(deadline).is_some());
        assert!(remaining_until(enqueued).is_none());
    }

    #[test]
    fn retry_budget_counts_retries_after_the_initial_attempt() {
        assert_eq!(
            fresh_chunk_attempts(0),
            1,
            "retries=0 must make exactly one attempt and never retry"
        );
        assert_eq!(
            fresh_chunk_attempts(1),
            2,
            "retries=1 is the initial attempt plus exactly one retry"
        );
        assert_eq!(fresh_chunk_attempts(2), 3);
        assert_eq!(
            fresh_chunk_attempts(i32::MAX as u32),
            i32::MAX as u32 + 1,
            "the idempotent default keeps a bounded, non-overflowing budget"
        );
        assert_eq!(
            fresh_chunk_attempts(u32::MAX),
            u32::MAX,
            "the budget saturates instead of overflowing"
        );
    }
}
