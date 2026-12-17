//! Backoff policy and delivery deadlines.
//!
//! The producer retries at the *partition chunk* level. Whether an error is
//! worth retrying is decided by the central [`KafkaError::is_retryable`]
//! policy (see [`crate::error`]); this module owns only the *timing*: jittered
//! exponential backoff and the enqueue-anchored delivery deadline. Producer
//! code that needs the decision calls `error.is_retryable()` directly instead
//! of keeping a second classification table here.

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
}
