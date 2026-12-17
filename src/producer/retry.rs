//! Retry classification, backoff policy and delivery deadlines.
//!
//! The producer retries at the *partition chunk* level. Keeping the policy in
//! one module (instead of open-coding loops in the sender) means every retry
//! path shares the same error classification, jittered exponential backoff and
//! enqueue-anchored delivery deadline.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use kafka_client_protocol::KafkaErrorCode;

use crate::error::KafkaError;

/// Upper bound for a single backoff sleep.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// Whether an error is worth retrying at the producer level.
///
/// Covers transport failures, broker error codes flagged retriable by the
/// protocol, an unknown server error (`-1`, which may be transient during
/// leader movement), and metadata misses that a refresh can resolve.
pub(crate) fn is_retryable_error(err: &KafkaError) -> bool {
    match err {
        KafkaError::Io(_)
        | KafkaError::ConnectionClosed
        | KafkaError::RequestTimeout
        | KafkaError::CorrelationIdMismatch { .. } => true,
        KafkaError::ProduceError(code)
        | KafkaError::TransactionError(code)
        | KafkaError::OffsetCommitError(code) => {
            code.is_retriable() || is_unknown_server_error(*code)
        }
        KafkaError::GroupError { error, .. } => error.is_retriable(),
        KafkaError::TopicNotFound(_) | KafkaError::PartitionNotFound(_, _) => true,
        _ => false,
    }
}

/// UNKNOWN_SERVER_ERROR (`-1`) is not in the protocol's retriable table but is
/// commonly transient (for example during a leader election). Retrying it is
/// safe because the delivery deadline bounds the loop.
fn is_unknown_server_error(code: KafkaErrorCode) -> bool {
    code == KafkaErrorCode::from_i16(-1)
}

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

    #[test]
    fn transport_errors_are_retryable() {
        assert!(is_retryable_error(&KafkaError::Io("reset".into())));
        assert!(is_retryable_error(&KafkaError::ConnectionClosed));
        assert!(is_retryable_error(&KafkaError::RequestTimeout));
        assert!(is_retryable_error(&KafkaError::PartitionNotFound(
            "t".into(),
            0
        )));
        assert!(!is_retryable_error(&KafkaError::InvalidConfiguration(
            "bad".into()
        )));
    }

    #[test]
    fn broker_error_codes_use_protocol_classification() {
        assert!(is_retryable_error(&KafkaError::ProduceError(
            KafkaErrorCode::NOT_LEADER_OR_FOLLOWER
        )));
        assert!(is_retryable_error(&KafkaError::ProduceError(
            KafkaErrorCode::REQUEST_TIMED_OUT
        )));
        assert!(is_retryable_error(&KafkaError::ProduceError(
            KafkaErrorCode::from_i16(-1)
        )));
        assert!(!is_retryable_error(&KafkaError::ProduceError(
            KafkaErrorCode::MESSAGE_TOO_LARGE
        )));
        assert!(!is_retryable_error(&KafkaError::ProduceError(
            KafkaErrorCode::INVALID_REQUIRED_ACKS
        )));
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
