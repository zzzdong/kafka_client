use std::collections::HashMap;
use tokio::sync::{mpsc, oneshot};

use crate::consumer::types::ConsumerCommand;
use crate::error::{KafkaError, Result};

// ===========================================================================
// OffsetHandle — offset management (shared between Direct and Group modes)
// ===========================================================================
/// Handle for inspecting and changing a consumer's fetch positions.
///
/// Obtained from [`Consumer::offsets`](crate::Consumer::offsets). Every method
/// returns a [`Result`]: a dropped/terminated consumer (the background task
/// closed its command channel), or a request the orchestrator rejected (for
/// example a negative offset passed to [`set`](Self::set)), is reported as an
/// error instead of being silently ignored.
pub struct OffsetHandle {
    pub(crate) cmd_tx: mpsc::UnboundedSender<ConsumerCommand>,
}

impl OffsetHandle {
    /// Commit the delivered positions (group mode only; a no-op in direct
    /// mode).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated, and the broker/group error if the commit was rejected
    /// (for example [`KafkaError::RebalanceRequired`] while the group is
    /// rebalancing).
    pub async fn commit(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::Commit { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Return the next fetch offset for `topic`/`partition`.
    ///
    /// `Ok(None)` means the partition has no position yet (for example before
    /// subscription/assignment, after a reset, or when offset initialization is
    /// still pending). It is never used to hide a failure: if the consumer
    /// background task is gone or the request cannot be answered, this returns
    /// `Err(KafkaError::ConnectionClosed)`.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated.
    pub async fn get(&self, topic: &str, partition: i32) -> Result<Option<i64>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::GetOffset {
                topic: topic.to_string(),
                partition,
                reply: tx,
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Set the next fetch offset for `topic`/`partition`.
    ///
    /// The position is updated and any in-flight fetch result for the partition
    /// is invalidated before this returns `Ok(())`. A negative `offset` is
    /// rejected by the orchestrator with
    /// [`KafkaError::InvalidConfiguration`]; send/ack failures are returned as
    /// [`KafkaError::ConnectionClosed`].
    ///
    /// # Errors
    ///
    /// * [`KafkaError::InvalidConfiguration`] for a negative offset.
    /// * [`KafkaError::ConnectionClosed`] if the consumer background task is
    ///   gone.
    pub async fn set(&self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::SetOffset {
                topic: topic.to_string(),
                partition,
                offset,
                reply: tx,
            })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }
}

// ===========================================================================
// GroupHandle — group coordination (only meaningful in Group mode)
// ===========================================================================
/// Handle for group-coordination state and operations.
///
/// Obtained from [`Consumer::group`](crate::Consumer::group). Query methods
/// return a [`Result`] so a terminated consumer (or a failed query) surfaces as
/// an error instead of silently looking like "empty assignment", "generation 0"
/// or an empty member id.
pub struct GroupHandle {
    pub(crate) cmd_tx: mpsc::UnboundedSender<ConsumerCommand>,
}

impl GroupHandle {
    /// Send a heartbeat to the group coordinator now.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated, and the group/broker error if the heartbeat was
    /// rejected.
    pub async fn heartbeat(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::Heartbeat { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Leave the consumer group and clear the local assignment.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated, and the broker error if `LeaveGroup` failed.
    pub async fn leave(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::Leave { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Current partition assignment (`topic -> partitions`).
    ///
    /// In direct mode this is the set of partitions assigned by
    /// `subscribe()`/`assign()`; in group mode it is the assignment received
    /// from the group leader. An empty map while the consumer is alive means no
    /// assignment yet (or the consumer rejoined and is waiting for a new one).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated.
    pub async fn assignment(&self) -> Result<HashMap<String, Vec<i32>>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::GetAssignment { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }

    /// Current group generation (for transactional offset commits).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated.
    pub async fn generation(&self) -> Result<i32> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::GetGroupMetadata { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        let metadata = rx.await.map_err(|_| KafkaError::ConnectionClosed)??;
        Ok(metadata.0)
    }

    /// Current member id (for transactional offset commits).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated.
    pub async fn member_id(&self) -> Result<String> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::GetGroupMetadata { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        let metadata = rx.await.map_err(|_| KafkaError::ConnectionClosed)??;
        Ok(metadata.1)
    }

    /// Commit the delivered positions of the group (same as
    /// [`OffsetHandle::commit`]).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::ConnectionClosed`] if the consumer background task
    /// has terminated, and the group/broker error if the commit was rejected.
    pub async fn commit(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ConsumerCommand::Commit { reply: tx })
            .map_err(|_| KafkaError::ConnectionClosed)?;
        rx.await.map_err(|_| KafkaError::ConnectionClosed)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A handle whose consumer background task has gone away: every request must
    /// surface `ConnectionClosed` instead of a default/None value.
    fn closed_channel() -> mpsc::UnboundedSender<ConsumerCommand> {
        let (tx, rx) = mpsc::unbounded_channel();
        drop(rx);
        tx
    }

    fn offset_handle() -> OffsetHandle {
        OffsetHandle {
            cmd_tx: closed_channel(),
        }
    }

    fn group_handle() -> GroupHandle {
        GroupHandle {
            cmd_tx: closed_channel(),
        }
    }

    #[tokio::test]
    async fn offset_handle_reports_closed_consumer() {
        let handle = offset_handle();
        assert!(matches!(
            handle.get("t", 0).await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.set("t", 0, 5).await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.commit().await,
            Err(KafkaError::ConnectionClosed)
        ));
    }

    #[tokio::test]
    async fn group_handle_reports_closed_consumer() {
        let handle = group_handle();
        assert!(matches!(
            handle.assignment().await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.generation().await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.member_id().await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.heartbeat().await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.leave().await,
            Err(KafkaError::ConnectionClosed)
        ));
        assert!(matches!(
            handle.commit().await,
            Err(KafkaError::ConnectionClosed)
        ));
    }
}
