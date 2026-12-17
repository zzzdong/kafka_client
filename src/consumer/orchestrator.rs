//! ConsumerOrchestrator — the single background task driving a consumer.
//!
//! ```text
//! Consumer (public facade)
//!   └── cmd_tx → ConsumerOrchestrator
//!                  ├── Fetcher          fetch sessions, scheduling, filtering
//!                  ├── Positions        fetch/delivered offset tracking
//!                  ├── GroupSession     commit / heartbeat / leave RPCs
//!                  ├── GroupCoordinator (group mode only: join/sync/heartbeat)
//!                  └── poll bookkeeping max.poll.interval
//! ```
//!
//! Delivery is pull-based: a [`ConsumerCommand::Poll`] carries the reply channel
//! and is answered by the orchestrator with at most `max_records` records. There
//! is no internal record queue; buffered records live in per-partition cursors
//! (bounded) plus a small redelivery buffer, so `seek()` can invalidate buffered
//! data deterministically and a poll can never exceed `max_poll_records`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::interval;
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::consumer::config::ConsumerConfig;
use crate::consumer::delivery::{self, PendingPoll};
use crate::consumer::fetcher::Fetcher;
use crate::consumer::group_coordinator::{
    GroupCommand, GroupCoordinatorHandle, GroupEvent, spawn_group_coordinator,
};
use crate::consumer::group_rpc::{CLOSE_RPC_TIMEOUT, GroupSession, JoinIntent};
use crate::consumer::poll_state::{InitFailureTracker, PollIntervalTracker};
use crate::consumer::positions::{
    InitOutcome, Positions, init_direct_positions, init_group_positions, validate_seek_offset,
};
use crate::consumer::types::{ConsumerCommand, ConsumerMode, FetchOutcome, FetchParams};
use crate::error::{KafkaError, Result};
use kafka_client_protocol::KafkaErrorCode;

/// How long to wait before retrying partitions that are not fetchable yet.
const UNAVAILABLE_RETRY: Duration = Duration::from_millis(500);
/// Consecutive offset-initialization failures before the error is reported to a
/// waiting poll (instead of only being logged / retried).
const INIT_FAILURE_THRESHOLD: u32 = 3;

// ===========================================================================
// Spawn entry point
// ===========================================================================

pub(crate) fn spawn_consumer_task(
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,
    cmd_rx: mpsc::UnboundedReceiver<ConsumerCommand>,
) {
    let mode = if config.group_id.is_none() {
        ConsumerMode::Direct
    } else {
        ConsumerMode::Group
    };

    let fetch_params = FetchParams {
        timeout_ms: config.max_wait.as_millis() as i32,
        min_bytes: config.min_bytes,
        max_bytes: config.max_bytes,
        partition_max_bytes: config.partition_max_bytes,
        isolation_level: config.isolation_level.as_i8(),
    };

    let (fetcher, fetch_result_rx) = Fetcher::spawn(cluster.clone(), &config, fetch_params);

    let (group_coordinator, group_event_rx) = if mode == ConsumerMode::Group {
        let (handle, rx) = spawn_group_coordinator(cluster.clone(), config.clone());
        (Some(handle), Some(rx))
    } else {
        (None, None)
    };

    let poll_interval = PollIntervalTracker::new(config.max_poll_interval);

    tokio::spawn(async move {
        let mut orchestrator = ConsumerOrchestrator {
            mode,
            cluster,
            config,
            positions: Positions::new(),
            fetcher,
            assignment: HashMap::new(),
            intent: JoinIntent::new(),
            cmd_rx,
            fetch_result_rx,
            fetch_result_closed: false,
            group: GroupSession::new(),
            group_coordinator,
            group_event_rx,
            fetching: false,
            pending_poll: None,
            poll_interval,
            pending_subscribe_reply: None,
            pending_subscribe_deadline: None,
            retry_deadline: None,
            init_failures: InitFailureTracker::new(INIT_FAILURE_THRESHOLD),
            shutdown: false,
            shutdown_ack: None,
        };
        orchestrator.run().await;
    });
}

/// The consumer background task.
struct ConsumerOrchestrator {
    mode: ConsumerMode,
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,

    // Offset tracking
    positions: Positions,

    // Fetch pipeline
    fetcher: Fetcher,
    fetch_result_rx: mpsc::UnboundedReceiver<FetchOutcome>,
    /// Set when the fetch manager's response channel closes (the background
    /// fetch tasks are gone); disables the response branch and fails waiting
    /// polls instead of letting them hang.
    fetch_result_closed: bool,

    // Assignment
    assignment: HashMap<String, Vec<i32>>,
    /// Whether (and for which topics) the consumer wants to be in the group.
    intent: JoinIntent,

    // Group mode
    group: GroupSession,
    group_coordinator: Option<GroupCoordinatorHandle>,
    group_event_rx: Option<mpsc::UnboundedReceiver<GroupEvent>>,

    // Delivery
    /// Set once the caller starts polling: fetches are not started before that,
    /// so records are never buffered for a consumer nobody reads from.
    fetching: bool,
    pending_poll: Option<PendingPoll>,
    poll_interval: PollIntervalTracker,

    // Lifecycle
    cmd_rx: mpsc::UnboundedReceiver<ConsumerCommand>,
    shutdown: bool,
    pending_subscribe_reply: Option<oneshot::Sender<Result<()>>>,
    pending_subscribe_deadline: Option<tokio::time::Instant>,
    /// Deadline of the next fetch retry (backoff or unavailable partition).
    retry_deadline: Option<tokio::time::Instant>,
    /// Consecutive offset-initialization failures (offset fetch / ListOffsets);
    /// after a few the error is reported to the waiting poll.
    init_failures: InitFailureTracker,
    /// Resolved after clean shutdown (final commit + leave group + session close).
    shutdown_ack: Option<oneshot::Sender<()>>,
}

impl ConsumerOrchestrator {
    // ==================================================================
    // Event loop
    // ==================================================================

    async fn run(&mut self) {
        // The auto-commit interval is only created when it is actually used:
        // `auto_commit_interval` may legitimately be zero in direct mode or
        // with `auto_commit = false` (L3), and `tokio::time::interval` panics on
        // a zero period.
        let mut commit_interval = if self.mode == ConsumerMode::Group && self.config.auto_commit {
            let mut commit_interval = interval(self.config.auto_commit_interval);
            commit_interval.reset();
            Some(commit_interval)
        } else {
            None
        };

        loop {
            if self.shutdown {
                break;
            }

            let poll_deadline = self.pending_poll.as_ref().and_then(|poll| poll.deadline);
            let retry_deadline = self.retry_deadline;
            let subscribe_deadline = self.pending_subscribe_deadline;

            tokio::select! {
                biased;
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(cmd) => self.handle_command(cmd).await,
                        None => self.shutdown = true,
                    }
                }
                outcome = self.fetch_result_rx.recv(), if !self.fetch_result_closed => {
                    match outcome {
                        Some(outcome) => self.handle_fetch_outcome(outcome).await,
                        None => {
                            // The fetch manager is gone; any waiting poll must
                            // fail instead of hanging forever.
                            warn!("Fetch manager stopped unexpectedly; failing pending polls");
                            self.fetch_result_closed = true;
                            self.fail_pending_poll(KafkaError::ConnectionClosed);
                            self.fail_pending_subscribe(KafkaError::ConnectionClosed);
                        }
                    }
                }
                event = recv_group_event(&mut self.group_event_rx), if self.group_event_rx.is_some() => {
                    match event {
                        Some(event) => self.handle_group_event(event).await,
                        None => {
                            debug!("Group coordinator exited");
                            self.group_event_rx = None;
                        }
                    }
                }
                _ = tick_optional_interval(&mut commit_interval) => {
                    if let Err(e) = self.commit_delivered().await {
                        warn!("Auto commit failed: {e}");
                    }
                }
                _ = wait_until(poll_deadline), if poll_deadline.is_some() => {
                    self.on_poll_timeout();
                }
                _ = wait_until(retry_deadline), if retry_deadline.is_some() => {
                    self.on_retry().await;
                }
                _ = wait_until(subscribe_deadline), if subscribe_deadline.is_some() => {
                    self.on_subscribe_timeout().await;
                }
            }
        }

        self.shutdown_sequence().await;
    }

    // ==================================================================
    // Command handling
    // ==================================================================

    async fn handle_command(&mut self, cmd: ConsumerCommand) {
        match cmd {
            ConsumerCommand::Subscribe { topics, reply } => {
                self.subscribe(topics, reply).await;
            }
            ConsumerCommand::Assign {
                topic,
                partitions,
                reply,
            } => {
                self.assign(topic, partitions, reply).await;
            }
            ConsumerCommand::Seek {
                topic,
                partition,
                offset,
                reply,
            } => {
                if let Err(e) = validate_seek_offset(offset) {
                    if let Some(reply) = reply {
                        let _ = reply.send(Err(e));
                    }
                    return;
                }
                self.positions.set_position(&topic, partition, offset);
                // Bump the partition epoch and drop its buffered batch: results
                // from before the seek are discarded when they arrive, and the
                // ack below therefore means "no data from the old position can
                // be delivered any more".
                self.fetcher.invalidate_partition(&topic, partition);
                if let Some(reply) = reply {
                    let _ = reply.send(Ok(()));
                }
                self.pump().await;
            }
            ConsumerCommand::Poll {
                max_records,
                timeout,
                reply,
            } => {
                if self.fetch_result_closed {
                    delivery::fail_reply(reply, KafkaError::ConnectionClosed);
                    return;
                }
                let exceeded = self.poll_interval.observe(std::time::Instant::now());
                if exceeded && self.mode == ConsumerMode::Group && self.group.active {
                    warn!(
                        "Consumer did not poll within {:?}; leaving the group and rejoining",
                        self.config.max_poll_interval
                    );
                    self.recover_from_max_poll_interval().await;
                    let _ = reply.send(Err(KafkaError::RebalanceRequired));
                    return;
                }
                self.fetching = true;
                // A poll is strictly sequential on the facade; this is only a
                // defensive replacement.
                if let Some(previous) = self.pending_poll.take() {
                    delivery::fail(previous, KafkaError::ConnectionClosed);
                }
                self.pending_poll = Some(PendingPoll {
                    reply,
                    max_records: max_records.max(1),
                    deadline: timeout.map(|timeout| tokio::time::Instant::now() + timeout),
                });
                self.pump().await;
            }
            ConsumerCommand::TryPoll { max_records, reply } => {
                // Non-blocking: answer from local buffers only, never await
                // network work inside this command. Prefetching (if needed) is
                // armed for the next event-loop turn.
                if self.fetch_result_closed {
                    delivery::fail_reply(reply, KafkaError::ConnectionClosed);
                    return;
                }
                if reply.is_closed() {
                    return;
                }
                if let Some(error) = self.fetcher.take_error() {
                    delivery::fail_reply(reply, error);
                    return;
                }
                delivery::answer_now(
                    reply,
                    max_records.max(1),
                    self.fetcher.state_mut(),
                    &mut self.positions,
                );
                self.fetching = true;
                if !self.fetcher.state().has_buffered() && !self.fetcher.has_active_in_flight() {
                    self.fetcher.request_retry(Duration::from_millis(1));
                    self.retry_deadline = self.fetcher.next_wake();
                }
            }
            ConsumerCommand::Commit { reply } => {
                // An explicit commit while the group is rebalancing cannot be
                // applied (the generation is being replaced). Report it instead
                // of silently succeeding as a no-op; positions are committed by
                // the rebalance handler before the assignment is dropped.
                let result = if self.mode == ConsumerMode::Group
                    && !self.group.active
                    && !self.group.member_id.is_empty()
                {
                    Err(KafkaError::RebalanceRequired)
                } else {
                    self.commit_delivered().await
                };
                let _ = reply.send(result);
            }
            ConsumerCommand::GetOffset {
                topic,
                partition,
                reply,
            } => {
                // `Ok(None)` is reserved for "this partition has no position
                // yet"; a closed channel is reported by the handle itself.
                let _ = reply.send(Ok(self.positions.next_offset(&topic, partition)));
            }
            ConsumerCommand::SetOffset {
                topic,
                partition,
                offset,
                reply,
            } => {
                if let Err(e) = validate_seek_offset(offset) {
                    warn!("Ignoring SetOffset for {topic}/{partition}: {e}");
                    let _ = reply.send(Err(e));
                    return;
                }
                self.positions.set_position(&topic, partition, offset);
                self.fetcher.invalidate_partition(&topic, partition);
                let _ = reply.send(Ok(()));
                self.pump().await;
            }
            ConsumerCommand::Heartbeat { reply } => {
                let result = match self.config.group_id.as_deref() {
                    Some(group_id) => self.group.heartbeat(&self.cluster, group_id).await,
                    None => Ok(()),
                };
                let _ = reply.send(result);
            }
            ConsumerCommand::Leave { reply } => {
                let result = self.leave_group("manual leave").await;
                if let Some(coordinator) = self.group_coordinator.as_ref() {
                    let _ = coordinator.leave().await;
                }
                self.clear_assignment().await;
                // No automatic rejoin after an explicit leave.
                self.intent.leave();
                let _ = reply.send(result);
            }
            ConsumerCommand::GetAssignment { reply } => {
                let _ = reply.send(Ok(self.assignment.clone()));
            }
            ConsumerCommand::GetGroupMetadata { reply } => {
                let _ = reply.send(Ok((self.group.generation_id, self.group.member_id.clone())));
            }
            ConsumerCommand::Unsubscribe { reply } => {
                // A failed LeaveGroup must not prevent local cleanup; the member
                // is evicted by the session timeout at worst.
                let _ = self.leave_group("unsubscribe").await;
                if let Some(coordinator) = self.group_coordinator.as_ref() {
                    let _ = coordinator.leave().await;
                }
                self.clear_assignment().await;
                self.intent.leave();
                self.positions.clear();
                let _ = reply.send(Ok(()));
            }
            ConsumerCommand::Shutdown { done } => {
                self.shutdown_ack = done;
                self.shutdown = true;
            }
        }
    }

    async fn subscribe(&mut self, topics: Vec<String>, reply: Option<oneshot::Sender<Result<()>>>) {
        // Resolve a previous pending subscribe() so its caller cannot hang.
        if let Some(previous) = self.pending_subscribe_reply.take() {
            let _ = previous.send(Err(KafkaError::ConnectionClosed));
        }
        self.pending_subscribe_deadline = None;

        self.intent.subscribe(topics.clone());
        // Carry the previous assignment to the group leader so sticky balancing
        // can preserve ownership across a re-subscribe as well.
        let previous_assignment = std::mem::take(&mut self.assignment);
        self.positions.clear();
        self.fetcher.begin_new_assignment().await;
        self.fetcher.retain_assignment(&self.assignment);
        self.poll_interval.reset();
        self.init_failures.on_success();

        match self.mode {
            ConsumerMode::Direct => {
                self.assign_all_partitions(&topics).await;
                let init_result = self.init_positions().await;
                if let Some(reply) = reply {
                    let _ = reply.send(init_result);
                }
                self.pump().await;
            }
            ConsumerMode::Group => {
                self.group.clear();
                if let Some(coordinator) = &self.group_coordinator {
                    let _ = coordinator.cmd_tx.send(GroupCommand::Join {
                        topics,
                        previous_assignment,
                    });
                }
                self.pending_subscribe_reply = reply;
                self.pending_subscribe_deadline = Some(
                    tokio::time::Instant::now()
                        + self.config.rebalance_timeout
                        + self.config.session_timeout,
                );
            }
        }
    }

    /// Add partitions to the direct-mode assignment.
    ///
    /// This is deliberately incremental: prefetched batches and positions of
    /// already-assigned partitions are retained (the fetch session simply gains
    /// the new partitions). Only new partitions need offset initialization.
    async fn assign(
        &mut self,
        topic: String,
        partitions: Vec<i32>,
        reply: Option<oneshot::Sender<Result<()>>>,
    ) {
        let assigned = self.assignment.entry(topic).or_default();
        for partition in partitions {
            if !assigned.contains(&partition) {
                assigned.push(partition);
            }
        }
        self.fetcher.retain_assignment(&self.assignment);
        self.positions.retain_assignment(&self.assignment);
        let init_result = self.init_positions().await;
        if let Some(reply) = reply {
            let _ = reply.send(init_result);
        }
        self.pump().await;
    }

    // ==================================================================
    // Group events
    // ==================================================================

    async fn handle_group_event(&mut self, event: GroupEvent) {
        match event {
            GroupEvent::AssignmentChanged {
                partitions,
                coordinator,
                member_id,
                generation_id,
            } => {
                self.group.active = true;
                self.group.coordinator = Some(coordinator);
                self.group.member_id = member_id;
                self.group.generation_id = generation_id;
                self.assignment = partitions;

                // Old responses must not be applied to the new assignment, and
                // the broker-side fetch sessions describe the old one.
                self.fetcher.begin_new_assignment().await;
                self.fetcher.retain_assignment(&self.assignment);
                self.positions.retain_assignment(&self.assignment);
                self.poll_interval.reset();
                self.init_failures.on_success();

                let init_result = self.init_positions().await;
                if let Err(e) = &init_result {
                    warn!("Failed to initialize offsets for group assignment: {e}");
                    self.note_init_failure(e, self.pending_subscribe_reply.is_none());
                    if self.pending_subscribe_reply.is_none() && self.fetching {
                        self.fetcher.request_retry(UNAVAILABLE_RETRY);
                    }
                }
                if let Some(reply) = self.pending_subscribe_reply.take() {
                    let _ = reply.send(init_result);
                }
                self.pending_subscribe_deadline = None;
                self.pump().await;
            }
            GroupEvent::RebalanceRequired => {
                debug!("Rebalance required; rejoining the group");
                // Rebalance-induced commit follows the auto-commit setting: with
                // auto-commit disabled the application owns offset commits.
                if self.config.auto_commit
                    && let Err(e) = self.commit_delivered().await
                {
                    warn!("Failed to commit offsets before rebalance: {e}");
                }
                // Keep member_id/generation: a rebalance is a rejoin, not a new
                // member (0.9.0 fix); the coordinator reuses them.
                let previous_assignment = self.assignment.clone();
                self.group.active = false;
                self.group.coordinator = None;
                self.assignment.clear();
                self.positions.clear();
                self.fetcher.begin_new_assignment().await;
                self.fetcher.retain_assignment(&self.assignment);
                self.poll_interval.reset();
                self.init_failures.on_success();
                if self.intent.should_rejoin()
                    && let Some(coordinator) = &self.group_coordinator
                {
                    let _ = coordinator.cmd_tx.send(GroupCommand::Join {
                        topics: self.intent.topics().to_vec(),
                        previous_assignment,
                    });
                }
            }
            GroupEvent::CoordinatorChanged(coordinator) => {
                // The coordinator actor re-discovered the coordinator while
                // keeping the membership stable (after a transient transport
                // failure). Refresh our cached address for commits and offset
                // fetches; a rejoin in progress will set it from
                // AssignmentChanged anyway.
                debug!("Group coordinator updated by coordinator actor: {coordinator}");
                if self.group.active {
                    self.group.coordinator = Some(coordinator);
                }
            }
            GroupEvent::FatalError(e) => {
                warn!("Group fatal error: {e}");
                let previous_assignment = self.assignment.clone();
                self.group.clear();
                self.assignment.clear();
                self.positions.clear();
                self.fetcher.begin_new_assignment().await;
                self.fetcher.retain_assignment(&self.assignment);
                self.poll_interval.reset();
                self.init_failures.on_success();
                if let Some(reply) = self.pending_subscribe_reply.take() {
                    let _ = reply.send(Err(e.clone()));
                }
                self.pending_subscribe_deadline = None;
                // Only rejoin when the consumer is still subscribed (an explicit
                // leave/unsubscribe clears `subscribed_topics` and must not
                // silently rejoin the group).
                if self.intent.should_rejoin()
                    && let Some(coordinator) = &self.group_coordinator
                {
                    let _ = coordinator.cmd_tx.send(GroupCommand::Join {
                        topics: self.intent.topics().to_vec(),
                        previous_assignment,
                    });
                } else {
                    self.fail_pending_poll(e);
                }
            }
        }
    }

    /// `max.poll.interval` was exceeded: voluntarily leave the group and rejoin
    /// so the broker rebalances immediately instead of waiting for the session
    /// timeout. The next `poll()` waits for the fresh assignment.
    async fn recover_from_max_poll_interval(&mut self) {
        // Best-effort commit while the generation may still be valid.
        if self.config.auto_commit
            && let Err(e) = self.commit_delivered().await
        {
            debug!("Final commit before poll-interval rejoin failed: {e}");
        }
        let previous_assignment = self.assignment.clone();
        let _ = self.leave_group("max.poll.interval recovery").await;
        if let Some(coordinator) = self.group_coordinator.as_ref() {
            let _ = coordinator.leave().await;
        }
        self.group.clear();
        self.assignment.clear();
        self.positions.clear();
        self.fetcher.begin_new_assignment().await;
        self.fetcher.retain_assignment(&self.assignment);
        self.poll_interval.reset();
        self.init_failures.on_success();
        if self.intent.should_rejoin()
            && let Some(coordinator) = &self.group_coordinator
        {
            let _ = coordinator.cmd_tx.send(GroupCommand::Join {
                topics: self.intent.topics().to_vec(),
                previous_assignment,
            });
        }
    }

    // ==================================================================
    // Offset initialization
    // ==================================================================

    async fn assign_all_partitions(&mut self, topics: &[String]) {
        for topic in topics {
            if let Some(partitions) = self.cluster.metadata().get_partitions(topic).await {
                self.assignment.insert(topic.clone(), partitions);
            }
        }
    }

    /// Resolve positions for partitions that do not have one yet.
    ///
    /// Broker failures are returned (so `subscribe()` / `assign()` can report
    /// them); partitions without a position because `auto.offset.reset = none`
    /// are marked stalled and reported to the next `poll()` as
    /// [`KafkaError::NoOffsetStored`], mirroring the official clients.
    async fn init_positions(&mut self) -> Result<()> {
        let outcome: InitOutcome = match self.mode {
            ConsumerMode::Direct => {
                init_direct_positions(
                    &self.cluster,
                    &self.config,
                    &self.assignment,
                    &mut self.positions,
                )
                .await?
            }
            ConsumerMode::Group => {
                let Some(group_id) = self.config.group_id.clone() else {
                    return Ok(());
                };
                let Some(coordinator) = self.group.coordinator else {
                    // A rejoin in progress has no assignment yet; nothing to
                    // initialize. With an assignment but no coordinator the
                    // state is inconsistent and reported as a group-level
                    // coordinator error (the targeted group is known, so a
                    // generic NoCoordinator would lose that context).
                    if self.assignment.is_empty() {
                        return Ok(());
                    }
                    return Err(KafkaError::GroupError {
                        group_id,
                        error: KafkaErrorCode::COORDINATOR_NOT_AVAILABLE,
                    });
                };
                init_group_positions(
                    &self.cluster,
                    &self.config,
                    &group_id,
                    coordinator,
                    &self.assignment,
                    &mut self.positions,
                )
                .await?
            }
        };
        self.init_failures.on_success();
        if outcome.unresolved.is_empty() {
            self.fetcher.clear_stalled();
        } else {
            debug!(
                "No position for {:?} (auto.offset.reset = none); the next poll reports NoOffsetStored",
                outcome.unresolved
            );
            self.fetcher.mark_stalled(&outcome.unresolved);
            self.fetcher.report_error(KafkaError::NoOffsetStored);
        }
        Ok(())
    }

    /// Record an offset-initialization failure; after a few consecutive failures
    /// the error is queued for the next poll instead of only being warned about.
    fn note_init_failure(&mut self, error: &KafkaError, report_to_poll: bool) {
        let should_report = self.init_failures.on_failure();
        if report_to_poll && should_report {
            self.fetcher.report_error(error.clone());
        }
    }

    // ==================================================================
    // Fetching / delivery
    // ==================================================================

    /// Advance the fetch pipeline and, if a poll is waiting and records are
    /// buffered, answer the poll.
    async fn pump(&mut self) {
        self.answer_poll_if_ready();
        if self.fetching {
            // Direct mode discovers the topic's partitions lazily: the topic may
            // not have existed when subscribe() was called.
            if self.mode == ConsumerMode::Direct
                && self.assignment.is_empty()
                && self.intent.should_rejoin()
            {
                let topics = self.intent.topics().to_vec();
                self.assign_all_partitions(&topics).await;
                if let Err(e) = self.init_positions().await {
                    debug!("Delayed offset initialization failed: {e}");
                    self.note_init_failure(&e, self.pending_poll.is_some());
                }
            }
            self.fetcher
                .schedule(&self.assignment, &self.positions)
                .await;
            if self.pending_poll.is_some()
                && !self.fetcher.state().has_buffered()
                && !self.fetcher.has_active_in_flight()
            {
                // Nothing in flight and nothing buffered: wake up later to retry
                // metadata / offset initialization.
                self.fetcher.request_retry(UNAVAILABLE_RETRY);
            }
        }
        self.retry_deadline = self.fetcher.next_wake();
    }

    /// Answer a pending poll from queued errors or buffered records.
    fn answer_poll_if_ready(&mut self) {
        // A cancelled poll future must be dropped before anything is taken from
        // the buffers (records stay buffered, delivered position unchanged).
        if self
            .pending_poll
            .as_ref()
            .is_some_and(|poll| poll.reply.is_closed())
        {
            self.pending_poll = None;
            return;
        }
        if self.pending_poll.is_none() {
            return;
        }
        if let Some(error) = self.fetcher.take_error() {
            if let Some(poll) = self.pending_poll.take() {
                delivery::fail(poll, error);
            }
            return;
        }
        delivery::try_answer(
            &mut self.pending_poll,
            self.fetcher.state_mut(),
            &mut self.positions,
        );
    }

    async fn handle_fetch_outcome(&mut self, outcome: FetchOutcome) {
        self.fetcher
            .on_outcome(outcome, &mut self.positions, &self.assignment)
            .await;
        self.pump().await;
    }

    fn on_poll_timeout(&mut self) {
        let Some(poll) = self.pending_poll.take() else {
            return;
        };
        if poll.reply.is_closed() {
            // The caller cancelled the poll future: keep queued errors and
            // buffered records for the next poll.
            return;
        }
        if let Some(error) = self.fetcher.take_error() {
            delivery::fail(poll, error);
            return;
        }
        delivery::answer_timeout(poll, self.fetcher.state_mut(), &mut self.positions);
    }

    async fn on_subscribe_timeout(&mut self) {
        self.pending_subscribe_deadline = None;
        if let Some(reply) = self.pending_subscribe_reply.take() {
            let _ = reply.send(Err(KafkaError::RequestTimeout));
        }
        warn!("subscribe() timed out waiting for a group assignment; leaving the group");
        // Do not stay in the group when the caller was told subscribe failed.
        let _ = self.leave_group("subscribe timeout").await;
        if let Some(coordinator) = self.group_coordinator.as_ref() {
            let _ = coordinator.leave().await;
        }
        self.clear_assignment().await;
        // No automatic rejoin after a timed-out subscribe; the caller decides
        // whether to subscribe again.
        self.intent.leave();
    }

    async fn on_retry(&mut self) {
        self.retry_deadline = None;
        if !self.fetching {
            return;
        }
        // Metadata may be stale (new topic, leader moved): refresh and retry
        // offset initialization before scheduling again.
        if let Err(e) = self.fetcher.refresh_metadata_debounced().await {
            debug!("Metadata refresh during fetch retry failed: {e}");
        }
        match self.init_positions().await {
            Ok(()) => {}
            Err(e) => {
                debug!("Offset initialization during fetch retry failed: {e}");
                self.note_init_failure(&e, true);
            }
        }
        self.pump().await;
    }

    fn fail_pending_poll(&mut self, error: KafkaError) {
        if let Some(poll) = self.pending_poll.take() {
            delivery::fail(poll, error);
        }
    }

    fn fail_pending_subscribe(&mut self, error: KafkaError) {
        if let Some(reply) = self.pending_subscribe_reply.take() {
            let _ = reply.send(Err(error));
        }
        self.pending_subscribe_deadline = None;
    }

    // ==================================================================
    // Commits / leaving
    // ==================================================================

    async fn commit_delivered(&mut self) -> Result<()> {
        let Some(group_id) = self.config.group_id.clone() else {
            return Ok(());
        };
        if !self.group.active {
            return Ok(());
        }
        let payload = self.positions.commit_payload(&self.assignment);
        // If the commit path re-discovers the coordinator (NOT_COORDINATOR /
        // retryable transport failure), share it with the coordinator actor so
        // the background heartbeat stops using the stale broker (H1).
        let coordinator_tx = self.group_coordinator.as_ref().map(|c| &c.cmd_tx);
        let result = self
            .group
            .commit(&self.cluster, &self.config, &payload, coordinator_tx)
            .await;
        if let Err(KafkaError::OffsetCommitError(code)) = &result
            && (*code == KafkaErrorCode::ILLEGAL_GENERATION
                || *code == KafkaErrorCode::UNKNOWN_MEMBER_ID)
        {
            // The broker no longer knows this member; the coordinator will
            // rejoin. Report it so the caller can decide what to do.
            return Err(KafkaError::GroupError {
                group_id,
                error: *code,
            });
        }
        result
    }

    async fn leave_group(&mut self, context: &str) -> Result<()> {
        let Some(group_id) = self.config.group_id.clone() else {
            return Ok(());
        };
        if !self.group.active && self.group.member_id.is_empty() {
            return Ok(());
        }
        match self.group.leave(&self.cluster, &group_id).await {
            Ok(()) => Ok(()),
            Err(e) => {
                debug!("LeaveGroup during {context} failed: {e}");
                Err(e)
            }
        }
    }

    /// Drop assignment, positions, buffered data and fetch sessions.
    async fn clear_assignment(&mut self) {
        self.group.clear();
        self.assignment.clear();
        self.positions.clear();
        self.fetcher.begin_new_assignment().await;
        self.fetcher.retain_assignment(&self.assignment);
        self.poll_interval.reset();
        self.init_failures.on_success();
    }

    // ==================================================================
    // Shutdown
    // ==================================================================

    async fn shutdown_sequence(&mut self) {
        // 1. Resolve a waiting poll so its caller does not hang.
        self.fail_pending_poll(KafkaError::ConnectionClosed);
        // 2. Resolve a pending subscribe().
        self.fail_pending_subscribe(KafkaError::ConnectionClosed);
        self.retry_deadline = None;

        // 3. Final commit of the delivered positions (auto-commit owns offsets).
        if self.mode == ConsumerMode::Group && self.config.auto_commit {
            match tokio::time::timeout(CLOSE_RPC_TIMEOUT, self.commit_delivered()).await {
                Ok(Ok(())) => debug!("Final offset commit completed"),
                Ok(Err(e)) => warn!("Final commit during shutdown failed: {e}"),
                Err(_) => warn!("Final commit during shutdown timed out"),
            }
        }

        // 4. Leave the group so the rebalance happens immediately.
        if self.group.active
            && let Some(group_id) = self.config.group_id.clone()
        {
            let leave = self.group.leave(&self.cluster, &group_id);
            if tokio::time::timeout(CLOSE_RPC_TIMEOUT, leave)
                .await
                .is_err()
            {
                warn!("LeaveGroup during shutdown timed out");
            }
        }

        // 5. Stop the group coordinator and wait for its task to finish.
        if let Some(coordinator) = self.group_coordinator.take()
            && tokio::time::timeout(CLOSE_RPC_TIMEOUT, coordinator.shutdown())
                .await
                .is_err()
        {
            warn!("Group coordinator did not stop within the shutdown timeout");
        }

        // 6. Close fetch sessions and stop the fetch manager (waits for its
        //    per-broker tasks to be aborted).
        self.fetcher.shutdown().await;

        debug!("ConsumerOrchestrator shut down");
        if let Some(done) = self.shutdown_ack.take() {
            let _ = done.send(());
        }
    }
}

// ===========================================================================
// Small async helpers
// ===========================================================================

async fn wait_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

/// Await the next auto-commit tick, or never resolve when auto-commit is
/// disabled / not applicable (direct mode). Keeps `tokio::time::interval` out
/// of the zero-period case allowed by L3.
async fn tick_optional_interval(interval: &mut Option<tokio::time::Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn recv_group_event(
    rx: &mut Option<mpsc::UnboundedReceiver<GroupEvent>>,
) -> Option<GroupEvent> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}
