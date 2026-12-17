//! ConsumerOrchestrator — unified background task for both Direct and Group modes
//!
//! Architecture:
//!
//! ```text
//! Consumer (public API)
//!   └── cmd_tx → ConsumerOrchestrator (single tokio background task)
//!                  ├── FetchManager (existing, unchanged)
//!                  ├── GroupCoordinator (actor, group mode only)
//!                  └── Manages: offsets, buffer, fetch scheduling
//! ```
//!
//! The orchestrator uses a flat event loop (no nested loops) and a `shutdown`
//! flag for clean lifecycle management. Group coordination is delegated to a
//! spawned `GroupCoordinator` actor that communicates via `GroupEvent`.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::interval;
use tracing::{debug, warn};

use crate::cluster::ClusterClient;
use crate::consumer::config::{AutoOffsetReset, ConsumerConfig};
use crate::consumer::group_coordinator::{
    GroupCommand, GroupCoordinatorHandle, GroupEvent, spawn_group_coordinator,
};
use crate::consumer::types::{
    CompletedFetch, ConsumerCommand, ConsumerMode, ConsumerRecord, FetchParams, FetchRequestTask,
    RecordBatchCursor,
};
use crate::consumer::util::{fetch_committed_offsets_raw, find_coordinator_raw, list_offset_for};
use crate::error::{KafkaError, Result};
use crate::protocol::{
    FetchPartition, FetchRequest, FetchTopic, HeartbeatRequest, LeaveGroupRequest,
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_client_protocol::KafkaErrorCode;

// Sentinel timestamps for ListOffsets requests.
const LATEST_TIMESTAMP: i64 = -1;
const EARLIEST_TIMESTAMP: i64 = -2;

// ===========================================================================
// Spawn entry point (kept for backward compat with mod.rs)
// ===========================================================================

pub(crate) fn spawn_consumer_task(
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,
    cmd_rx: mpsc::UnboundedReceiver<ConsumerCommand>,
    record_tx: mpsc::Sender<Vec<ConsumerRecord>>,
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
    };

    let (fetch_task_tx, fetch_task_rx) = mpsc::unbounded_channel();
    let (fetch_result_tx, fetch_result_rx) = mpsc::unbounded_channel();

    spawn_fetch_manager(cluster.clone(), fetch_task_rx, fetch_result_tx);

    // Spawn GroupCoordinator for group mode
    let (group_coordinator, group_event_rx) = if mode == ConsumerMode::Group {
        let (handle, rx) = spawn_group_coordinator(cluster.clone(), config.clone());
        (Some(handle), Some(rx))
    } else {
        (None, None)
    };

    tokio::spawn(async move {
        let mut orch = ConsumerOrchestrator {
            mode,
            cluster,
            config,
            fetch_params,
            offsets: HashMap::new(),
            delivered_offsets: HashMap::new(),
            fetch_generation: 0,
            fetch_backoff_until: None,
            next_in_line_records: HashMap::new(),
            pending_fetches: HashSet::new(),
            assigned_partitions: HashMap::new(),
            subscribed_topics: Vec::new(),
            cmd_rx,
            record_tx,
            fetch_task_tx,
            fetch_result_rx,
            group_coordinator,
            group_event_rx,
            // Cached group state (updated via GroupEvent)
            coordinator: None,
            group_active: false,
            group_member_id: String::new(),
            group_generation_id: 0,
            consumer_ready: false,
            shutdown: false,
            last_metadata_refresh: None,
            metadata_refresh_interval: Duration::from_secs(1),
            pending_subscribe_reply: None,
            pending_subscribe_deadline: None,
            shutdown_ack: None,
        };
        orch.run().await;
    });
}

// ===========================================================================
// FetchManager — unchanged from original
// ===========================================================================

fn spawn_fetch_manager(
    cluster: Arc<ClusterClient>,
    task_rx: mpsc::UnboundedReceiver<FetchRequestTask>,
    result_tx: mpsc::UnboundedSender<CompletedFetch>,
) {
    tokio::spawn(async move {
        let mut task_rx = task_rx;
        let mut broker_tasks: HashMap<SocketAddr, mpsc::UnboundedSender<FetchRequestTask>> =
            HashMap::new();

        loop {
            let Some(task) = task_rx.recv().await else {
                break;
            };
            let addr = task.broker_addr;
            let forward_tx = if let Some(tx) = broker_tasks.get(&addr) {
                if !tx.is_closed() {
                    tx.clone()
                } else {
                    let (tx, rx) = mpsc::unbounded_channel();
                    spawn_broker_fetch_task(cluster.clone(), addr, rx, result_tx.clone());
                    broker_tasks.insert(addr, tx.clone());
                    tx
                }
            } else {
                let (tx, rx) = mpsc::unbounded_channel();
                spawn_broker_fetch_task(cluster.clone(), addr, rx, result_tx.clone());
                broker_tasks.insert(addr, tx.clone());
                tx
            };

            if forward_tx.send(task).is_err() {
                warn!("Broker fetch task for {} died", addr);
                broker_tasks.remove(&addr);
            }
        }
    });
}

fn spawn_broker_fetch_task(
    cluster: Arc<ClusterClient>,
    broker_addr: SocketAddr,
    mut task_rx: mpsc::UnboundedReceiver<FetchRequestTask>,
    result_tx: mpsc::UnboundedSender<CompletedFetch>,
) {
    tokio::spawn(async move {
        while let Some(task) = task_rx.recv().await {
            let response: Result<crate::protocol::FetchResponse> =
                cluster.send_to_broker(broker_addr, &task.request).await;
            match response {
                Ok(fetch_response) => {
                    for tr in fetch_response.responses {
                        let topic_name = if !tr.topic.is_empty() {
                            tr.topic.clone()
                        } else {
                            String::new()
                        };
                        for pr in tr.partitions {
                            let _ = result_tx.send(CompletedFetch {
                                topic: topic_name.clone(),
                                topic_id: tr.topic_id,
                                partition: pr.partition_index,
                                error_code: pr.error_code,
                                records: pr.records,
                                generation: task.generation,
                            });
                        }
                    }
                }
                Err(e) => {
                    debug!("Fetch request to {} failed: {}", broker_addr, e);
                    for (topic, partition) in &task.partitions {
                        let _ = result_tx.send(CompletedFetch {
                            topic: topic.clone(),
                            topic_id: uuid::Uuid::nil(),
                            partition: *partition,
                            error_code: -1,
                            records: None,
                            generation: task.generation,
                        });
                    }
                }
            }
        }
    });
}

// ===========================================================================
// ConsumerOrchestrator
// ===========================================================================

struct ConsumerOrchestrator {
    mode: ConsumerMode,
    cluster: Arc<ClusterClient>,
    config: ConsumerConfig,
    fetch_params: FetchParams,

    // Offset tracking
    offsets: HashMap<String, HashMap<i32, i64>>,
    /// Positions of records actually returned to the caller. This is the only
    /// source for offset commits; the prefetch position above may be far ahead.
    delivered_offsets: HashMap<String, HashMap<i32, i64>>,

    // Fetch pipeline
    next_in_line_records: HashMap<(String, i32), RecordBatchCursor>,
    pending_fetches: HashSet<(String, i32)>,
    /// Bumped on seek/rebalance/unsubscribe; fetch responses from an older
    /// generation are discarded so they cannot overwrite newer state.
    fetch_generation: u64,
    /// After a failed fetch, wait until this instant before issuing another
    /// request, so persistent broker errors do not spin the event loop.
    fetch_backoff_until: Option<tokio::time::Instant>,

    // Partition assignment
    assigned_partitions: HashMap<String, Vec<i32>>,
    subscribed_topics: Vec<String>,

    // Channels
    cmd_rx: mpsc::UnboundedReceiver<ConsumerCommand>,
    record_tx: mpsc::Sender<Vec<ConsumerRecord>>,
    fetch_task_tx: mpsc::UnboundedSender<FetchRequestTask>,
    fetch_result_rx: mpsc::UnboundedReceiver<CompletedFetch>,

    // Group mode
    group_coordinator: Option<GroupCoordinatorHandle>,
    group_event_rx: Option<mpsc::UnboundedReceiver<GroupEvent>>,
    /// Cached coordinator address (updated from GroupEvent).
    coordinator: Option<SocketAddr>,
    /// Tracks whether we currently hold a group assignment (ignores stale events).
    group_active: bool,
    group_member_id: String,
    group_generation_id: i32,

    /// Whether the consumer has signaled readiness via poll() or into_stream().
    /// Fetches only start after this flag is set, to avoid buffering records
    /// before any receiver is reading from record_tx.
    consumer_ready: bool,

    // Lifecycle
    shutdown: bool,
    /// Last time metadata was refreshed (debounce).
    last_metadata_refresh: Option<std::time::Instant>,
    /// Minimum interval between metadata refreshes.
    metadata_refresh_interval: Duration,
    /// Pending reply for a group-mode `subscribe()` call. Resolved when the
    /// group receives its first partition assignment and offsets are initialized.
    pending_subscribe_reply: Option<oneshot::Sender<Result<()>>>,
    /// Deadline for resolving a pending group-mode `subscribe()` call, so a
    /// coordinator that never assigns partitions cannot block the caller
    /// forever.
    pending_subscribe_deadline: Option<tokio::time::Instant>,
    /// Resolved after clean shutdown (final commit + leave group) completes.
    shutdown_ack: Option<oneshot::Sender<()>>,
}

impl ConsumerOrchestrator {
    // ==================================================================
    // Event loop
    // ==================================================================

    async fn run(&mut self) {
        let mut commit_interval = interval(self.config.auto_commit_interval);
        commit_interval.reset();
        // Drives fetch recovery when partitions are temporarily unavailable
        // (no leader yet, offsets not initialized, metadata still stale). The
        // event loop otherwise has no input that would retry a fetch.
        let mut retry_interval = interval(Duration::from_millis(500));
        retry_interval.reset();

        loop {
            if self.shutdown {
                break;
            }

            tokio::select! {
                biased;
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(cmd) => self.handle_command(cmd).await,
                        None => self.shutdown = true,
                    }
                }
                Some(result) = self.fetch_result_rx.recv() => {
                    self.handle_fetch_result(result).await;
                    self.drain_and_send().await;
                }
                event = async {
                    self.group_event_rx.as_mut()?.recv().await
                }, if self.group_event_rx.is_some() => {
                    if let Some(event) = event {
                        self.handle_group_event(event).await;
                    }
                }
                _ = commit_interval.tick(), if self.mode == ConsumerMode::Group && self.config.auto_commit => {
                    if let Err(e) = self.do_commit().await {
                        warn!("Auto commit failed: {}", e);
                    }
                }
                _ = retry_interval.tick(), if self.consumer_ready => {
                    self.retry_fetches().await;
                }
                _ = Self::subscribe_deadline(self.pending_subscribe_deadline),
                    if self.pending_subscribe_deadline.is_some() =>
                {
                    if let Some(reply) = self.pending_subscribe_reply.take() {
                        let _ = reply.send(Err(KafkaError::RequestTimeout));
                    }
                    self.pending_subscribe_deadline = None;
                    warn!("subscribe() timed out waiting for a group assignment");
                }
            }
        }

        // --- Clean shutdown ---
        // 1. Resolve any pending subscribe() so callers don't hang
        if let Some(reply) = self.pending_subscribe_reply.take() {
            let _ = reply.send(Err(KafkaError::ConnectionClosed));
        }
        self.pending_subscribe_deadline = None;
        // 2. Commit delivered positions before leaving the group (only when
        // auto-commit owns offset management).
        if self.mode == ConsumerMode::Group
            && self.config.auto_commit
            && let Err(e) = self.do_commit().await
        {
            warn!("Final commit during shutdown failed: {}", e);
        }
        // 3. Send leave group if active
        if self.group_active {
            let _ = self.send_leave_group().await;
        }
        // 4. Shutdown GroupCoordinator
        if let Some(gc) = self.group_coordinator.take() {
            gc.shutdown().await;
        }
        // 5. fetch_task_tx dropped → FetchManager shuts down naturally
        debug!("ConsumerOrchestrator shut down");
        if let Some(done) = self.shutdown_ack.take() {
            let _ = done.send(());
        }
    }

    // ==================================================================
    // Command handling (unified for Direct and Group)
    // ==================================================================

    async fn handle_command(&mut self, cmd: ConsumerCommand) {
        match cmd {
            ConsumerCommand::Subscribe { topics, reply } => {
                self.subscribed_topics = topics.clone();
                // Invalidate any in-flight fetch from a previous subscription.
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                self.next_in_line_records.clear();
                self.pending_fetches.clear();
                match self.mode {
                    ConsumerMode::Direct => {
                        self.assign_all_partitions(&topics).await;
                        self.init_offsets_for_assignment().await;
                        self.try_send_fetches().await;
                        if let Some(reply) = reply {
                            let _ = reply.send(Ok(()));
                        }
                    }
                    ConsumerMode::Group => {
                        // If a previous subscribe() is still awaiting its first
                        // assignment, resolve it with an error so it doesn't hang.
                        if let Some(old_reply) = self.pending_subscribe_reply.take() {
                            let _ = old_reply.send(Err(KafkaError::ConnectionClosed));
                        }
                        self.pending_subscribe_deadline = None;
                        if let Some(ref gc) = self.group_coordinator {
                            let _ = gc.cmd_tx.send(GroupCommand::Join {
                                topics,
                                previous_assignment: self.assigned_partitions.clone(),
                            });
                        }
                        // Wait for the first partition assignment before
                        // resolving subscribe(). This satisfies the public API
                        // contract that subscribe() blocks until assignment and
                        // offset initialization are complete — but not forever.
                        self.pending_subscribe_reply = reply;
                        self.pending_subscribe_deadline = Some(
                            tokio::time::Instant::now()
                                + self.config.rebalance_timeout
                                + self.config.session_timeout,
                        );
                    }
                }
            }
            ConsumerCommand::Assign {
                topic,
                partitions,
                reply,
            } => {
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                self.pending_fetches.clear();
                self.assigned_partitions
                    .entry(topic.clone())
                    .or_default()
                    .extend(partitions);
                self.init_offsets_for_assignment().await;
                if self.consumer_ready {
                    self.try_send_fetches().await;
                }
                if let Some(reply) = reply {
                    let _ = reply.send(Ok(()));
                }
            }
            ConsumerCommand::Seek {
                topic,
                partition,
                offset,
            } => {
                self.offsets
                    .entry(topic.clone())
                    .or_default()
                    .insert(partition, offset);
                self.delivered_offsets
                    .entry(topic.clone())
                    .or_default()
                    .insert(partition, offset);
                // Invalidate in-flight fetches from before the seek; responses
                // still in flight must not overwrite the new position.
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                self.pending_fetches.clear();
                // Clear cached data and force a re-fetch.
                let key = (topic, partition);
                self.next_in_line_records.remove(&key);
                if self.consumer_ready {
                    self.try_send_fetches().await;
                }
            }
            ConsumerCommand::Commit { reply } => {
                let _ = reply.send(self.do_commit().await);
            }
            ConsumerCommand::GetOffset {
                topic,
                partition,
                reply,
            } => {
                let val = self
                    .offsets
                    .get(&topic)
                    .and_then(|m| m.get(&partition))
                    .copied();
                let _ = reply.send(val);
            }
            ConsumerCommand::SetOffset {
                topic,
                partition,
                offset,
            } => {
                self.offsets
                    .entry(topic.clone())
                    .or_default()
                    .insert(partition, offset);
                self.delivered_offsets
                    .entry(topic)
                    .or_default()
                    .insert(partition, offset);
            }
            ConsumerCommand::Heartbeat { reply } => {
                let result = self.send_heartbeat_raw().await;
                let _ = reply.send(result);
            }
            ConsumerCommand::Leave { reply } => {
                // Tell GroupCoordinator to stop heartbeat
                if let Some(ref gc) = self.group_coordinator {
                    let _ = gc.cmd_tx.send(GroupCommand::Leave);
                }
                // Send LeaveGroup RPC
                let r = self.send_leave_group().await;
                // Reset local state
                self.group_active = false;
                self.coordinator = None;
                self.group_member_id.clear();
                self.group_generation_id = 0;
                self.subscribed_topics.clear();
                self.assigned_partitions.clear();
                self.next_in_line_records.clear();
                self.pending_fetches.clear();
                self.delivered_offsets.clear();
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                let _ = reply.send(r);
            }
            ConsumerCommand::GetAssignment { reply } => {
                let _ = reply.send(self.assigned_partitions.clone());
            }
            ConsumerCommand::GetGroupMetadata { reply } => {
                let _ = reply.send((self.group_generation_id, self.group_member_id.clone()));
            }
            ConsumerCommand::Unsubscribe { reply } => {
                // Group mode: leave the group first
                if self.group_active {
                    if let Some(ref gc) = self.group_coordinator {
                        let _ = gc.cmd_tx.send(GroupCommand::Leave);
                    }
                    let _ = self.send_leave_group().await;
                }
                // Reset all assignment state
                self.group_active = false;
                self.coordinator = None;
                self.group_member_id.clear();
                self.group_generation_id = 0;
                self.subscribed_topics.clear();
                self.assigned_partitions.clear();
                self.next_in_line_records.clear();
                self.pending_fetches.clear();
                self.offsets.clear();
                self.delivered_offsets.clear();
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                let _ = reply.send(Ok(()));
            }
            ConsumerCommand::StartPolling => {
                self.consumer_ready = true;
                self.try_send_fetches().await;
            }
            ConsumerCommand::MarkDelivered { offsets } => {
                for (topic, partitions) in offsets {
                    let delivered = self.delivered_offsets.entry(topic.clone()).or_default();
                    for (partition, offset) in partitions {
                        let committed = delivered.entry(partition).or_insert(offset);
                        *committed = (*committed).max(offset);
                    }
                }
            }
            ConsumerCommand::Shutdown { done } => {
                self.shutdown_ack = done;
                self.shutdown = true;
            }
        }
    }

    // ==================================================================
    // Group event handling
    // ==================================================================

    async fn handle_group_event(&mut self, event: GroupEvent) {
        match event {
            GroupEvent::AssignmentChanged {
                partitions,
                coordinator,
                member_id,
                generation_id,
            } => {
                self.group_active = true;
                self.assigned_partitions = partitions;
                self.coordinator = Some(coordinator);
                self.group_member_id = member_id;
                self.group_generation_id = generation_id;

                // Drop state for partitions we no longer own: stale fetch
                // results / cursors / offsets must not leak into commits for
                // the new assignment.
                let assigned = self.assigned_partitions.clone();
                self.offsets.retain(|topic, parts| {
                    if let Some(ps) = assigned.get(topic) {
                        parts.retain(|p, _| ps.contains(p));
                        !parts.is_empty()
                    } else {
                        false
                    }
                });
                self.delivered_offsets.retain(|topic, parts| {
                    if let Some(ps) = assigned.get(topic) {
                        parts.retain(|p, _| ps.contains(p));
                        !parts.is_empty()
                    } else {
                        false
                    }
                });
                self.next_in_line_records.retain(|(topic, partition), _| {
                    assigned
                        .get(topic)
                        .map(|ps| ps.contains(partition))
                        .unwrap_or(false)
                });
                self.pending_fetches.retain(|(topic, partition)| {
                    assigned
                        .get(topic)
                        .map(|ps| ps.contains(partition))
                        .unwrap_or(false)
                });
                // Response frames sent before this assignment belong to the
                // previous generation and must not be applied.
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                self.pending_fetches.clear();

                // Initialize offsets for newly assigned partitions
                let init_result = self.init_offsets_for_group().await;
                if let Err(ref e) = init_result {
                    warn!("Failed to init offsets for group assignment: {}", e);
                }
                // Resolve any pending subscribe() reply now that assignment and
                // offset initialization are complete.
                if let Some(reply) = self.pending_subscribe_reply.take() {
                    let _ = reply.send(init_result);
                }
                self.pending_subscribe_deadline = None;
                // Start fetching only if consumer is ready (poll/into_stream called).
                // Otherwise wait for StartPolling to avoid buffering records
                // before any receiver is reading record_tx.
                if self.consumer_ready {
                    self.try_send_fetches().await;
                }
            }
            GroupEvent::RebalanceRequired => {
                // Commit delivered positions before rebalancing.
                if let Err(e) = self.do_commit().await {
                    warn!("Failed to commit offsets before rebalance: {}", e);
                }
                // Carry the current assignment to the leader so sticky
                // balancing can minimize movement across the rebalance.
                let previous_assignment = self.assigned_partitions.clone();
                self.group_active = false;
                self.next_in_line_records.clear();
                self.pending_fetches.clear();
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                self.assigned_partitions.clear();
                self.coordinator = None;
                // Re-trigger join via GroupCoordinator
                if let Some(ref gc) = self.group_coordinator {
                    let topics = self.subscribed_topics.clone();
                    let _ = gc.cmd_tx.send(GroupCommand::Join {
                        topics,
                        previous_assignment,
                    });
                }
            }
            GroupEvent::FatalError(e) => {
                warn!("Group fatal error: {}", e);
                // Abandon in-flight work, then try to re-establish the group
                // session instead of going silent until the caller notices.
                let previous_assignment = self.assigned_partitions.clone();
                let topics = self.subscribed_topics.clone();
                self.group_active = false;
                self.coordinator = None;
                self.group_member_id.clear();
                self.group_generation_id = 0;
                self.assigned_partitions.clear();
                self.next_in_line_records.clear();
                self.pending_fetches.clear();
                self.fetch_generation = self.fetch_generation.wrapping_add(1);
                if let Some(reply) = self.pending_subscribe_reply.take() {
                    let _ = reply.send(Err(e.clone()));
                }
                self.pending_subscribe_deadline = None;
                if let Some(ref gc) = self.group_coordinator {
                    let _ = gc.cmd_tx.send(GroupCommand::Join {
                        topics,
                        previous_assignment,
                    });
                }
            }
        }
    }

    /// Future that fires when the pending subscribe() deadline elapses.
    /// Pends forever while no deadline is set (so the select! branch stays
    /// inert without allocating timers).
    async fn subscribe_deadline(deadline: Option<tokio::time::Instant>) {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending::<()>().await,
        }
    }

    // ==================================================================
    // Direct mode helpers
    // ==================================================================

    async fn assign_all_partitions(&mut self, topics: &[String]) {
        for topic in topics {
            if let Some(partitions) = self.cluster.metadata().get_partitions(topic).await {
                self.assigned_partitions.insert(topic.clone(), partitions);
            }
        }
    }

    /// Initialise offsets for newly assigned partitions (both Direct and Group).
    async fn init_offsets_for_assignment(&mut self) {
        let needs_init: Vec<(String, i32, i64)> = self
            .assigned_partitions
            .iter()
            .flat_map(|(topic, parts)| {
                parts.iter().filter_map(|p| {
                    let off = self
                        .offsets
                        .get(topic)
                        .and_then(|m| m.get(p))
                        .copied()
                        .unwrap_or(-1);
                    if off < 0 {
                        let ts = match self.config.auto_offset_reset {
                            AutoOffsetReset::Latest => LATEST_TIMESTAMP,
                            AutoOffsetReset::Earliest => EARLIEST_TIMESTAMP,
                            AutoOffsetReset::None => return None,
                        };
                        Some((topic.clone(), *p, ts))
                    } else {
                        None
                    }
                })
            })
            .collect();

        for (topic, partition, timestamp) in needs_init {
            match list_offset_for(&self.cluster, &topic, partition, timestamp).await {
                Ok(off) => {
                    self.offsets
                        .entry(topic.clone())
                        .or_default()
                        .insert(partition, off);
                    self.delivered_offsets
                        .entry(topic)
                        .or_default()
                        .insert(partition, off);
                }
                Err(e) => warn!("Failed to init offset for {}/{}: {}", topic, partition, e),
            }
        }
    }

    /// Initialise offsets for group-mode partitions (reads committed offsets).
    async fn init_offsets_for_group(&mut self) -> Result<()> {
        let committed = if let Some(coord) = self.coordinator {
            fetch_committed_offsets_raw(
                &self.cluster,
                self.config.group_id.as_deref().unwrap(),
                coord,
                &self.assigned_partitions,
            )
            .await
            .unwrap_or_default()
        } else {
            HashMap::new()
        };

        let default_offset = match self.config.auto_offset_reset {
            AutoOffsetReset::Earliest => EARLIEST_TIMESTAMP,
            AutoOffsetReset::Latest => LATEST_TIMESTAMP,
            AutoOffsetReset::None => return Err(KafkaError::NoOffsetStored),
        };

        for (topic, partitions) in &self.assigned_partitions {
            for partition in partitions {
                if self
                    .offsets
                    .get(topic.as_str())
                    .map(|m| m.contains_key(partition))
                    .unwrap_or(false)
                {
                    continue;
                }
                let raw_off = committed
                    .get(topic)
                    .and_then(|m| m.get(partition))
                    .copied()
                    .unwrap_or(default_offset);

                // Resolve negative sentinel offsets (-2=Earliest, -1=Latest) to
                // real offsets immediately. Otherwise fetchable_partitions() will
                // skip partitions with offset < 0 and no fetch will ever be sent.
                let off = if raw_off < 0 {
                    match list_offset_for(&self.cluster, topic, *partition, raw_off).await {
                        Ok(o) => o,
                        Err(e) => {
                            warn!(
                                "Failed to resolve {} for {}/{}: {}, falling back to offset 0",
                                if raw_off == -2 { "Earliest" } else { "Latest" },
                                topic,
                                partition,
                                e
                            );
                            // Fall back to offset 0 so the partition is still
                            // consumable rather than being permanently skipped.
                            0
                        }
                    }
                } else {
                    raw_off
                };

                self.offsets
                    .entry(topic.clone())
                    .or_default()
                    .insert(*partition, off);
                self.delivered_offsets
                    .entry(topic.clone())
                    .or_default()
                    .insert(*partition, off);
            }
        }
        Ok(())
    }

    // ==================================================================
    // Fetch scheduling
    // ==================================================================

    fn fetchable_partitions(&self) -> Vec<(String, i32, i64)> {
        self.assigned_partitions
            .iter()
            .flat_map(|(topic, parts)| {
                parts.iter().filter_map(|p| {
                    let tp = (topic.clone(), *p);
                    if self.pending_fetches.contains(&tp) {
                        return None;
                    }
                    // A cursor in next_in_line_records means we already have a
                    // batch of records for this partition. Sending another fetch
                    // would request data at the NEXT offset (past the current
                    // batch), which usually returns empty — and each empty fetch
                    // wastes max_wait_ms (default 500ms). Instead, keep draining
                    // the existing cursor until exhausted.
                    if self.next_in_line_records.contains_key(&tp) {
                        return None;
                    }
                    let offset = self.offsets.get(topic).and_then(|m| m.get(p)).copied()?;
                    if offset < 0 {
                        return None;
                    }
                    Some((topic.clone(), *p, offset))
                })
            })
            .collect()
    }

    async fn build_fetch_request(
        &self,
        partitions: &[(String, i32, i64)],
        params: &FetchParams,
    ) -> Result<FetchRequest> {
        let mut topic_map: HashMap<String, Vec<(i32, i64)>> = HashMap::new();
        for (topic, partition, offset) in partitions {
            topic_map
                .entry(topic.clone())
                .or_default()
                .push((*partition, *offset));
        }

        let mut topics = Vec::with_capacity(topic_map.len());
        for (topic_name, parts) in topic_map {
            let topic_id = self
                .cluster
                .metadata()
                .get_topic(&topic_name)
                .await
                .map(|t| t.topic_id)
                .unwrap_or_else(uuid::Uuid::nil);
            let fetch_partitions: Vec<FetchPartition> = parts
                .into_iter()
                .map(|(partition, fetch_offset)| FetchPartition {
                    partition,
                    current_leader_epoch: -1,
                    fetch_offset,
                    last_fetched_epoch: -1,
                    log_start_offset: -1,
                    partition_max_bytes: params.partition_max_bytes,
                    replica_directory_id: uuid::Uuid::nil(),
                    high_watermark: 0,
                })
                .collect();
            topics.push(FetchTopic {
                topic: topic_name,
                topic_id,
                partitions: fetch_partitions,
            });
        }

        Ok(FetchRequest {
            cluster_id: None,
            replica_id: -1,
            replica_state: Default::default(),
            max_wait_ms: params.timeout_ms,
            min_bytes: params.min_bytes,
            max_bytes: params.max_bytes,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            topics,
            forgotten_topics_data: vec![],
            rack_id: String::new(),
        })
    }

    async fn refresh_metadata_debounced(&mut self) -> Result<()> {
        let now = std::time::Instant::now();
        if let Some(last) = self.last_metadata_refresh
            && now.duration_since(last) < self.metadata_refresh_interval
        {
            return Ok(());
        }
        self.last_metadata_refresh = Some(now);
        self.cluster.refresh_metadata().await
    }

    async fn try_send_fetches(&mut self) -> bool {
        if let Some(until) = self.fetch_backoff_until {
            if tokio::time::Instant::now() < until {
                return false;
            }
            self.fetch_backoff_until = None;
        }
        if self.cluster.metadata().is_expired().await {
            let _ = self.refresh_metadata_debounced().await;
        }

        let fetchable = self.fetchable_partitions();
        if fetchable.is_empty() {
            return false;
        }

        let mut by_broker: HashMap<SocketAddr, Vec<(String, i32, i64)>> = HashMap::new();
        for (topic, partition, offset) in &fetchable {
            if let Some(leader) = self
                .cluster
                .metadata()
                .get_partition_leader(topic, *partition)
                .await
            {
                by_broker
                    .entry(leader)
                    .or_default()
                    .push((topic.clone(), *partition, *offset));
            }
        }

        let mut sent_any = false;
        for (broker_addr, partitions) in by_broker {
            match self
                .build_fetch_request(&partitions, &self.fetch_params)
                .await
            {
                Ok(request) => {
                    let partitions_info: Vec<(String, i32)> =
                        partitions.iter().map(|(t, p, _)| (t.clone(), *p)).collect();
                    let task = FetchRequestTask {
                        broker_addr,
                        request,
                        partitions: partitions_info.clone(),
                        generation: self.fetch_generation,
                    };
                    if self.fetch_task_tx.send(task).is_ok() {
                        for (topic, partition) in partitions_info {
                            self.pending_fetches.insert((topic, partition));
                        }
                        sent_any = true;
                    }
                }
                Err(e) => {
                    warn!("Failed to build fetch request for {}: {}", broker_addr, e);
                }
            }
        }
        sent_any
    }

    /// Periodic recovery for partitions that cannot currently be fetched
    /// (missing leader, topic not created yet, offsets not initialized).
    ///
    /// Without this, the orchestrator has no future that would retry: a
    /// consumer subscribed before its topic/leader existed would hang in
    /// `poll()` forever.
    async fn retry_fetches(&mut self) {
        if self
            .fetch_backoff_until
            .is_some_and(|until| tokio::time::Instant::now() < until)
        {
            return;
        }
        if self.mode == ConsumerMode::Direct
            && self.assigned_partitions.is_empty()
            && !self.subscribed_topics.is_empty()
        {
            let topics = self.subscribed_topics.clone();
            self.assign_all_partitions(&topics).await;
        }

        let sent = self.try_send_fetches().await;
        if sent || !self.pending_fetches.is_empty() || !self.next_in_line_records.is_empty() {
            return;
        }
        if self.assigned_partitions.is_empty() {
            return;
        }

        // Nothing is in flight and there is nothing buffered: metadata is
        // likely stale or a partition's position could not be initialized.
        let _ = self.refresh_metadata_debounced().await;
        match self.mode {
            ConsumerMode::Direct => self.init_offsets_for_assignment().await,
            ConsumerMode::Group => {
                if self.coordinator.is_some()
                    && let Err(e) = self.init_offsets_for_group().await
                {
                    debug!("Retry offset initialization failed: {}", e);
                }
            }
        }
        let _ = self.try_send_fetches().await;
    }

    // ==================================================================
    // Fetch result processing
    // ==================================================================

    async fn handle_fetch_result(&mut self, mut result: CompletedFetch) {
        if result.topic.is_empty()
            && !result.topic_id.is_nil()
            && let Some(name) = self
                .cluster
                .metadata()
                .get_topic_name_by_id(result.topic_id)
                .await
        {
            result.topic = name;
        }
        if result.topic.is_empty() {
            debug!(
                "Fetch result with unknown topic (topic_id={})",
                result.topic_id
            );
            return;
        }

        let tp = (result.topic.clone(), result.partition);
        if result.generation != self.fetch_generation {
            debug!(
                "Discarding stale fetch result (generation {} != {}) for {}/{}",
                result.generation, self.fetch_generation, result.topic, result.partition
            );
            return;
        }
        self.pending_fetches.remove(&tp);

        // A fetch result may arrive for a partition that was reassigned away
        // during a rebalance; ignore it so stale cursors/offsets are never
        // committed for partitions we no longer own.
        if self.mode == ConsumerMode::Group
            && !self
                .assigned_partitions
                .get(&result.topic)
                .map(|ps| ps.contains(&result.partition))
                .unwrap_or(false)
        {
            debug!(
                "Ignoring fetch result for unassigned {}/{}",
                result.topic, result.partition
            );
            return;
        }

        match KafkaErrorCode::from_i16(result.error_code) {
            KafkaErrorCode::NONE => {
                if let Some(batch) = result.records
                    && !batch.records.is_empty()
                {
                    let fetch_offset = self
                        .offsets
                        .get(&result.topic)
                        .and_then(|m| m.get(&result.partition))
                        .copied()
                        .unwrap_or(batch.base_offset);
                    let next_offset =
                        (batch.base_offset + batch.last_offset_delta as i64 + 1).max(fetch_offset);
                    if batch.is_control_batch() {
                        // Transaction markers (abort/commit) occupy offsets
                        // but carry no user data — advance the fetch position
                        // without yielding records.
                        debug!(
                            "Skipping control batch for {}/{}",
                            result.topic, result.partition
                        );
                        self.offsets
                            .entry(result.topic.clone())
                            .or_default()
                            .insert(result.partition, next_offset);
                    } else {
                        let cursor = RecordBatchCursor::new(
                            result.topic.clone(),
                            result.partition,
                            batch,
                            fetch_offset,
                        );
                        self.next_in_line_records.insert(tp, cursor);
                        self.offsets
                            .entry(result.topic.clone())
                            .or_default()
                            .insert(result.partition, next_offset);
                    }
                }
            }
            KafkaErrorCode::OFFSET_OUT_OF_RANGE => {
                warn!(
                    "OFFSET_OUT_OF_RANGE for {}/{}",
                    result.topic, result.partition
                );
                let ts = match self.config.auto_offset_reset {
                    AutoOffsetReset::Latest => LATEST_TIMESTAMP,
                    AutoOffsetReset::Earliest => EARLIEST_TIMESTAMP,
                    AutoOffsetReset::None => {
                        warn!(
                            "auto_offset_reset=None but OFFSET_OUT_OF_RANGE for {}/{}. Keeping current offset.",
                            result.topic, result.partition
                        );
                        self.backoff_fetch();
                        return;
                    }
                };
                if let Ok(new_offset) =
                    list_offset_for(&self.cluster, &result.topic, result.partition, ts).await
                {
                    debug!(
                        "Reset offset for {}/{} to {}",
                        result.topic, result.partition, new_offset
                    );
                    self.offsets
                        .entry(result.topic.clone())
                        .or_default()
                        .insert(result.partition, new_offset);
                    self.delivered_offsets
                        .entry(result.topic.clone())
                        .or_default()
                        .insert(result.partition, new_offset);
                }
            }
            KafkaErrorCode::REBALANCE_IN_PROGRESS => {
                debug!(
                    "REBALANCE_IN_PROGRESS from fetch for {}/{}",
                    result.topic, result.partition
                );
                self.backoff_fetch();
            }
            code if code.code() == -1 => {
                debug!("Network error for {}/{}", result.topic, result.partition);
                self.backoff_fetch();
            }
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
            | KafkaErrorCode::LEADER_NOT_AVAILABLE
            | KafkaErrorCode::NOT_LEADER_OR_FOLLOWER
            | KafkaErrorCode::REPLICA_NOT_AVAILABLE
            | KafkaErrorCode::FENCED_LEADER_EPOCH
            | KafkaErrorCode::UNKNOWN_LEADER_EPOCH
            | KafkaErrorCode::UNKNOWN_TOPIC_ID
            | KafkaErrorCode::INCONSISTENT_TOPIC_ID => {
                debug!(
                    "Recoverable fetch error code={} for {}/{}, refreshing metadata",
                    result.error_code, result.topic, result.partition
                );
                let _ = self.refresh_metadata_debounced().await;
                self.backoff_fetch();
            }
            code => {
                warn!(
                    "Fetch error for {}/{}: {}",
                    result.topic, result.partition, code
                );
                self.backoff_fetch();
            }
        }
    }

    /// Delay the next fetch after a broker error to avoid a hot retry loop.
    fn backoff_fetch(&mut self) {
        self.fetch_backoff_until = Some(tokio::time::Instant::now() + Duration::from_millis(500));
    }

    // ==================================================================
    // Record draining
    // ==================================================================

    async fn drain_and_send(&mut self) {
        loop {
            if self.next_in_line_records.is_empty() {
                self.try_send_fetches().await;
                return;
            }

            let max = self.config.max_poll_records;
            let mut records = Vec::with_capacity(max);
            let mut exhausted_keys = Vec::new();
            let mut made_progress = true;

            // Round-robin across all non-exhausted cursors.
            // Each outer iteration tries one record per partition until
            // max_poll_records is reached or no partition has more data.
            while records.len() < max && made_progress {
                made_progress = false;
                for (key, cursor) in &mut self.next_in_line_records {
                    if records.len() >= max {
                        break;
                    }
                    if cursor.is_exhausted() {
                        continue;
                    }
                    if let Some(record) = cursor.next() {
                        records.push(record);
                        made_progress = true;
                    }
                    if cursor.is_exhausted() {
                        exhausted_keys.push(key.clone());
                    }
                }
            }

            // Remove exhausted cursors from the map.
            for key in &exhausted_keys {
                self.next_in_line_records.remove(key);
            }
            let has_exhausted = !exhausted_keys.is_empty();
            exhausted_keys.clear();

            if records.is_empty() || self.record_tx.is_closed() {
                return;
            }

            let _ = self.record_tx.send(records).await;

            if has_exhausted {
                self.try_send_fetches().await;
            }

            tokio::task::yield_now().await;
        }
    }

    // ==================================================================
    // Offset commit & heartbeat (group RPCs with cached state)
    // ==================================================================

    async fn do_commit(&mut self) -> Result<()> {
        if self.config.group_id.is_none() {
            return Ok(());
        }
        // Commit only positions that were actually handed to the caller.
        // Committing `self.offsets` here would publish prefetched records
        // that may never be delivered (e.g. if the process exits).
        let commit_offsets = &self.delivered_offsets;
        if commit_offsets.is_empty() {
            return Ok(());
        }
        let group_id = self.config.group_id.as_deref().unwrap();

        // Only commit offsets for partitions we currently own; partitions
        // reassigned away during a rebalance must not be committed here.
        let assigned = &self.assigned_partitions;
        let topic_partitions: HashMap<String, Vec<(i32, i64)>> = commit_offsets
            .iter()
            .filter_map(|(t, m)| {
                let ps = assigned.get(t)?;
                let filtered: Vec<(i32, i64)> = m
                    .iter()
                    .filter(|(p, _)| ps.contains(p))
                    .map(|(p, o)| (*p, *o))
                    .collect();
                if filtered.is_empty() {
                    None
                } else {
                    Some((t.clone(), filtered))
                }
            })
            .collect();
        if topic_partitions.is_empty() {
            return Ok(());
        }

        let mut topic_ids = Vec::with_capacity(topic_partitions.len());
        for topic in topic_partitions.keys() {
            let tid = self
                .cluster
                .metadata()
                .get_topic(topic)
                .await
                .map(|t| t.topic_id)
                .unwrap_or_else(uuid::Uuid::nil);
            topic_ids.push(tid);
        }

        let topics: Vec<OffsetCommitRequestTopic> = topic_partitions
            .into_iter()
            .zip(topic_ids)
            .map(|((name, partitions), topic_id)| OffsetCommitRequestTopic {
                name,
                topic_id,
                partitions: partitions
                    .into_iter()
                    .map(
                        |(partition_index, committed_offset)| OffsetCommitRequestPartition {
                            partition_index,
                            committed_offset,
                            committed_leader_epoch: -1,
                            committed_metadata: None,
                        },
                    )
                    .collect(),
            })
            .collect();

        let request = OffsetCommitRequest {
            group_id: group_id.to_string(),
            generation_id_or_member_epoch: self.group_generation_id,
            member_id: self.group_member_id.clone(),
            group_instance_id: None,
            retention_time_ms: -1,
            topics,
        };

        let max_attempts = self.config.retries.max(1) as u32;
        let mut backoff = self.config.retry_backoff;

        for attempt in 0..max_attempts {
            let coord = match self.coordinator {
                Some(addr) => addr,
                None => match find_coordinator_raw(&self.cluster, group_id).await {
                    Ok(addr) => {
                        self.coordinator = Some(addr);
                        addr
                    }
                    Err(_) if attempt + 1 < max_attempts => {
                        tokio::time::sleep(backoff).await;
                        backoff = backoff.mul_f32(2.0);
                        continue;
                    }
                    Err(_) => return Err(KafkaError::NoCoordinator),
                },
            };

            let response: Result<crate::protocol::OffsetCommitResponse> =
                self.cluster.send_to_broker(coord, &request).await;

            match response {
                Ok(resp) => {
                    let has_retriable_error =
                        resp.topics.iter().flat_map(|t| &t.partitions).any(|p| {
                            let code = KafkaErrorCode::from_i16(p.error_code);
                            code.is_retriable() || code == KafkaErrorCode::NOT_COORDINATOR
                        });
                    let not_coordinator = resp
                        .topics
                        .iter()
                        .flat_map(|t| &t.partitions)
                        .any(|p| p.error_code == KafkaErrorCode::NOT_COORDINATOR.code());

                    if has_retriable_error && attempt + 1 < max_attempts {
                        debug!(
                            "Commit got retriable error (attempt {}/{}), retrying...",
                            attempt + 1,
                            max_attempts
                        );
                        if not_coordinator
                            && let Ok(addr) = find_coordinator_raw(&self.cluster, group_id).await
                        {
                            self.coordinator = Some(addr);
                        }
                        tokio::time::sleep(backoff).await;
                        backoff = backoff.mul_f32(2.0);
                        continue;
                    }

                    for tr in resp.topics {
                        for pr in tr.partitions {
                            if pr.error_code != 0 {
                                return Err(KafkaError::OffsetCommitError(
                                    KafkaErrorCode::from_i16(pr.error_code),
                                ));
                            }
                        }
                    }
                    return Ok(());
                }
                Err(KafkaError::ConnectionClosed | KafkaError::Io(_))
                    if attempt + 1 < max_attempts =>
                {
                    debug!(
                        "Commit connection failed (attempt {}/{}), retrying...",
                        attempt + 1,
                        max_attempts
                    );
                    if let Ok(addr) = find_coordinator_raw(&self.cluster, group_id).await {
                        self.coordinator = Some(addr);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.mul_f32(2.0);
                }
                Err(e) => return Err(e),
            }
        }
        Err(KafkaError::NoCoordinator)
    }

    async fn send_leave_group(&self) -> Result<()> {
        if self.group_member_id.is_empty() {
            return Ok(());
        }
        let Some(coord) = self.coordinator else {
            return Ok(());
        };
        let group_id = self.config.group_id.as_deref().unwrap();
        use crate::protocol::leave_group_request::MemberIdentity;
        let request = LeaveGroupRequest {
            group_id: group_id.to_string(),
            member_id: self.group_member_id.clone(),
            members: vec![MemberIdentity {
                member_id: self.group_member_id.clone(),
                group_instance_id: None,
                reason: None,
            }],
        };
        let response: crate::protocol::LeaveGroupResponse =
            self.cluster.send_to_broker(coord, &request).await?;
        if response.error_code != 0 {
            warn!("LeaveGroup failed: error {}", response.error_code);
        }
        Ok(())
    }

    async fn send_heartbeat_raw(&self) -> Result<()> {
        if self.group_member_id.is_empty() {
            return Ok(());
        }
        let Some(group_id) = self.config.group_id.as_deref() else {
            return Ok(());
        };
        // Fallback: find coordinator fresh if not cached
        let coord = match self.coordinator {
            Some(addr) => addr,
            None => find_coordinator_raw(&self.cluster, group_id).await?,
        };
        let request = HeartbeatRequest {
            group_id: group_id.to_string(),
            generation_id: self.group_generation_id,
            member_id: self.group_member_id.clone(),
            group_instance_id: None,
        };
        let response: crate::protocol::HeartbeatResponse =
            self.cluster.send_to_broker(coord, &request).await?;
        crate::consumer::util::map_heartbeat_error(
            response.error_code,
            self.group_generation_id,
            &self.group_member_id,
        )
    }
}
