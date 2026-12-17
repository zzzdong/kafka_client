//! Incremental fetch sessions (KIP-227).
//!
//! Kafka 2.7+ brokers (FetchRequest v7+) can remember the set of partitions a
//! consumer is fetching from. After the first *full* request creates a session,
//! subsequent *incremental* requests only carry partitions whose fetch offset
//! changed, plus the partitions that were added or removed. This drastically
//! reduces request size and broker-side work for consumers with many
//! partitions.
//!
//! # State discipline
//!
//! `prepare()` is pure with respect to the session bookkeeping: it computes the
//! request (kind, epoch, changed partitions, forgotten partitions) from the
//! last *confirmed* state without mutating `known` or the epoch. Only
//! `complete()` applies the response: it advances the epoch and records the
//! offsets the broker confirmed. A request that fails or is abandoned goes
//! through `abort()`, which forgets the session so the next request is a fresh
//! full fetch. This keeps the client and broker in step even when requests are
//! lost or reordered.
//!
//! ```text
//! (no session) --full(epoch 0)--> active(id) --incremental(epoch n)--> active
//!      ^                              |                                   |
//!      |   session error / transport  |                                   |
//!      +------------------------------+-----------------------------------+
//! ```
//!
//! When the broker does not support sessions (or declines to create one, which
//! is visible as `session_id == 0` in the response), the tracker falls back to
//! sessionless full fetches with `session_id = 0` / `session_epoch = -1` (the
//! protocol defaults), which is also what older brokers expect. A *session
//! level error* on a full request is retried as a full request (with backoff);
//! it does not permanently disable sessions.

use std::collections::HashMap;
use std::net::SocketAddr;

use kafka_client_protocol::KafkaErrorCode;

/// A fetch request without a session is encoded with `session_id = 0`.
pub(crate) const NO_SESSION_ID: i32 = 0;
/// Epoch used to create a new session.
pub(crate) const INITIAL_EPOCH: i32 = 0;
/// Epoch that closes an existing session ("final epoch").
pub(crate) const FINAL_EPOCH: i32 = -1;

/// A partition to fetch, together with the offset the consumer wants next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionFetch {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionKind {
    /// A full fetch: every partition is listed. Creates a session when
    /// `epoch == INITIAL_EPOCH`, or closes it when `epoch == FINAL_EPOCH`.
    Full,
    /// An incremental fetch: only changed/added partitions are listed and
    /// removed partitions are reported in `forgotten`.
    Incremental,
}

/// The session-related fields of a FetchRequest.
#[derive(Debug, Clone)]
pub(crate) struct SessionRequest {
    pub kind: SessionKind,
    pub session_id: i32,
    pub epoch: i32,
    /// Partitions to include in the request.
    pub partitions: Vec<PartitionFetch>,
    /// Partitions to remove from the session (incremental only).
    pub forgotten: Vec<(String, i32)>,
}

impl SessionRequest {
    /// Whether the request reuses an established session.
    #[cfg(test)]
    pub(crate) fn is_incremental(&self) -> bool {
        self.kind == SessionKind::Incremental
    }

    /// A final-epoch request that releases a session on the broker.
    pub(crate) fn final_epoch(session_id: i32) -> Self {
        Self {
            kind: SessionKind::Full,
            session_id,
            epoch: FINAL_EPOCH,
            partitions: Vec::new(),
            forgotten: Vec::new(),
        }
    }
}

/// What the caller should do after a response was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseAction {
    /// The response was applied and the session bookkeeping is up to date.
    Applied,
    /// The request failed at the transport/session/protocol level; the session
    /// (if any) was forgotten and the fetch must be retried (a fresh full
    /// request will be built).
    Retry,
    /// The broker does not support sessions; the next request is sessionless.
    Sessionless,
}

/// What to do with a response that belongs to an older assignment generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StaleAction {
    /// Nothing to release.
    None,
    /// The broker-side session with this id is not tracked locally any more;
    /// release it with a best-effort final-epoch request.
    CloseSession(i32),
}

#[derive(Debug, Default)]
struct BrokerSession {
    session_id: i32,
    /// Epoch to use for the *next* request (only advanced in `complete`).
    next_epoch: i32,
    /// Offsets the broker confirmed for this session.
    known: HashMap<(String, i32), i64>,
    /// A session was successfully created by the broker.
    active: bool,
    /// The broker does not support fetch sessions; always send full sessionless
    /// requests. This is a property of the broker, so it survives a reset.
    disabled: bool,
}

impl BrokerSession {
    fn clear_session(&mut self) {
        self.session_id = NO_SESSION_ID;
        self.next_epoch = INITIAL_EPOCH;
        self.known.clear();
        self.active = false;
    }
}

/// Per-broker incremental fetch session state.
#[derive(Debug)]
pub(crate) struct FetchSessionTracker {
    enabled: bool,
    brokers: HashMap<SocketAddr, BrokerSession>,
}

impl FetchSessionTracker {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            brokers: HashMap::new(),
        }
    }

    /// Build the session fields for the next request to `broker`.
    ///
    /// `desired` must be the complete set of partitions wanted from this broker
    /// (including partitions that are temporarily buffered), with their next
    /// fetch offsets. This function does not mutate the confirmed session state.
    pub(crate) fn prepare(
        &mut self,
        broker: SocketAddr,
        desired: &[PartitionFetch],
    ) -> SessionRequest {
        let state = self.brokers.entry(broker).or_default();

        if !self.enabled || state.disabled {
            return Self::sessionless_full(desired);
        }

        if !state.active {
            return SessionRequest {
                kind: SessionKind::Full,
                session_id: NO_SESSION_ID,
                epoch: INITIAL_EPOCH,
                partitions: desired.to_vec(),
                forgotten: Vec::new(),
            };
        }

        let mut changed = Vec::new();
        let mut desired_offsets: HashMap<(String, i32), i64> =
            HashMap::with_capacity(desired.len());
        for p in desired {
            let key = (p.topic.clone(), p.partition);
            if state.known.get(&key) != Some(&p.offset) {
                changed.push(p.clone());
            }
            desired_offsets.insert(key, p.offset);
        }

        let mut forgotten: Vec<(String, i32)> = state
            .known
            .keys()
            .filter(|key| !desired_offsets.contains_key(*key))
            .cloned()
            .collect();
        forgotten.sort();

        SessionRequest {
            kind: SessionKind::Incremental,
            session_id: state.session_id,
            epoch: state.next_epoch,
            partitions: changed,
            forgotten,
        }
    }

    /// Apply a response (or failure) to a request previously produced by
    /// [`Self::prepare`].
    ///
    /// On any failure the session is forgotten (`abort`-like) and the caller is
    /// asked to retry; only a successful response commits `known` and the next
    /// epoch.
    pub(crate) fn complete(
        &mut self,
        broker: SocketAddr,
        request: &SessionRequest,
        response_session_id: i32,
        error_code: KafkaErrorCode,
    ) -> ResponseAction {
        let state = self.brokers.entry(broker).or_default();

        if matches!(
            error_code,
            KafkaErrorCode::FETCH_SESSION_ID_NOT_FOUND
                | KafkaErrorCode::INVALID_FETCH_SESSION_EPOCH
        ) {
            // The session is gone or out of sync. Retry with a fresh full
            // request; do NOT permanently disable sessions (the next full
            // request may well succeed, e.g. after the broker restarted).
            state.clear_session();
            return ResponseAction::Retry;
        }

        if error_code != KafkaErrorCode::NONE {
            // The request was not successfully processed: whether the broker
            // applied the incremental changes is unknown, so forget the session
            // and let the caller retry with a full request. The caller decides
            // whether the error itself is worth retrying.
            state.clear_session();
            return ResponseAction::Retry;
        }

        match request.kind {
            SessionKind::Full => {
                if response_session_id != NO_SESSION_ID {
                    state.active = true;
                    state.session_id = response_session_id;
                    state.next_epoch = INITIAL_EPOCH + 1;
                    state.known = request
                        .partitions
                        .iter()
                        .map(|p| ((p.topic.clone(), p.partition), p.offset))
                        .collect();
                    ResponseAction::Applied
                } else {
                    // The broker served the full fetch but did not create a
                    // session (old protocol version, sessions disabled or cache
                    // full): stay sessionless.
                    state.clear_session();
                    state.disabled = true;
                    ResponseAction::Sessionless
                }
            }
            SessionKind::Incremental => {
                if response_session_id == NO_SESSION_ID {
                    // Session closed by the broker: fall back to sessionless and
                    // let the caller retry with a full request.
                    state.clear_session();
                    state.disabled = true;
                    return ResponseAction::Sessionless;
                }
                if response_session_id != request.session_id {
                    state.clear_session();
                    return ResponseAction::Retry;
                }
                let Some(next_epoch) = request.epoch.checked_add(1) else {
                    state.clear_session();
                    return ResponseAction::Retry;
                };
                for (topic, partition) in &request.forgotten {
                    state.known.remove(&(topic.clone(), *partition));
                }
                for p in &request.partitions {
                    state.known.insert((p.topic.clone(), p.partition), p.offset);
                }
                state.active = true;
                state.session_id = response_session_id;
                state.next_epoch = next_epoch;
                ResponseAction::Applied
            }
        }
    }

    /// A request could not be delivered (transport error). Whether the broker
    /// applied it is unknown, so the session must be considered lost.
    pub(crate) fn abort(&mut self, broker: SocketAddr) {
        if let Some(state) = self.brokers.get_mut(&broker) {
            state.clear_session();
        }
    }

    /// Forget the broker's session and return the broker-side session id that
    /// was active (if any), so the caller can release it with a best-effort
    /// final-epoch close.
    ///
    /// Used when a fetch response proves the session is unusable (for example a
    /// partition error because the session still remembers a topic's old topic
    /// id after the topic was deleted and recreated). The next `prepare()` is a
    /// fresh full request that lists every desired partition again.
    pub(crate) fn abort_and_take_session_id(&mut self, broker: SocketAddr) -> Option<i32> {
        let state = self.brokers.get_mut(&broker)?;
        let session_id =
            (state.active && state.session_id != NO_SESSION_ID).then_some(state.session_id);
        state.clear_session();
        session_id
    }

    /// Currently tracked session id for a broker (`None` when no session is
    /// active or sessions are disabled).
    pub(crate) fn active_session_id(&self, broker: SocketAddr) -> Option<i32> {
        self.brokers
            .get(&broker)
            .filter(|state| state.active)
            .map(|state| state.session_id)
    }

    /// Reconcile a response that belongs to an older assignment generation.
    ///
    /// The data of such a response is always discarded by the caller; this only
    /// keeps the session bookkeeping consistent:
    ///
    /// * if the local state still tracks exactly the session the request used
    ///   (e.g. an incremental `assign()` bumped nothing, or a rebalance kept the
    ///   session), apply the response's epoch/known bookkeeping so the next
    ///   request continues from it;
    /// * otherwise the broker may hold a session that is no longer tracked
    ///   locally (created by an old full request or left over after a reset);
    ///   report its id so the caller can send a best-effort final-epoch close.
    pub(crate) fn on_stale(
        &mut self,
        broker: SocketAddr,
        request: &SessionRequest,
        response_session_id: i32,
        error_code: KafkaErrorCode,
    ) -> StaleAction {
        let (same_session, current_session_id) = {
            let state = self.brokers.entry(broker).or_default();
            let same = if request.kind == SessionKind::Full {
                error_code == KafkaErrorCode::NONE
                    && response_session_id != NO_SESSION_ID
                    && state.active
                    && state.session_id == response_session_id
            } else {
                request.session_id != NO_SESSION_ID
                    && state.active
                    && state.session_id == request.session_id
            };
            (same, (state.active, state.session_id))
        };

        if same_session {
            let _ = self.complete(broker, request, response_session_id, error_code);
            return StaleAction::None;
        }

        // Prefer the id the broker reported for this response; for an
        // incremental request it is the session the request was sent on.
        let stale_id = if error_code == KafkaErrorCode::NONE && response_session_id != NO_SESSION_ID
        {
            response_session_id
        } else {
            request.session_id
        };
        if stale_id != NO_SESSION_ID && !(current_session_id.0 && current_session_id.1 == stale_id)
        {
            return StaleAction::CloseSession(stale_id);
        }
        StaleAction::None
    }

    /// A stale-generation request failed at the transport level.
    ///
    /// If the local state still tracks the session that request used, the
    /// session is forgotten (we do not know whether the broker applied it).
    pub(crate) fn on_stale_transport_error(
        &mut self,
        broker: SocketAddr,
        request: &SessionRequest,
    ) {
        let should_abort = self
            .brokers
            .get(&broker)
            .is_some_and(|state| state.active && state.session_id == request.session_id);
        if should_abort {
            self.abort(broker);
        }
    }

    /// Build final-epoch requests that release the sessions on the brokers.
    ///
    /// The requests are meant to be sent best-effort (errors are irrelevant: the
    /// broker evicts abandoned sessions on its own). Session state is cleared
    /// afterwards, while the "broker does not support sessions" flag is kept.
    pub(crate) fn close_and_reset(&mut self) -> Vec<(SocketAddr, SessionRequest)> {
        let mut closes = Vec::new();
        for (broker, state) in self.brokers.iter_mut() {
            if state.active && state.session_id != NO_SESSION_ID {
                closes.push((*broker, SessionRequest::final_epoch(state.session_id)));
            }
            state.clear_session();
        }
        closes
    }

    /// Number of established sessions (for tests and diagnostics).
    #[cfg(test)]
    pub(crate) fn active_sessions(&self) -> usize {
        self.brokers.values().filter(|s| s.active).count()
    }

    /// Currently tracked session id for a broker (tests).
    #[cfg(test)]
    pub(crate) fn session_id_for(&self, broker: SocketAddr) -> Option<i32> {
        self.active_session_id(broker)
    }

    /// Confirmed offsets for a broker (tests).
    #[cfg(test)]
    pub(crate) fn known_for(&self, broker: SocketAddr) -> HashMap<(String, i32), i64> {
        self.brokers
            .get(&broker)
            .map(|state| state.known.clone())
            .unwrap_or_default()
    }

    fn sessionless_full(desired: &[PartitionFetch]) -> SessionRequest {
        SessionRequest {
            kind: SessionKind::Full,
            session_id: NO_SESSION_ID,
            epoch: FINAL_EPOCH,
            partitions: desired.to_vec(),
            forgotten: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn part(topic: &str, partition: i32, offset: i64) -> PartitionFetch {
        PartitionFetch {
            topic: topic.to_string(),
            partition,
            offset,
        }
    }

    #[test]
    fn first_request_is_a_full_session_creation() {
        let mut tracker = FetchSessionTracker::new(true);
        let req = tracker.prepare(addr(1), &[part("t", 0, 0), part("t", 1, 5)]);
        assert_eq!(req.kind, SessionKind::Full);
        assert_eq!(req.session_id, NO_SESSION_ID);
        assert_eq!(req.epoch, INITIAL_EPOCH);
        assert_eq!(req.partitions.len(), 2);
        assert!(req.forgotten.is_empty());
    }

    #[test]
    fn prepare_does_not_commit_session_state() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 10)]);
        tracker.complete(broker, &req, 42, KafkaErrorCode::NONE);

        // Two prepares without a complete must produce the same request: no
        // state is mutated until the broker confirms.
        let before = tracker.known_for(broker);
        let first = tracker.prepare(broker, &[part("t", 0, 20)]);
        let second = tracker.prepare(broker, &[part("t", 0, 20)]);
        assert_eq!(first.kind, SessionKind::Incremental);
        assert_eq!(first.partitions, second.partitions);
        assert_eq!(first.epoch, second.epoch);
        assert_eq!(first.epoch, 1);
        assert_eq!(
            tracker.known_for(broker),
            before,
            "prepare must not update known"
        );
        assert_eq!(tracker.session_id_for(broker), Some(42));
    }

    #[test]
    fn complete_commits_known_and_epoch() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0), part("t", 1, 0)]);
        assert_eq!(
            tracker.complete(broker, &req, 42, KafkaErrorCode::NONE),
            ResponseAction::Applied
        );
        assert_eq!(tracker.known_for(broker)[&("t".into(), 0)], 0);

        let req2 = tracker.prepare(broker, &[part("t", 0, 10), part("t", 1, 0)]);
        assert_eq!(req2.kind, SessionKind::Incremental);
        assert_eq!(req2.epoch, 1);
        assert_eq!(req2.partitions, vec![part("t", 0, 10)]);
        // Not committed until the response arrives.
        assert_eq!(tracker.known_for(broker)[&("t".into(), 0)], 0);

        assert_eq!(
            tracker.complete(broker, &req2, 42, KafkaErrorCode::NONE),
            ResponseAction::Applied
        );
        assert_eq!(tracker.known_for(broker)[&("t".into(), 0)], 10);
        let req3 = tracker.prepare(broker, &[part("t", 0, 10), part("t", 1, 0)]);
        assert!(
            req3.partitions.is_empty(),
            "nothing changed since the last confirmed request"
        );
        assert_eq!(req3.epoch, 2);
    }

    #[test]
    fn failed_incremental_request_forgets_session_instead_of_poisoning_known() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 42, KafkaErrorCode::NONE);

        let _req2 = tracker.prepare(broker, &[part("t", 0, 10)]);
        // Transport failure: caller aborts.
        tracker.abort(broker);
        assert_eq!(tracker.active_sessions(), 0);
        assert!(tracker.known_for(broker).is_empty());

        // Next prepare is a full request with the current desired set, epoch 0.
        let retry = tracker.prepare(broker, &[part("t", 0, 10)]);
        assert_eq!(retry.kind, SessionKind::Full);
        assert_eq!(retry.session_id, NO_SESSION_ID);
        assert_eq!(retry.epoch, INITIAL_EPOCH);
        assert_eq!(retry.partitions, vec![part("t", 0, 10)]);
        assert_eq!(
            tracker.known_for(broker).len(),
            0,
            "known only changes on complete"
        );
    }

    #[test]
    fn abort_and_take_session_id_releases_the_session_for_a_full_retry() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let full = tracker.prepare(broker, &[part("t", 0, 0), part("t", 1, 2)]);
        tracker.complete(broker, &full, 42, KafkaErrorCode::NONE);
        assert_eq!(tracker.active_session_id(broker), Some(42));

        // A normal incremental request is in flight when the broker reports a
        // stale-topic error. The caller discards the session and receives the
        // id to release on the broker.
        let incremental = tracker.prepare(broker, &[part("t", 0, 5), part("t", 1, 2)]);
        assert_eq!(incremental.kind, SessionKind::Incremental);
        assert_eq!(tracker.abort_and_take_session_id(broker), Some(42));
        assert_eq!(tracker.active_sessions(), 0);
        assert!(tracker.known_for(broker).is_empty());
        assert_eq!(tracker.active_session_id(broker), None);

        // Second abort is a no-op: the id is only returned once.
        assert_eq!(tracker.abort_and_take_session_id(broker), None);

        // The next request is a full request listing every desired partition
        // again (so the caller's request builder re-resolves their topic ids).
        let retry = tracker.prepare(broker, &[part("t", 0, 5), part("t", 1, 2)]);
        assert_eq!(retry.kind, SessionKind::Full);
        assert_eq!(retry.session_id, NO_SESSION_ID);
        assert_eq!(retry.epoch, INITIAL_EPOCH);
        assert_eq!(retry.partitions, vec![part("t", 0, 5), part("t", 1, 2)]);
        assert!(retry.forgotten.is_empty());
    }

    #[test]
    fn session_not_found_resets_and_retries_with_full_request() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 9, KafkaErrorCode::NONE);

        let req2 = tracker.prepare(broker, &[part("t", 0, 4)]);
        assert!(req2.is_incremental());
        let action = tracker.complete(
            broker,
            &req2,
            NO_SESSION_ID,
            KafkaErrorCode::FETCH_SESSION_ID_NOT_FOUND,
        );
        assert_eq!(action, ResponseAction::Retry);
        assert_eq!(tracker.active_sessions(), 0);

        let retry = tracker.prepare(broker, &[part("t", 0, 4)]);
        assert_eq!(retry.kind, SessionKind::Full);
        assert_eq!(retry.session_id, NO_SESSION_ID);
        assert_eq!(retry.epoch, INITIAL_EPOCH);
        assert_eq!(retry.partitions, vec![part("t", 0, 4)]);
    }

    #[test]
    fn invalid_epoch_resets_and_retries() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 3, KafkaErrorCode::NONE);

        let req2 = tracker.prepare(broker, &[part("t", 0, 0)]);
        let action = tracker.complete(
            broker,
            &req2,
            3,
            KafkaErrorCode::INVALID_FETCH_SESSION_EPOCH,
        );
        assert_eq!(action, ResponseAction::Retry);
        let next = tracker.prepare(broker, &[part("t", 0, 0)]);
        assert_eq!(next.kind, SessionKind::Full);
        assert_eq!(next.epoch, INITIAL_EPOCH);
    }

    #[test]
    fn full_request_session_error_retries_instead_of_disabling_sessions() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        assert_eq!(req.kind, SessionKind::Full);
        let action = tracker.complete(
            broker,
            &req,
            NO_SESSION_ID,
            KafkaErrorCode::FETCH_SESSION_ID_NOT_FOUND,
        );
        assert_eq!(action, ResponseAction::Retry);

        // The next request is still a session-creating full request, not a
        // permanently sessionless one.
        let retry = tracker.prepare(broker, &[part("t", 0, 0)]);
        assert_eq!(retry.kind, SessionKind::Full);
        assert_eq!(retry.epoch, INITIAL_EPOCH);
        assert_eq!(retry.session_id, NO_SESSION_ID);
        // And a successful retry activates the session.
        assert_eq!(
            tracker.complete(broker, &retry, 77, KafkaErrorCode::NONE),
            ResponseAction::Applied
        );
        assert_eq!(tracker.session_id_for(broker), Some(77));
    }

    #[test]
    fn unrelated_top_level_error_aborts_session_and_retries_full() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 8, KafkaErrorCode::NONE);
        let req2 = tracker.prepare(broker, &[part("t", 0, 1)]);
        let action = tracker.complete(broker, &req2, 8, KafkaErrorCode::from_i16(-1));
        assert_eq!(action, ResponseAction::Retry);
        assert_eq!(tracker.active_sessions(), 0);
        let next = tracker.prepare(broker, &[part("t", 0, 1)]);
        assert_eq!(next.kind, SessionKind::Full);
        assert_eq!(next.epoch, INITIAL_EPOCH);
    }

    #[test]
    fn broker_without_session_support_falls_back_to_sessionless() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0), part("t", 1, 3)]);
        // Old broker: session fields are not even encoded, response is 0.
        let action = tracker.complete(broker, &req, NO_SESSION_ID, KafkaErrorCode::NONE);
        assert_eq!(action, ResponseAction::Sessionless);
        assert_eq!(tracker.active_sessions(), 0);

        let next = tracker.prepare(broker, &[part("t", 0, 0), part("t", 1, 3)]);
        assert_eq!(next.kind, SessionKind::Full);
        assert_eq!(next.session_id, NO_SESSION_ID);
        assert_eq!(next.epoch, FINAL_EPOCH, "sessionless fetches use epoch -1");
        assert_eq!(
            next.partitions.len(),
            2,
            "sessionless fetch lists everything"
        );
    }

    #[test]
    fn disabled_tracker_always_uses_sessionless_full_requests() {
        let mut tracker = FetchSessionTracker::new(false);
        for _ in 0..3 {
            let req = tracker.prepare(addr(1), &[part("t", 0, 1)]);
            assert_eq!(req.kind, SessionKind::Full);
            assert_eq!(req.session_id, NO_SESSION_ID);
            assert_eq!(req.epoch, FINAL_EPOCH);
            tracker.complete(addr(1), &req, NO_SESSION_ID, KafkaErrorCode::NONE);
        }
        assert_eq!(tracker.active_sessions(), 0);
    }

    #[test]
    fn added_and_removed_partitions_are_maintained() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0), part("t", 1, 0)]);
        tracker.complete(broker, &req, 7, KafkaErrorCode::NONE);

        // Partition 1 removed, partition 2 added.
        let req2 = tracker.prepare(broker, &[part("t", 0, 0), part("t", 2, 0)]);
        assert_eq!(req2.kind, SessionKind::Incremental);
        assert_eq!(
            req2.partitions,
            vec![part("t", 2, 0)],
            "new partition is added explicitly"
        );
        assert_eq!(req2.forgotten, vec![("t".to_string(), 1)]);
        tracker.complete(broker, &req2, 7, KafkaErrorCode::NONE);
        assert!(!tracker.known_for(broker).contains_key(&("t".into(), 1)));
        assert!(tracker.known_for(broker).contains_key(&("t".into(), 2)));
    }

    #[test]
    fn buffered_partition_stays_in_desired_set_so_it_is_not_forgotten() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0), part("t", 1, 0)]);
        tracker.complete(broker, &req, 7, KafkaErrorCode::NONE);

        // Partition 1 is temporarily buffered and stays in the desired set with
        // its old offset: it must never appear in `forgotten`.
        let req2 = tracker.prepare(broker, &[part("t", 0, 5), part("t", 1, 0)]);
        assert_eq!(req2.partitions, vec![part("t", 0, 5)]);
        assert!(
            req2.forgotten.is_empty(),
            "a still-assigned buffered partition must not be forgotten"
        );
    }

    #[test]
    fn close_emits_final_epoch_and_resets() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 11, KafkaErrorCode::NONE);
        let req2 = tracker.prepare(broker, &[part("t", 0, 2)]);
        tracker.complete(broker, &req2, 11, KafkaErrorCode::NONE);

        let closes = tracker.close_and_reset();
        assert_eq!(closes.len(), 1);
        let (closed_broker, close_req) = &closes[0];
        assert_eq!(*closed_broker, broker);
        assert_eq!(close_req.session_id, 11);
        assert_eq!(close_req.epoch, FINAL_EPOCH);
        assert!(close_req.partitions.is_empty());

        let fresh = tracker.prepare(broker, &[part("t", 0, 2)]);
        assert_eq!(fresh.kind, SessionKind::Full);
        assert_eq!(fresh.epoch, INITIAL_EPOCH);
        assert_eq!(fresh.session_id, NO_SESSION_ID);
    }

    #[test]
    fn stale_response_on_the_tracked_session_reconciles_bookkeeping() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 5, KafkaErrorCode::NONE);

        // An incremental request was in flight when the assignment generation
        // changed, but the session is still the tracked one (e.g. `assign()`
        // did not reset sessions).
        let req2 = tracker.prepare(broker, &[part("t", 0, 8)]);
        let action = tracker.on_stale(broker, &req2, 5, KafkaErrorCode::NONE);
        assert_eq!(action, StaleAction::None);
        assert_eq!(
            tracker.known_for(broker)[&("t".into(), 0)],
            8,
            "the broker applied the request, so the confirmed offset advances"
        );
        let next = tracker.prepare(broker, &[part("t", 0, 12)]);
        assert_eq!(next.epoch, 2, "epoch advanced by the stale response");
        assert_eq!(next.partitions, vec![part("t", 0, 12)]);
    }

    #[test]
    fn stale_full_response_that_created_an_untracked_session_is_closed() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        // A full request was in flight when sessions were reset/closed by a
        // rebalance; the broker still created session 33 for it.
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        let action = tracker.on_stale(broker, &req, 33, KafkaErrorCode::NONE);
        assert_eq!(action, StaleAction::CloseSession(33));
        assert_eq!(tracker.active_sessions(), 0);
    }

    #[test]
    fn stale_incremental_response_for_an_old_session_is_closed() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 11, KafkaErrorCode::NONE);

        let req2 = tracker.prepare(broker, &[part("t", 0, 4)]);
        // Sessions were reset (e.g. rebalance closed session 11) before the
        // response for request 2 arrived.
        tracker.abort(broker);
        let action = tracker.on_stale(broker, &req2, 11, KafkaErrorCode::NONE);
        assert_eq!(action, StaleAction::CloseSession(11));
    }

    #[test]
    fn stale_response_for_current_session_is_not_closed() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        // New session 20 is current, old request used session 11.
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 20, KafkaErrorCode::NONE);
        let old_req = SessionRequest {
            kind: SessionKind::Incremental,
            session_id: 11,
            epoch: 3,
            partitions: vec![],
            forgotten: vec![],
        };
        let action = tracker.on_stale(broker, &old_req, 11, KafkaErrorCode::NONE);
        assert_eq!(action, StaleAction::CloseSession(11));
        assert_eq!(
            tracker.session_id_for(broker),
            Some(20),
            "the current session must not be disturbed"
        );
    }

    #[test]
    fn stale_transport_error_only_aborts_the_matching_session() {
        let mut tracker = FetchSessionTracker::new(true);
        let broker = addr(1);
        let req = tracker.prepare(broker, &[part("t", 0, 0)]);
        tracker.complete(broker, &req, 5, KafkaErrorCode::NONE);
        let req2 = tracker.prepare(broker, &[part("t", 0, 1)]);

        // A newer session is current: the old request's transport error must
        // not abort it.
        let old_req = SessionRequest {
            kind: SessionKind::Incremental,
            session_id: 4,
            epoch: 1,
            partitions: vec![],
            forgotten: vec![],
        };
        tracker.on_stale_transport_error(broker, &old_req);
        assert_eq!(tracker.session_id_for(broker), Some(5));

        // Same session: abort.
        tracker.on_stale_transport_error(broker, &req2);
        assert_eq!(tracker.active_sessions(), 0);
    }
}
