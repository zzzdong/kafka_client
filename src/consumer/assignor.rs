//! Consumer group partition assignment (Range / RoundRobin / Sticky).
//!
//! The group leader receives every member's standard
//! `ConsumerProtocolSubscription` metadata in the JoinGroup response and
//! computes one assignment per member. This module is the pure assignment
//! core; [`super::util::compute_all_assignments`] resolves topic partition
//! counts from cluster metadata and encodes the result for SyncGroup.
//!
//! # Heterogeneous subscriptions (M5)
//!
//! Each member's subscription `topics` is decoded and honored: the topics to
//! assign are the union of every member's topics (plus the leader's own
//! subscription), and every topic is assigned only within the set of members
//! that subscribe to it. An owned partition reported in `owned_partitions` is
//! only honored for a member that still subscribes to that topic; ownership of
//! a topic the member no longer subscribes to is dropped and the partition is
//! assigned to the remaining subscribers.
//!
//! # Sticky ownership conflicts (L1)
//!
//! When several members report the same partition in `owned_partitions`, the
//! claim with the higher `generation_id` wins (matching the Java sticky
//! assignor's generation rule). Claims with the same generation resolve
//! deterministically in favour of the first claimant in broker-reported member
//! order; unlike the Java assignor, which keeps the later claimant and logs the
//! earlier claim as invalidated, this guarantees every partition is assigned
//! exactly once and never dropped.

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::consumer::config::PartitionAssignmentStrategy;
use crate::consumer::util::decode_subscription;
use crate::protocol::JoinGroupResponse;

/// Java's `NO_GENERATION`: sent in `ConsumerProtocolSubscription.generation_id`
/// by a member that has no assignment generation yet (first join / after a
/// membership reset).
pub(crate) const NO_GENERATION: i32 = -1;

/// One member's decoded `ConsumerProtocolSubscription`, used for assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemberSubscription {
    pub(crate) member_id: String,
    /// Canonically sorted, deduplicated topics the member subscribes to.
    pub(crate) topics: Vec<String>,
    /// Canonically sorted `(topic, partition)` pairs the member reports in
    /// `owned_partitions` (its previous assignment, or empty).
    pub(crate) owned_partitions: Vec<(String, i32)>,
    /// Generation that produced `owned_partitions` (`-1` = none / unknown).
    pub(crate) generation_id: i32,
}

/// Decode one member's standard subscription metadata.
///
/// Returns `None` for malformed/absent metadata (instead of failing the whole
/// rebalance); the caller falls back to the leader's subscription for such a
/// member so its partitions are still covered.
pub(crate) fn parse_member_subscription(
    member_id: &str,
    metadata: &[u8],
) -> Option<MemberSubscription> {
    let subscription = match decode_subscription(metadata) {
        Ok(subscription) => subscription,
        Err(e) => {
            tracing::debug!(
                "ignoring malformed consumer subscription metadata for member '{member_id}': {e}"
            );
            return None;
        }
    };

    let mut topics = subscription.topics;
    topics.sort();
    topics.dedup();

    let mut owned_partitions: Vec<(String, i32)> = subscription
        .owned_partitions
        .into_iter()
        .flat_map(|tp| {
            tp.partitions
                .into_iter()
                .map(move |partition| (tp.topic.clone(), partition))
        })
        .collect();
    owned_partitions.sort();
    owned_partitions.dedup();

    Some(MemberSubscription {
        member_id: member_id.to_string(),
        topics,
        owned_partitions,
        generation_id: subscription.generation_id,
    })
}

/// Decode every member of a JoinGroup response for the leader's assignment.
///
/// The leader's own subscription list (`leader_topics`) is unioned into the
/// leading member's topics: the leader's local subscription is authoritative
/// for itself even if its encoded metadata is stale. A member whose metadata
/// cannot be decoded falls back to `leader_topics` (the pre-heterogeneous
/// all-members-share-the-leader's-topics behavior) so its partitions are not
/// silently dropped.
pub(crate) fn parse_members(
    join_response: &JoinGroupResponse,
    leader_topics: &[String],
) -> Vec<MemberSubscription> {
    let mut leader_topics_sorted = leader_topics.to_vec();
    leader_topics_sorted.sort();
    leader_topics_sorted.dedup();

    join_response
        .members
        .iter()
        .map(|member| {
            let mut subscription = parse_member_subscription(&member.member_id, &member.metadata)
                .unwrap_or_else(|| MemberSubscription {
                    member_id: member.member_id.clone(),
                    topics: leader_topics_sorted.clone(),
                    owned_partitions: Vec::new(),
                    generation_id: NO_GENERATION,
                });
            if member.member_id == join_response.leader {
                for topic in &leader_topics_sorted {
                    if !subscription.topics.contains(topic) {
                        subscription.topics.push(topic.clone());
                    }
                }
                subscription.topics.sort();
                subscription.topics.dedup();
            }
            subscription
        })
        .collect()
}

/// Compute the assignment for every member.
///
/// `leader_topics` is the leader's local subscription; `members` are decoded
/// in broker-reported order; `partitions_by_topic` maps every topic in the
/// union to its partition indexes (missing topics are treated as having no
/// partitions). The returned map has one entry per member and each member's
/// `(topic, partition)` list is sorted by `(topic, partition)`.
pub(crate) fn assign(
    leader_topics: &[String],
    members: &[MemberSubscription],
    partitions_by_topic: &HashMap<String, Vec<i32>>,
    strategy: PartitionAssignmentStrategy,
) -> HashMap<String, Vec<(String, i32)>> {
    let mut assignment: HashMap<String, Vec<(String, i32)>> = members
        .iter()
        .map(|m| (m.member_id.clone(), Vec::new()))
        .collect();
    if members.is_empty() {
        return assignment;
    }

    // Union of all topics: every member's subscription plus the leader's own
    // subscription (deduplicated and sorted for deterministic behavior).
    let mut all_topics: BTreeSet<String> = leader_topics.iter().cloned().collect();
    for member in members {
        all_topics.extend(member.topics.iter().cloned());
    }

    // Topic -> subscriber member indexes, in broker-reported member order.
    let mut subscribers: HashMap<String, Vec<usize>> = HashMap::new();
    for (index, member) in members.iter().enumerate() {
        for topic in &member.topics {
            subscribers.entry(topic.clone()).or_default().push(index);
        }
    }

    // Partitions per topic in canonical order; a topic without a subscriber is
    // skipped (both here and in the assignment loops).
    let topic_partitions: Vec<(String, Vec<i32>)> = all_topics
        .iter()
        .filter(|topic| subscribers.get(*topic).is_some_and(|subs| !subs.is_empty()))
        .map(|topic| {
            let mut partitions = partitions_by_topic.get(topic).cloned().unwrap_or_default();
            partitions.sort_unstable();
            partitions.dedup();
            (topic.clone(), partitions)
        })
        .collect();

    match strategy {
        PartitionAssignmentStrategy::Range => {
            for (topic, partitions) in &topic_partitions {
                let Some(subs) = subscribers.get(topic) else {
                    continue;
                };
                let n = subs.len();
                let per = partitions.len() / n;
                let rem = partitions.len() % n;
                let mut index = 0;
                for (i, &member_index) in subs.iter().enumerate() {
                    let count = per + usize::from(i < rem);
                    if count == 0 {
                        continue;
                    }
                    let member_id = &members[member_index].member_id;
                    assignment
                        .get_mut(member_id)
                        .expect("member id initialized above")
                        .extend(
                            partitions[index..index + count]
                                .iter()
                                .map(|&p| (topic.clone(), p)),
                        );
                    index += count;
                }
            }
        }
        PartitionAssignmentStrategy::RoundRobin => {
            // A single circular cursor runs over all members across the sorted
            // topic-partitions; a partition is handed to the next member that
            // subscribes to its topic (Java RoundRobinAssignor semantics). For
            // a homogeneous single-topic group this is the historical mapping;
            // for multiple topics it keeps the load balanced instead of
            // restarting the cycle at member 0 for every topic.
            let mut cursor = 0usize;
            for (topic, partitions) in &topic_partitions {
                let Some(subs) = subscribers.get(topic) else {
                    continue;
                };
                for &partition in partitions {
                    let mut assigned = None;
                    for _ in 0..members.len() {
                        let candidate = cursor % members.len();
                        cursor = (cursor + 1) % members.len();
                        if subs.contains(&candidate) {
                            assigned = Some(candidate);
                            break;
                        }
                    }
                    if let Some(member_index) = assigned {
                        let member_id = &members[member_index].member_id;
                        assignment
                            .get_mut(member_id)
                            .expect("member id initialized above")
                            .push((topic.clone(), partition));
                    }
                }
            }
        }
        PartitionAssignmentStrategy::Sticky => {
            let mut all_partitions: Vec<(String, i32)> = Vec::new();
            for (topic, partitions) in &topic_partitions {
                for &partition in partitions {
                    all_partitions.push((topic.clone(), partition));
                }
            }
            assignment = sticky_assign(members, &all_partitions, &subscribers);
        }
    }

    // Canonical order makes the encoded assignment deterministic.
    for parts in assignment.values_mut() {
        parts.sort();
        parts.dedup();
    }
    assignment
}

/// Sticky assignment with heterogeneous subscriptions and generation-aware
/// ownership conflict resolution.
///
/// 1. Seed ownership from each member's `owned_partitions` (only partitions
///    that exist and topics the member still subscribes to). Conflicting
///    claims are resolved by highest `generation_id`; equal generations keep
///    the first claimant in broker member order.
/// 2. Assign unowned partitions to the least-loaded subscriber of their topic.
/// 3. Move partitions from overloaded members to eligible underloaded
///    subscribers while such a move strictly reduces the load difference
///    (sticky: seed first, then balance).
fn sticky_assign(
    members: &[MemberSubscription],
    all_partitions: &[(String, i32)],
    subscribers: &HashMap<String, Vec<usize>>,
) -> HashMap<String, Vec<(String, i32)>> {
    let mut assignment: Vec<Vec<(String, i32)>> = vec![Vec::new(); members.len()];
    let mut owner: HashMap<(String, i32), usize> = HashMap::new();
    let all_partitions_set: HashSet<&(String, i32)> = all_partitions.iter().collect();

    // 1. Seed from previous ownership.
    for (member_index, member) in members.iter().enumerate() {
        let subscribed: HashSet<&str> = member.topics.iter().map(String::as_str).collect();
        for partition in &member.owned_partitions {
            // Ignore partitions that no longer exist (topic deleted or
            // partition count shrunk) and ownership of topics the member no
            // longer subscribes to (M5).
            if !all_partitions_set.contains(partition) || !subscribed.contains(partition.0.as_str())
            {
                continue;
            }
            match owner.get(partition) {
                None => {
                    owner.insert(partition.clone(), member_index);
                }
                Some(&current_owner) => {
                    let current_generation = members[current_owner].generation_id;
                    // Higher generation wins (L1); equal generation keeps the
                    // first claimant in broker member order; lower ignores.
                    if member.generation_id > current_generation {
                        owner.insert(partition.clone(), member_index);
                    }
                }
            }
        }
    }
    // Materialise seeded ownership in canonical partition order.
    for partition in all_partitions {
        if let Some(&member_index) = owner.get(partition) {
            assignment[member_index].push(partition.clone());
        }
    }

    // 2. Unowned partitions go to the least-loaded subscriber of their topic
    //    (ties: earliest member in broker order).
    for partition in all_partitions {
        if owner.contains_key(partition) {
            continue;
        }
        let Some(subs) = subscribers.get(&partition.0) else {
            continue;
        };
        if subs.is_empty() {
            continue;
        }
        let Some(&recipient) = subs
            .iter()
            .min_by_key(|&&index| (assignment[index].len(), index))
        else {
            continue;
        };
        assignment[recipient].push(partition.clone());
        owner.insert(partition.clone(), recipient);
    }

    // 3. Balance until no legal move reduces the load difference by at least
    //    one partition. Only subscribers of the partition's topic are eligible
    //    recipients. Each move strictly reduces the sum of squared loads, so
    //    the loop terminates.
    loop {
        // (score, owner, partition index in owner's list, recipient)
        let mut best: Option<(usize, usize, usize, usize)> = None;
        for owner_index in 0..members.len() {
            let owner_load = assignment[owner_index].len();
            // Reverse order considers the most recently acquired partitions
            // first while preserving deterministic tie-breaking.
            for partition_index in (0..assignment[owner_index].len()).rev() {
                let topic = &assignment[owner_index][partition_index].0;
                let Some(subs) = subscribers.get(topic) else {
                    continue;
                };
                for &recipient in subs {
                    if recipient == owner_index {
                        continue;
                    }
                    let recipient_load = assignment[recipient].len();
                    if owner_load <= recipient_load + 1 {
                        continue;
                    }
                    let score = owner_load - recipient_load;
                    if best.is_none_or(|(best_score, ..)| score > best_score) {
                        best = Some((score, owner_index, partition_index, recipient));
                    }
                }
            }
        }
        let Some((_, owner_index, partition_index, recipient)) = best else {
            break;
        };
        let partition = assignment[owner_index].remove(partition_index);
        assignment[recipient].push(partition);
    }

    members
        .iter()
        .enumerate()
        .map(|(index, member)| {
            (
                member.member_id.clone(),
                std::mem::take(&mut assignment[index]),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::util::build_protocol_metadata;
    use crate::protocol::api::join_group_response::JoinGroupResponseMember;
    use bytes::Bytes;

    fn member(
        id: &str,
        topics: &[&str],
        owned: &[(&str, i32)],
        generation_id: i32,
    ) -> MemberSubscription {
        let mut topics: Vec<String> = topics.iter().map(|t| t.to_string()).collect();
        topics.sort();
        topics.dedup();
        let mut owned_partitions: Vec<(String, i32)> = owned
            .iter()
            .map(|(topic, partition)| (topic.to_string(), *partition))
            .collect();
        owned_partitions.sort();
        owned_partitions.dedup();
        MemberSubscription {
            member_id: id.to_string(),
            topics,
            owned_partitions,
            generation_id,
        }
    }

    fn partitions(entries: &[(&str, &[i32])]) -> HashMap<String, Vec<i32>> {
        entries
            .iter()
            .map(|(topic, ps)| (topic.to_string(), ps.to_vec()))
            .collect()
    }

    fn sorted(
        assignment: &HashMap<String, Vec<(String, i32)>>,
        member_id: &str,
    ) -> Vec<(String, i32)> {
        let mut parts = assignment
            .get(member_id)
            .cloned()
            .unwrap_or_else(|| panic!("missing assignment for {member_id}"));
        parts.sort();
        parts
    }

    fn tp(topic: &str, partition: i32) -> (String, i32) {
        (topic.to_string(), partition)
    }

    /// Assert that every partition of every topic is assigned exactly once and
    /// only to members subscribed to that topic.
    fn assert_valid_heterogeneous(
        members: &[MemberSubscription],
        assignment: &HashMap<String, Vec<(String, i32)>>,
        expected: &[(&str, &[i32])],
    ) {
        let mut seen: Vec<(String, i32)> = Vec::new();
        for (member_id, parts) in assignment {
            let subscription = members
                .iter()
                .find(|m| &m.member_id == member_id)
                .expect("assignment for unknown member");
            for (topic, partition) in parts {
                assert!(
                    subscription.topics.contains(topic),
                    "member {member_id} was assigned {topic}:{partition} but does not subscribe to {topic}"
                );
                seen.push((topic.clone(), *partition));
            }
        }
        seen.sort();
        let mut expected_all: Vec<(String, i32)> = expected
            .iter()
            .flat_map(|(topic, ps)| ps.iter().map(move |p| tp(topic, *p)))
            .collect();
        expected_all.sort();
        assert_eq!(
            seen, expected_all,
            "every partition must be assigned exactly once"
        );
    }

    // ------------------------------------------------------------------
    // Homogeneous sticky behavior (preserved from the pre-assignor module)
    // ------------------------------------------------------------------

    #[test]
    fn sticky_assigns_unowned_partitions_evenly() {
        let members = vec![
            member("a", &["t"], &[], NO_GENERATION),
            member("b", &["t"], &[], NO_GENERATION),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2, 3, 4])]),
            PartitionAssignmentStrategy::Sticky,
        );
        let total: usize = assignment.values().map(Vec::len).sum();
        assert_eq!(total, 5);
        let mut counts: Vec<usize> = assignment.values().map(Vec::len).collect();
        counts.sort();
        assert_eq!(counts, vec![2, 3], "balanced within one partition");
    }

    #[test]
    fn sticky_keeps_previous_assignment_when_balanced() {
        let members = vec![
            member("a", &["t"], &[("t", 0), ("t", 1)], 5),
            member("b", &["t"], &[("t", 2), ("t", 3), ("t", 4)], 5),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2, 3, 4])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(sorted(&assignment, "a"), vec![tp("t", 0), tp("t", 1)]);
        assert_eq!(
            sorted(&assignment, "b"),
            vec![tp("t", 2), tp("t", 3), tp("t", 4)]
        );
    }

    #[test]
    fn sticky_moves_only_surplus_partitions() {
        let members = vec![
            member("a", &["t"], &[("t", 0), ("t", 1), ("t", 2)], 5),
            member("b", &["t"], &[], 5),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(assignment["a"].len(), 2, "a keeps two partitions");
        assert_eq!(assignment["b"].len(), 1, "b gets one partition");
    }

    #[test]
    fn previous_assignment_drops_departed_members_and_missing_partitions() {
        let members = vec![member("a", &["t"], &[("t", 0), ("gone-topic", 99)], 5)];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(sorted(&assignment, "a"), vec![tp("t", 0), tp("t", 1)]);
    }

    #[test]
    fn sticky_conflicting_ownership_claims_never_duplicate_or_drop_partitions() {
        let members = vec![
            member("a", &["t"], &[("t", 0), ("t", 1)], 5),
            member("b", &["t"], &[("t", 0), ("t", 2)], 5),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2, 3])]),
            PartitionAssignmentStrategy::Sticky,
        );
        // Same generation: the first claimant (broker member order) keeps the
        // contested partition; every partition is still assigned exactly once.
        assert_eq!(sorted(&assignment, "a"), vec![tp("t", 0), tp("t", 1)]);
        assert_eq!(sorted(&assignment, "b"), vec![tp("t", 2), tp("t", 3)]);
    }

    // ------------------------------------------------------------------
    // L1: generation-based ownership conflict resolution
    // ------------------------------------------------------------------

    #[test]
    fn sticky_higher_generation_wins_conflicting_ownership() {
        // `old` is processed first and claims t:0 from generation 3; `new`
        // claims the same partition from generation 4 and must win it.
        let members = vec![
            member("old", &["t"], &[("t", 0), ("t", 1)], 3),
            member("new", &["t"], &[("t", 0), ("t", 2)], 4),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(sorted(&assignment, "old"), vec![tp("t", 1)]);
        assert_eq!(sorted(&assignment, "new"), vec![tp("t", 0), tp("t", 2)]);
    }

    #[test]
    fn sticky_lower_generation_does_not_steal_from_higher_generation() {
        // Reverse broker order: the higher-generation member comes first; the
        // lower-generation later claimant must not take the partition.
        let members = vec![
            member("new", &["t"], &[("t", 0), ("t", 1)], 7),
            member("old", &["t"], &[("t", 0), ("t", 2)], 2),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(sorted(&assignment, "new"), vec![tp("t", 0), tp("t", 1)]);
        assert_eq!(sorted(&assignment, "old"), vec![tp("t", 2)]);
    }

    #[test]
    fn sticky_no_generation_is_the_lowest_claim() {
        // A reset member reports generation -1 (NO_GENERATION); its owned
        // partitions are only a hint and lose to any member with a real
        // generation claiming the same partition.
        let members = vec![
            member("reset", &["t"], &[("t", 0)], NO_GENERATION),
            member("established", &["t"], &[("t", 0), ("t", 1)], 1),
        ];
        let assignment = assign(
            &["t".to_string()],
            &members,
            &partitions(&[("t", &[0, 1, 2])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(
            sorted(&assignment, "established"),
            vec![tp("t", 0), tp("t", 1)]
        );
        assert_eq!(
            sorted(&assignment, "reset"),
            vec![tp("t", 2)],
            "the reset member's stale claim is dropped and it gets the unowned partition"
        );
    }

    #[test]
    fn sticky_mixed_generations_are_byte_identical_for_rust_and_java_metadata() {
        // Our own v2 metadata and a Java Kafka 4.4 v3 golden subscription are
        // both decoded through the same path: Rust owns t1:[0], Java owns
        // t1:[1], generation 5 vs 3.
        let rust_metadata = build_protocol_metadata(
            &["t1".to_string()],
            &HashMap::from([("t1".to_string(), vec![0])]),
            5,
        )
        .unwrap();
        let java_metadata = Bytes::from(
            hex::decode(
                "00030000000100027431ffffffff000000010002743100000001000000010000000300067261636b2d31",
            )
            .expect("valid golden hex"),
        );
        let join_response = JoinGroupResponse {
            leader: "rust".to_string(),
            members: vec![
                JoinGroupResponseMember {
                    member_id: "rust".to_string(),
                    group_instance_id: None,
                    metadata: rust_metadata,
                },
                JoinGroupResponseMember {
                    member_id: "java".to_string(),
                    group_instance_id: None,
                    metadata: java_metadata,
                },
            ],
            ..Default::default()
        };
        let members = parse_members(&join_response, &["t1".to_string()]);
        let assignment = assign(
            &["t1".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2, 3])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(assignment["rust"].len(), 2);
        assert_eq!(assignment["java"].len(), 2);
        assert!(assignment["rust"].contains(&tp("t1", 0)));
        assert!(assignment["java"].contains(&tp("t1", 1)));
    }

    #[test]
    fn sticky_preserves_java_v2_owned_partitions_across_two_topics() {
        // Java member metadata (golden sub_v2): topics [t1, t2], owned
        // t1:[0, 2], generation 7.
        let java_metadata = Bytes::from(
            hex::decode(
                "0002000000020002743100027432ffffffff000000010002743100000002000000000000000200000007",
            )
            .expect("valid golden hex"),
        );
        let join_response = JoinGroupResponse {
            leader: "java".to_string(),
            members: vec![JoinGroupResponseMember {
                member_id: "java".to_string(),
                group_instance_id: None,
                metadata: java_metadata,
            }],
            ..Default::default()
        };
        let members = parse_members(&join_response, &["t1".to_string(), "t2".to_string()]);
        assert_eq!(members[0].topics, vec!["t1".to_string(), "t2".to_string()]);
        assert_eq!(members[0].owned_partitions, vec![tp("t1", 0), tp("t1", 2)]);
        assert_eq!(members[0].generation_id, 7);
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(assignment["java"].len(), 6);
        assert!(assignment["java"].contains(&tp("t1", 0)));
        assert!(assignment["java"].contains(&tp("t1", 2)));
    }

    // ------------------------------------------------------------------
    // M5: heterogeneous subscriptions
    // ------------------------------------------------------------------

    #[test]
    fn heterogeneous_range_assigns_only_to_subscribers() {
        let members = vec![
            member("a", &["t1"], &[], NO_GENERATION),
            member("b", &["t2"], &[], NO_GENERATION),
            member("c", &["t1", "t2"], &[], NO_GENERATION),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])]),
            PartitionAssignmentStrategy::Range,
        );
        assert_eq!(sorted(&assignment, "a"), vec![tp("t1", 0), tp("t1", 1)]);
        assert_eq!(
            sorted(&assignment, "c"),
            vec![tp("t1", 2), tp("t1", 3), tp("t2", 2), tp("t2", 3)]
        );
        assert_eq!(sorted(&assignment, "b"), vec![tp("t2", 0), tp("t2", 1)]);
        assert_valid_heterogeneous(
            &members,
            &assignment,
            &[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])],
        );
    }

    #[test]
    fn heterogeneous_round_robin_assigns_only_to_subscribers() {
        let members = vec![
            member("a", &["t1"], &[], NO_GENERATION),
            member("b", &["t2"], &[], NO_GENERATION),
            member("c", &["t1", "t2"], &[], NO_GENERATION),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])]),
            PartitionAssignmentStrategy::RoundRobin,
        );
        // t1 is shared by a and c; t2 by b and c. The global cursor hands t1:0
        // to a (cursor 0), t1:1 to c (skip b), t1:2 to a, t1:3 to c; then t2:0
        // to c? No: cursor is back at 0 -> a does not subscribe to t2, so b
        // gets t2:0, c gets t2:1, b t2:2, c t2:3.
        assert_eq!(sorted(&assignment, "a"), vec![tp("t1", 0), tp("t1", 2)]);
        assert_eq!(sorted(&assignment, "b"), vec![tp("t2", 0), tp("t2", 2)]);
        assert_eq!(
            sorted(&assignment, "c"),
            vec![tp("t1", 1), tp("t1", 3), tp("t2", 1), tp("t2", 3)]
        );
        assert_valid_heterogeneous(
            &members,
            &assignment,
            &[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])],
        );
    }

    #[test]
    fn homogeneous_round_robin_is_balanced_across_topics() {
        // Single circular cursor across all topic-partitions: previously the
        // cycle restarted at member 0 for every topic (4/2 split for 3+3
        // partitions); now the load is balanced (3/3).
        let members = vec![
            member("a", &["t1", "t2"], &[], NO_GENERATION),
            member("b", &["t1", "t2"], &[], NO_GENERATION),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2]), ("t2", &[0, 1, 2])]),
            PartitionAssignmentStrategy::RoundRobin,
        );
        assert_eq!(
            sorted(&assignment, "a"),
            vec![tp("t1", 0), tp("t1", 2), tp("t2", 1)]
        );
        assert_eq!(
            sorted(&assignment, "b"),
            vec![tp("t1", 1), tp("t2", 0), tp("t2", 2)]
        );
    }

    #[test]
    fn heterogeneous_sticky_covers_all_topics_without_misassignment() {
        let members = vec![
            member("a", &["t1"], &[], NO_GENERATION),
            member("b", &["t2"], &[], NO_GENERATION),
            member("c", &["t1", "t2"], &[], NO_GENERATION),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_valid_heterogeneous(
            &members,
            &assignment,
            &[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])],
        );
        // Balance is measured over eligible members only: c can receive both
        // topics while a only t1 and b only t2.
        let total_a_b: usize = assignment["a"].len() + assignment["b"].len();
        assert!(
            assignment["c"].len() <= total_a_b + 1,
            "c should not be overloaded relative to the single-topic members: {assignment:?}"
        );
    }

    #[test]
    fn heterogeneous_sticky_preserves_owned_partitions_still_subscribed() {
        let members = vec![
            member("a", &["t1"], &[("t1", 0)], 5),
            member("b", &["t1", "t2"], &[("t1", 2), ("t2", 0)], 5),
            member("c", &["t2"], &[("t2", 2)], 5),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_valid_heterogeneous(
            &members,
            &assignment,
            &[("t1", &[0, 1, 2, 3]), ("t2", &[0, 1, 2, 3])],
        );
        assert!(sorted(&assignment, "a").contains(&tp("t1", 0)));
        assert!(sorted(&assignment, "b").contains(&tp("t1", 2)));
        assert!(sorted(&assignment, "b").contains(&tp("t2", 0)));
        assert!(sorted(&assignment, "c").contains(&tp("t2", 2)));
    }

    #[test]
    fn sticky_drops_owned_partitions_of_topics_no_longer_subscribed() {
        // a used to own t2:0 but now only subscribes to t1; b still subscribes
        // to both and owns t2:1. a's stale t2 claim must be dropped and t2:0
        // must go to b (the only remaining t2 subscriber).
        let members = vec![
            member("a", &["t1"], &[("t1", 0), ("t2", 0)], 5),
            member("b", &["t1", "t2"], &[("t2", 1)], 5),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1]), ("t2", &[0, 1])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(sorted(&assignment, "a"), vec![tp("t1", 0), tp("t1", 1)]);
        assert_eq!(sorted(&assignment, "b"), vec![tp("t2", 0), tp("t2", 1)]);
        assert_valid_heterogeneous(&members, &assignment, &[("t1", &[0, 1]), ("t2", &[0, 1])]);
    }

    #[test]
    fn heterogeneous_member_exit_reassigns_its_partitions_only_to_subscribers() {
        // Before: a (t1) owned t1:0; b (t1,t2) owned t1:1 + t2:0; c (t2) owned
        // t2:1. After b leaves, a must keep t1:0 and gain t1:1; c keeps t2:0
        // and t2:1.
        let members = vec![
            member("a", &["t1"], &[("t1", 0)], 6),
            member("c", &["t2"], &[("t2", 1)], 6),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1]), ("t2", &[0, 1])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_eq!(sorted(&assignment, "a"), vec![tp("t1", 0), tp("t1", 1)]);
        assert_eq!(sorted(&assignment, "c"), vec![tp("t2", 0), tp("t2", 1)]);
        assert_valid_heterogeneous(&members, &assignment, &[("t1", &[0, 1]), ("t2", &[0, 1])]);
    }

    #[test]
    fn heterogeneous_partial_overlap_splits_shared_topic_and_keeps_exclusive_one() {
        // a subscribes [t1]; b subscribes [t1, t2]; t1 has 3 partitions, t2
        // has 2. t1 is split 2/1 between a and b; t2 goes entirely to b.
        let members = vec![
            member("a", &["t1"], &[("t1", 0)], 4),
            member("b", &["t1", "t2"], &[("t1", 1), ("t2", 0)], 4),
        ];
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1, 2]), ("t2", &[0, 1])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_valid_heterogeneous(
            &members,
            &assignment,
            &[("t1", &[0, 1, 2]), ("t2", &[0, 1])],
        );
        assert_eq!(sorted(&assignment, "a"), vec![tp("t1", 0), tp("t1", 2)]);
        assert_eq!(
            sorted(&assignment, "b"),
            vec![tp("t1", 1), tp("t2", 0), tp("t2", 1)]
        );
    }

    #[test]
    fn no_subscriber_topic_is_skipped() {
        let members = vec![
            member("a", &["t1"], &[], NO_GENERATION),
            member("b", &["t1"], &[], NO_GENERATION),
        ];
        // t2 is in the leader's list / metadata but nobody subscribes to it.
        let assignment = assign(
            &["t1".to_string(), "t2".to_string()],
            &members,
            &partitions(&[("t1", &[0, 1]), ("t2", &[0, 1])]),
            PartitionAssignmentStrategy::Sticky,
        );
        assert_valid_heterogeneous(&members, &assignment, &[("t1", &[0, 1])]);
        assert!(assignment["a"].iter().all(|(topic, _)| topic == "t1"));
        assert!(assignment["b"].iter().all(|(topic, _)| topic == "t1"));
    }

    // ------------------------------------------------------------------
    // Member metadata parsing
    // ------------------------------------------------------------------

    #[test]
    fn parse_members_reads_topics_owned_and_generation_from_standard_metadata() {
        let metadata = build_protocol_metadata(
            &["t2".to_string(), "t1".to_string()],
            &HashMap::from([("t1".to_string(), vec![2, 0]), ("t2".to_string(), vec![1])]),
            9,
        )
        .unwrap();
        let join_response = JoinGroupResponse {
            leader: "m1".to_string(),
            members: vec![JoinGroupResponseMember {
                member_id: "m1".to_string(),
                group_instance_id: None,
                metadata,
            }],
            ..Default::default()
        };
        let members = parse_members(&join_response, &["t1".to_string(), "t2".to_string()]);
        assert_eq!(members.len(), 1);
        let parsed = &members[0];
        assert_eq!(parsed.member_id, "m1");
        assert_eq!(parsed.topics, vec!["t1".to_string(), "t2".to_string()]);
        assert_eq!(
            parsed.owned_partitions,
            vec![tp("t1", 0), tp("t1", 2), tp("t2", 1)]
        );
        assert_eq!(parsed.generation_id, 9);
    }

    #[test]
    fn parse_members_unions_leader_topics_and_falls_back_for_malformed_metadata() {
        let leader_metadata =
            build_protocol_metadata(&["t1".to_string()], &HashMap::new(), NO_GENERATION).unwrap();
        let join_response = JoinGroupResponse {
            leader: "leader".to_string(),
            members: vec![
                JoinGroupResponseMember {
                    member_id: "leader".to_string(),
                    group_instance_id: None,
                    metadata: leader_metadata,
                },
                JoinGroupResponseMember {
                    member_id: "malformed".to_string(),
                    group_instance_id: None,
                    metadata: Bytes::from_static(b"\x00\x02\xff"),
                },
            ],
            ..Default::default()
        };
        let leader_topics = vec!["t1".to_string(), "t2".to_string()];
        let members = parse_members(&join_response, &leader_topics);
        assert_eq!(members.len(), 2);
        // The leader's local subscription is authoritative and unioned in.
        assert_eq!(members[0].topics, vec!["t1".to_string(), "t2".to_string()]);
        // Malformed metadata falls back to the leader's topics rather than
        // dropping the member out of the assignment.
        assert_eq!(members[1].topics, leader_topics);
        assert!(members[1].owned_partitions.is_empty());
        assert_eq!(members[1].generation_id, NO_GENERATION);
    }
}
