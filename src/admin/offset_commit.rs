//! Consumer-group offset commits: `commit_offsets` and
//! `reset_group_offsets`, topic-ID resolution and response mapping.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use super::AdminClient;
use super::types::{OffsetCommitResult, OffsetCommitSpec};
use crate::error::{KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR};
use crate::protocol::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use crate::protocol::{OffsetCommitRequest, OffsetCommitResponse};

impl AdminClient {
    /// Commit offsets for a consumer group.
    ///
    /// This is a low-level administrative operation; for normal consumers,
    /// use [`Consumer::offsets()`](crate::Consumer::offsets) instead.
    ///
    /// Offsets are sent to the group's coordinator with generation `-1` (a
    /// "simple" commit that does not fence group members). Per-partition
    /// broker outcomes are returned in the `Ok` vector; `Err` means the
    /// request could not be routed to the coordinator or failed at the
    /// transport level. A non-`NONE` [`OffsetCommitResult::error_code`] means
    /// that partition's commit was rejected; other partitions may still have
    /// succeeded.
    ///
    /// OffsetCommit v10+ addresses topics by ID only. Topics whose ID cannot
    /// be resolved from the metadata cache (after one refresh) are **not**
    /// sent with a nil UUID: their partitions are reported locally with
    /// `error_code = UNKNOWN_TOPIC_ID`, the requested topic name preserved,
    /// and no broker request is issued for them. Results are sorted by
    /// (topic, partition); a partition omitted from the broker response is
    /// reported as `UNKNOWN_SERVER_ERROR`.
    ///
    /// Offset commits are value-idempotent (committing the same offset twice
    /// is a no-op), so when the broker reports `UNKNOWN_TOPIC_ID` (typically
    /// because a just-created topic is not in the metadata cache yet) the
    /// request is retried after refreshing metadata. Every retry re-sends the
    /// same offsets, so a commit is never applied twice with different values.
    /// Each attempt itself is sent exactly once (no transport replay).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let results = admin.commit_offsets("my-group", &[
    ///     OffsetCommitSpec { topic: "orders".into(), partition: 0, offset: 42, metadata: None },
    /// ]).await?;
    /// for r in &results {
    ///     if !r.error_code.is_ok() {
    ///         eprintln!("commit failed for {:?}:{}: {}", r.topic, r.partition, r.error_code);
    ///     }
    /// }
    /// ```
    pub async fn commit_offsets(
        &self,
        group_id: &str,
        offsets: &[OffsetCommitSpec],
    ) -> Result<Vec<OffsetCommitResult>> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }

        // Group offsets by topic; BTreeMap keeps request/result order stable.
        let mut topics: BTreeMap<String, Vec<OffsetCommitRequestPartition>> = BTreeMap::new();
        for spec in offsets {
            topics
                .entry(spec.topic.clone())
                .or_default()
                .push(OffsetCommitRequestPartition {
                    partition_index: spec.partition,
                    committed_offset: spec.offset,
                    committed_leader_epoch: -1,
                    committed_metadata: spec.metadata.clone(),
                });
        }

        const MAX_ATTEMPTS: u32 = 3;
        let mut last_results = Vec::new();
        for attempt in 1..=MAX_ATTEMPTS {
            let ids = self
                .resolve_topic_ids(topics.keys().map(String::as_str))
                .await?;
            // Unresolved topics are reported locally; only topics with a real
            // ID are sent to the broker.
            let (request_topics, name_by_id, local_results) =
                build_offset_commit_request(&topics, &ids);
            let mut results = Vec::new();
            let mut broker_unknown_topic = false;

            if !request_topics.is_empty() {
                let request = OffsetCommitRequest {
                    group_id: group_id.to_string(),
                    generation_id_or_member_epoch: -1,
                    member_id: String::new(),
                    group_instance_id: None,
                    retention_time_ms: -1,
                    topics: request_topics,
                };
                let coord = self.find_group_coordinator(group_id).await?;
                let response: OffsetCommitResponse =
                    self.send_mutation_once(coord, &request).await?;
                results.extend(map_offset_commit_response(&response, &name_by_id));
                broker_unknown_topic = results
                    .iter()
                    .any(|r| r.error_code == KafkaErrorCode::UNKNOWN_TOPIC_ID);
            }
            results.extend(local_results);
            last_results = results;

            // Only a broker-reported UNKNOWN_TOPIC_ID on a topic we resolved
            // triggers a retry (e.g. the cached topic ID was stale). Topics
            // reported locally are already final.
            if broker_unknown_topic && attempt < MAX_ATTEMPTS {
                // Refresh so the next attempt can carry a valid topic ID. A
                // refresh failure is propagated: without metadata the retry
                // cannot succeed and the caller must know the commit is
                // incomplete.
                self.cluster.refresh_metadata().await?;
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            break;
        }
        ensure_offset_commit_results(&topics, &mut last_results);
        Ok(last_results)
    }

    /// Resolve topic IDs for `names` from the metadata cache.
    ///
    /// Names missing from the cache trigger one metadata refresh. Names that
    /// are still unknown are omitted from the returned map (they are not an
    /// error here; callers surface them as per-partition broker errors).
    async fn resolve_topic_ids<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
    ) -> Result<HashMap<String, uuid::Uuid>> {
        let mut ids = HashMap::new();
        let mut missing = Vec::new();
        for name in names {
            match self.cluster.metadata().get_topic(name).await {
                Some(topic) if !topic.topic_id.is_nil() => {
                    ids.insert(name.to_string(), topic.topic_id);
                }
                _ => missing.push(name.to_string()),
            }
        }
        if !missing.is_empty() {
            self.cluster.refresh_metadata().await?;
            for name in missing {
                if let Some(topic) = self.cluster.metadata().get_topic(&name).await
                    && !topic.topic_id.is_nil()
                {
                    ids.insert(name, topic.topic_id);
                }
            }
        }
        Ok(ids)
    }

    /// Reset a consumer group's committed offsets (simple commit with
    /// generation `-1`). Pass concrete offsets for "earliest"/"latest"
    /// semantics.
    ///
    /// This is a thin wrapper over [`AdminClient::commit_offsets`] and returns
    /// the same per-partition [`OffsetCommitResult`]s; `Err` has the same
    /// meaning as for `commit_offsets`.
    pub async fn reset_group_offsets(
        &self,
        group_id: &str,
        offsets: &[(String, i32, i64)],
    ) -> Result<Vec<OffsetCommitResult>> {
        let specs: Vec<OffsetCommitSpec> = offsets
            .iter()
            .map(|(topic, partition, offset)| OffsetCommitSpec {
                topic: topic.clone(),
                partition: *partition,
                offset: *offset,
                metadata: None,
            })
            .collect();
        self.commit_offsets(group_id, &specs).await
    }
}

/// Map an `OffsetCommitResponse` into per-partition results.
///
/// `topic_names` maps the topic IDs sent in the request back to names, because
/// OffsetCommit v10+ responses omit the name.
fn map_offset_commit_response(
    response: &OffsetCommitResponse,
    topic_names: &HashMap<uuid::Uuid, String>,
) -> Vec<OffsetCommitResult> {
    let mut results = Vec::new();
    for topic in &response.topics {
        let name = if !topic.name.is_empty() {
            Some(topic.name.clone())
        } else {
            topic_names.get(&topic.topic_id).cloned()
        };
        let topic_id = (!topic.topic_id.is_nil()).then_some(topic.topic_id);
        for partition in &topic.partitions {
            results.push(OffsetCommitResult {
                topic: name.clone(),
                topic_id,
                partition: partition.partition_index,
                error_code: KafkaErrorCode::from_i16(partition.error_code),
            });
        }
    }
    results
}

/// Split offset-commit topics into resolvable topics to send and local
/// per-partition `UNKNOWN_TOPIC_ID` results for unresolvable ones.
///
/// OffsetCommit v10+ addresses topics only by topic ID. Sending unresolved
/// topics with a nil UUID would make multiple unknown topics indistinguishable
/// on the wire, so they are never sent: each requested partition is reported
/// locally with `UNKNOWN_TOPIC_ID` and the requested topic name preserved.
fn build_offset_commit_request(
    topics: &BTreeMap<String, Vec<OffsetCommitRequestPartition>>,
    ids: &HashMap<String, uuid::Uuid>,
) -> (
    Vec<OffsetCommitRequestTopic>,
    HashMap<uuid::Uuid, String>,
    Vec<OffsetCommitResult>,
) {
    let mut request_topics = Vec::new();
    let mut name_by_id: HashMap<uuid::Uuid, String> = HashMap::new();
    let mut local_results = Vec::new();
    for (name, partitions) in topics {
        match ids.get(name).copied().filter(|id| !id.is_nil()) {
            Some(topic_id) => {
                name_by_id.insert(topic_id, name.clone());
                request_topics.push(OffsetCommitRequestTopic {
                    name: name.clone(),
                    topic_id,
                    partitions: partitions.clone(),
                });
            }
            None => {
                for partition in partitions {
                    local_results.push(OffsetCommitResult {
                        topic: Some(name.clone()),
                        topic_id: None,
                        partition: partition.partition_index,
                        error_code: KafkaErrorCode::UNKNOWN_TOPIC_ID,
                    });
                }
            }
        }
    }
    (request_topics, name_by_id, local_results)
}

/// Ensure every requested offset-commit partition has a result, appending a
/// synthetic `UNKNOWN_SERVER_ERROR` when the broker response omitted it, and
/// sort results by (topic, partition).
fn ensure_offset_commit_results(
    topics: &BTreeMap<String, Vec<OffsetCommitRequestPartition>>,
    results: &mut Vec<OffsetCommitResult>,
) {
    for (name, partitions) in topics {
        for partition in partitions {
            let present = results.iter().any(|r| {
                r.topic.as_deref() == Some(name.as_str())
                    && r.partition == partition.partition_index
            });
            if !present {
                tracing::warn!(
                    topic = %name,
                    partition = partition.partition_index,
                    "OffsetCommit response omitted a requested partition"
                );
                results.push(OffsetCommitResult {
                    topic: Some(name.clone()),
                    topic_id: None,
                    partition: partition.partition_index,
                    error_code: UNKNOWN_SERVER_ERROR,
                });
            }
        }
    }
    results.sort_by(|a, b| {
        a.topic
            .cmp(&b.topic)
            .then_with(|| a.partition.cmp(&b.partition))
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::offset_commit_response::{
        OffsetCommitResponsePartition, OffsetCommitResponseTopic,
    };

    #[test]
    fn offset_commit_response_maps_topic_ids_back_to_names() {
        let topic_id = uuid::Uuid::from_u128(7);
        let response = OffsetCommitResponse {
            topics: vec![OffsetCommitResponseTopic {
                name: String::new(),
                topic_id,
                partitions: vec![OffsetCommitResponsePartition {
                    partition_index: 3,
                    error_code: 0,
                }],
            }],
            ..Default::default()
        };
        let topic_names = HashMap::from([(topic_id, "orders".to_string())]);

        let results = map_offset_commit_response(&response, &topic_names);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].topic.as_deref(), Some("orders"));
        assert_eq!(results[0].topic_id, Some(topic_id));
        assert_eq!(results[0].partition, 3);
        assert!(results[0].error_code.is_ok());
    }

    fn offset_commit_partition(partition_index: i32) -> OffsetCommitRequestPartition {
        OffsetCommitRequestPartition {
            partition_index,
            committed_offset: 42,
            committed_leader_epoch: -1,
            committed_metadata: None,
        }
    }

    #[test]
    fn offset_commit_unknown_topics_are_reported_locally_without_nil_ids() {
        // Single unknown topic with two partitions.
        let topics = BTreeMap::from([(
            "ghost".to_string(),
            vec![offset_commit_partition(0), offset_commit_partition(2)],
        )]);
        let (request_topics, name_by_id, local) =
            build_offset_commit_request(&topics, &HashMap::new());
        assert!(request_topics.is_empty(), "no nil-UUID topic may be sent");
        assert!(name_by_id.is_empty());
        assert_eq!(local.len(), 2);
        for (result, expected_partition) in local.iter().zip([0, 2]) {
            assert_eq!(result.topic.as_deref(), Some("ghost"));
            assert_eq!(result.topic_id, None);
            assert_eq!(result.partition, expected_partition);
            assert_eq!(result.error_code, KafkaErrorCode::UNKNOWN_TOPIC_ID);
        }

        // Multiple unknown topics keep their distinct names and are still not
        // sent (they cannot be distinguished on the wire by a nil ID).
        let topics = BTreeMap::from([
            ("alpha".to_string(), vec![offset_commit_partition(0)]),
            ("beta".to_string(), vec![offset_commit_partition(1)]),
        ]);
        let (request_topics, _, local) = build_offset_commit_request(&topics, &HashMap::new());
        assert!(request_topics.is_empty());
        let names: Vec<_> = local.iter().map(|r| r.topic.clone().unwrap()).collect();
        assert_eq!(names, vec!["alpha".to_string(), "beta".to_string()]);
        assert!(
            local
                .iter()
                .all(|r| r.error_code == KafkaErrorCode::UNKNOWN_TOPIC_ID && r.topic_id.is_none())
        );

        // Mixed: only the resolved topic is sent; the unknown topic is local.
        let topic_id = uuid::Uuid::from_u128(7);
        let topics = BTreeMap::from([
            ("ghost".to_string(), vec![offset_commit_partition(0)]),
            ("orders".to_string(), vec![offset_commit_partition(0)]),
        ]);
        let ids = HashMap::from([("orders".to_string(), topic_id)]);
        let (request_topics, name_by_id, local) = build_offset_commit_request(&topics, &ids);
        assert_eq!(request_topics.len(), 1);
        assert_eq!(request_topics[0].name, "orders");
        assert_eq!(request_topics[0].topic_id, topic_id);
        assert_eq!(
            name_by_id.get(&topic_id).map(String::as_str),
            Some("orders")
        );
        assert_eq!(local.len(), 1);
        assert_eq!(local[0].topic.as_deref(), Some("ghost"));
        assert_eq!(local[0].error_code, KafkaErrorCode::UNKNOWN_TOPIC_ID);

        // A nil UUID in the resolved map is treated as unresolved.
        let ids = HashMap::from([("orders".to_string(), uuid::Uuid::nil())]);
        let topics = BTreeMap::from([("orders".to_string(), vec![offset_commit_partition(0)])]);
        let (request_topics, _, local) = build_offset_commit_request(&topics, &ids);
        assert!(request_topics.is_empty());
        assert_eq!(local.len(), 1);
    }

    #[test]
    fn offset_commit_missing_response_partitions_are_reported_and_sorted() {
        let topics = BTreeMap::from([
            ("zeta".to_string(), vec![offset_commit_partition(1)]),
            (
                "alpha".to_string(),
                vec![offset_commit_partition(1), offset_commit_partition(0)],
            ),
        ]);
        // Broker only reported zeta:1 and alpha:1 — alpha:0 is missing.
        let mut results = vec![
            OffsetCommitResult {
                topic: Some("zeta".to_string()),
                topic_id: None,
                partition: 1,
                error_code: KafkaErrorCode::NONE,
            },
            OffsetCommitResult {
                topic: Some("alpha".to_string()),
                topic_id: None,
                partition: 1,
                error_code: KafkaErrorCode::NONE,
            },
        ];

        ensure_offset_commit_results(&topics, &mut results);

        assert_eq!(results.len(), 3);
        // Sorted by (topic, partition): alpha:0, alpha:1, zeta:1.
        assert_eq!(results[0].topic.as_deref(), Some("alpha"));
        assert_eq!(results[0].partition, 0);
        assert_eq!(results[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(results[1].topic.as_deref(), Some("alpha"));
        assert_eq!(results[1].partition, 1);
        assert!(results[1].error_code.is_ok());
        assert_eq!(results[2].topic.as_deref(), Some("zeta"));
        assert_eq!(results[2].partition, 1);
    }
}
