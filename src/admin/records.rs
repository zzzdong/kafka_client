//! Record deletion: `delete_records` sent to each partition leader.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;

use super::types::DeleteRecordsResult;
use super::{AdminClient, transport_failure_code};
use crate::error::{KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR};
use crate::protocol::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic,
};
use crate::protocol::delete_records_response::DeleteRecordsResponse;

impl AdminClient {
    // ------------------------------------------------------------------
    // Records & offsets management
    // ------------------------------------------------------------------

    /// Delete records before the given offsets (sent to each partition
    /// leader). Returns one [`DeleteRecordsResult`] per requested partition,
    /// sorted by partition index.
    ///
    /// Each partition leader is sent exactly one mutation request (no
    /// transport replay); a failure on one leader never discards results from
    /// the other leaders:
    /// - unknown leader (after one best-effort metadata refresh) →
    ///   `LEADER_NOT_AVAILABLE` with `low_watermark = -1` and a message;
    /// - transport failure → `REQUEST_TIMED_OUT` / `NETWORK_EXCEPTION` with
    ///   `low_watermark = -1` and the original error text;
    /// - broker-reported error → its error code, `low_watermark = -1`, no
    ///   message (the response carries none);
    /// - partition omitted from the response → `UNKNOWN_SERVER_ERROR`.
    ///
    /// `Err` is reserved for request-level failures; currently every
    /// detectable failure (including "no leader known for any partition") is
    /// reported per partition inside `Ok`.
    pub async fn delete_records(
        &self,
        topic: &str,
        partitions: &[(i32, i64)],
    ) -> Result<Vec<DeleteRecordsResult>> {
        if partitions.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::with_capacity(partitions.len());
        let mut by_leader: HashMap<SocketAddr, Vec<(i32, i64)>> = HashMap::new();
        let mut unresolved: Vec<(i32, i64)> = Vec::new();
        for (partition, offset) in partitions {
            match self
                .cluster
                .metadata()
                .get_partition_leader(topic, *partition)
                .await
            {
                Some(leader) => by_leader
                    .entry(leader)
                    .or_default()
                    .push((*partition, *offset)),
                None => unresolved.push((*partition, *offset)),
            }
        }
        if !unresolved.is_empty() {
            // The metadata cache may be stale (leader moved / topic created
            // moments ago). Refresh once and retry only the unresolved ones;
            // a refresh failure is logged and the partitions are reported as
            // having no known leader.
            if let Err(error) = self.cluster.refresh_metadata().await {
                tracing::warn!(
                    %error,
                    topic,
                    "delete_records: metadata refresh for unknown partition leaders failed"
                );
            }
            for (partition, offset) in unresolved {
                match self
                    .cluster
                    .metadata()
                    .get_partition_leader(topic, partition)
                    .await
                {
                    Some(leader) => by_leader
                        .entry(leader)
                        .or_default()
                        .push((partition, offset)),
                    None => {
                        tracing::warn!(
                            topic,
                            partition,
                            "delete_records: no leader known for partition"
                        );
                        results.push(DeleteRecordsResult {
                            partition,
                            low_watermark: -1,
                            error_code: KafkaErrorCode::LEADER_NOT_AVAILABLE,
                            error_message: Some(format!("no leader known for {topic}:{partition}")),
                        });
                    }
                }
            }
        }

        for (leader, parts) in by_leader {
            let request = DeleteRecordsRequest {
                topics: vec![DeleteRecordsTopic {
                    name: topic.to_string(),
                    partitions: parts
                        .iter()
                        .map(|(partition_index, offset)| DeleteRecordsPartition {
                            partition_index: *partition_index,
                            offset: *offset,
                        })
                        .collect(),
                }],
                timeout_ms: 30_000,
            };
            let outcome: Result<DeleteRecordsResponse> =
                self.send_mutation_once(leader, &request).await;
            match outcome {
                Ok(response) => {
                    let mut reported: HashSet<i32> = HashSet::new();
                    for t in response.topics {
                        for p in t.partitions {
                            reported.insert(p.partition_index);
                            results.push(DeleteRecordsResult {
                                partition: p.partition_index,
                                low_watermark: p.low_watermark,
                                error_code: KafkaErrorCode::from_i16(p.error_code),
                                error_message: None,
                            });
                        }
                    }
                    for (partition, _) in &parts {
                        if !reported.contains(partition) {
                            tracing::warn!(
                                topic,
                                partition,
                                "DeleteRecords response omitted a requested partition"
                            );
                            results.push(DeleteRecordsResult {
                                partition: *partition,
                                low_watermark: -1,
                                error_code: UNKNOWN_SERVER_ERROR,
                                error_message: Some(
                                    "DeleteRecords response omitted this partition".to_string(),
                                ),
                            });
                        }
                    }
                }
                Err(error) => {
                    // Keep the results already collected from other leaders;
                    // report this leader's partitions individually.
                    let code = transport_failure_code(&error);
                    let message = error.to_string();
                    for (partition, _) in &parts {
                        results.push(DeleteRecordsResult {
                            partition: *partition,
                            low_watermark: -1,
                            error_code: code,
                            error_message: Some(message.clone()),
                        });
                    }
                }
            }
        }
        results.sort_by_key(|r| r.partition);
        Ok(results)
    }
}
