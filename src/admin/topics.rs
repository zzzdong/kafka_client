//! Topic and cluster metadata administration: create, delete, list,
//! describe topics and describe the cluster.

use std::collections::HashMap;

use super::types::{
    AdminBroker, AdminClusterInfo, AdminPartitionInfo, AdminTopic, AdminTopicDescription,
    AdminTopicResult, NewTopic,
};
use super::{
    AdminClient, CONTROLLER_RETRY_BACKOFF, CONTROLLER_TOPIC_MAX_ATTEMPTS,
    create_topics_needs_controller_retry, delete_topics_needs_controller_retry,
    run_controller_mutation,
};
use crate::error::{KafkaError, KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR};
use crate::protocol::create_topics_request::{
    CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig,
};
use crate::protocol::delete_topics_request::DeleteTopicState;
use crate::protocol::{
    CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    MetadataRequest, MetadataResponse, MetadataResponseTopic,
};

/// Build the `CreatableTopic` wire DTO for a [`NewTopic`].
///
/// Kafka requires `num_partitions = -1` and `replication_factor = -1` whenever
/// explicit `assignments` are present. The wire values are therefore derived
/// here from `replica_assignments` instead of trusting the caller to pass `-1`:
/// any `num_partitions`/`replication_factor` on `NewTopic` is ignored for
/// assignment-based creation.
fn creatable_topic(topic: &NewTopic) -> CreatableTopic {
    let has_assignments = topic.replica_assignments.is_some();
    let assignments: Vec<CreatableReplicaAssignment> = topic
        .replica_assignments
        .as_ref()
        .map(|a| {
            a.iter()
                .enumerate()
                .map(|(idx, ids)| CreatableReplicaAssignment {
                    partition_index: idx as i32,
                    broker_ids: ids.clone(),
                })
                .collect()
        })
        .unwrap_or_default();

    let configs: Vec<CreatableTopicConfig> = topic
        .configs
        .iter()
        .map(|(k, v)| CreatableTopicConfig {
            name: k.clone(),
            value: Some(v.clone()),
        })
        .collect();

    CreatableTopic {
        name: topic.name.clone(),
        // Kafka rejects manual replica assignments unless both fields are -1.
        num_partitions: if has_assignments {
            -1
        } else {
            topic.num_partitions
        },
        replication_factor: if has_assignments {
            -1
        } else {
            topic.replication_factor
        },
        assignments,
        configs,
    }
}

impl AdminClient {
    // ------------------------------------------------------------------
    // Topic management
    // ------------------------------------------------------------------

    /// Create one or more topics.
    ///
    /// Topics that already exist are tolerated (error code 36). The request is
    /// routed only to the current controller; see the module-level
    /// "Controller-routed mutations" documentation for the retry contract.
    ///
    /// Per-topic outcomes are returned in the `Ok` vector; `Err` means the
    /// request could not be delivered to the controller at all.
    ///
    /// # Example
    ///
    /// ```ignore
    /// admin
    ///     .create_topics(&[
    ///         NewTopic::new("orders", 3, 3)
    ///             .with_config("retention.ms", "86400000"),
    ///         NewTopic::new("payments", 6, 3),
    ///     ])
    ///     .await?;
    /// ```
    pub async fn create_topics(&self, topics: &[NewTopic]) -> Result<Vec<AdminTopicResult>> {
        if topics.is_empty() {
            return Ok(Vec::new());
        }

        let creatable: Vec<CreatableTopic> = topics.iter().map(creatable_topic).collect();

        let request = CreateTopicsRequest {
            topics: creatable,
            timeout_ms: 30_000,
            validate_only: false,
        };

        // CreateTopics must be sent to the controller. Only a non-empty
        // response in which *every* topic reported NOT_CONTROLLER is retried
        // (the broker rejected the whole request without applying it); a
        // mixed response is never replayed. Transport failures are returned
        // without replaying the request, after a best-effort metadata refresh.
        let response: CreateTopicsResponse = run_controller_mutation(
            CONTROLLER_TOPIC_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || self.send_to_controller(&request).await,
            create_topics_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_create_topics_response(topics, response))
    }

    /// Create a single topic. Convenience wrapper around
    /// [`AdminClient::create_topics`].
    pub async fn create_topic(&self, topic: &NewTopic) -> Result<AdminTopicResult> {
        let mut results = self.create_topics(std::slice::from_ref(topic)).await?;
        results
            .pop()
            .ok_or_else(|| KafkaError::InvalidConfiguration("no result returned".into()))
    }

    /// Delete one or more topics.
    ///
    /// The request is routed only to the current controller; see the
    /// module-level "Controller-routed mutations" documentation for the retry
    /// contract. Per-topic outcomes are returned in the `Ok` vector; `Err`
    /// means the request could not be delivered to the controller at all.
    pub async fn delete_topics(
        &self,
        topic_names: &[impl AsRef<str>],
    ) -> Result<Vec<AdminTopicResult>> {
        if topic_names.is_empty() {
            return Ok(Vec::new());
        }

        let topics: Vec<DeleteTopicState> = topic_names
            .iter()
            .map(|n| DeleteTopicState {
                name: Some(n.as_ref().to_string()),
                topic_id: uuid::Uuid::nil(),
            })
            .collect();

        let requested_names: Vec<String> =
            topic_names.iter().map(|n| n.as_ref().to_string()).collect();

        let request = DeleteTopicsRequest {
            topics: topics.clone(),
            topic_names: requested_names.clone(),
            timeout_ms: 30_000,
        };

        // Same routing/retry contract as create_topics: only an all-NOT_CONTROLLER
        // response is retried; mixed responses and transport failures are not
        // replayed.
        let response: DeleteTopicsResponse = run_controller_mutation(
            CONTROLLER_TOPIC_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || self.send_to_controller(&request).await,
            delete_topics_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_delete_topics_response(&requested_names, response))
    }

    /// Delete a single topic. Convenience wrapper around
    /// [`AdminClient::delete_topics`].
    pub async fn delete_topic(&self, name: &str) -> Result<AdminTopicResult> {
        let mut results = self.delete_topics(&[name]).await?;
        results
            .pop()
            .ok_or_else(|| KafkaError::InvalidConfiguration("no result returned".into()))
    }

    /// List all topics in the cluster.
    ///
    /// Returns basic metadata: name, internal flag, and partition count.
    /// The internal metadata cache is refreshed first.
    pub async fn list_topics(&self) -> Result<Vec<AdminTopic>> {
        self.cluster.refresh_metadata().await?;
        let topics = self.cluster.metadata().get_all_topics().await;
        Ok(topics
            .into_iter()
            .filter(|t| !t.is_internal) // internal topics are noise for most users
            .map(|t| AdminTopic {
                name: t.name.unwrap_or_default(),
                internal: t.is_internal,
                partitions: t.partitions.len(),
            })
            .collect())
    }

    /// Describe specific topics with full partition-level detail.
    ///
    /// One entry is returned per requested topic. A topic that does not exist
    /// (or cannot be described due to authorization) is reported in `Ok` with
    /// a non-`NONE` [`AdminTopicDescription::error_code`] instead of failing
    /// the whole call; `Err` means the metadata request itself failed.
    pub async fn describe_topics(
        &self,
        topic_names: &[impl AsRef<str>],
    ) -> Result<Vec<AdminTopicDescription>> {
        let name_list: Vec<String> = topic_names.iter().map(|s| s.as_ref().to_string()).collect();

        let request_topics: Vec<crate::protocol::MetadataRequestTopic> = name_list
            .iter()
            .map(|name| crate::protocol::MetadataRequestTopic {
                topic_id: uuid::Uuid::nil(),
                name: Some(name.clone()),
            })
            .collect();

        let request = MetadataRequest {
            topics: Some(request_topics),
            allow_auto_topic_creation: false,
            include_cluster_authorized_operations: false,
            include_topic_authorized_operations: false,
        };

        let response: MetadataResponse = self.cluster.send_to_any_broker(&request).await?;
        Ok(map_describe_topics_response(&name_list, response))
    }

    // ------------------------------------------------------------------
    // Cluster inspection
    // ------------------------------------------------------------------

    /// Describe the cluster: cluster ID, controller, and all brokers.
    ///
    /// Refreshes the metadata cache to ensure fresh results.
    pub async fn describe_cluster(&self) -> Result<AdminClusterInfo> {
        self.cluster.refresh_metadata().await?;
        let metadata = self.cluster.metadata();

        let brokers: Vec<AdminBroker> = metadata
            .get_all_brokers()
            .await
            .into_iter()
            .map(|b| {
                let host = b.host;
                let port = b.port;
                let addr_str = format!("{}:{}", host, port);
                AdminBroker {
                    id: b.node_id,
                    host: host.clone(),
                    port,
                    addr: addr_str.parse().ok(),
                }
            })
            .collect();

        Ok(AdminClusterInfo {
            cluster_id: metadata.get_cluster_id().await,
            controller_id: metadata.get_controller_id().await,
            brokers,
        })
    }
}

/// Map a `CreateTopicsResponse` into user-facing per-topic results in request
/// order.
///
/// A requested topic omitted from the response is reported as
/// `UNKNOWN_SERVER_ERROR` so it cannot silently disappear; unexpected extra
/// entries are appended after the requested ones.
fn map_create_topics_response(
    requested: &[NewTopic],
    response: CreateTopicsResponse,
) -> Vec<AdminTopicResult> {
    let mut by_name: HashMap<
        String,
        crate::protocol::create_topics_response::CreatableTopicResult,
    > = response
        .topics
        .into_iter()
        .map(|topic| (topic.name.clone(), topic))
        .collect();
    let mut results = Vec::with_capacity(requested.len());
    for topic in requested {
        match by_name.remove(&topic.name) {
            Some(t) => results.push(AdminTopicResult {
                name: t.name,
                error_code: KafkaErrorCode::from_i16(t.error_code),
                error_message: t.error_message,
            }),
            None => {
                tracing::warn!(
                    topic = %topic.name,
                    "CreateTopics response omitted a requested topic"
                );
                results.push(AdminTopicResult {
                    name: topic.name.clone(),
                    error_code: UNKNOWN_SERVER_ERROR,
                    error_message: Some("CreateTopics response omitted this topic".to_string()),
                });
            }
        }
    }
    for (_, t) in by_name {
        tracing::warn!(
            topic = %t.name,
            "CreateTopics response contained an unexpected topic"
        );
        results.push(AdminTopicResult {
            name: t.name,
            error_code: KafkaErrorCode::from_i16(t.error_code),
            error_message: t.error_message,
        });
    }
    results
}

/// Map a `DeleteTopicsResponse` into user-facing per-topic results in request
/// order.
///
/// A requested topic omitted from the response is reported as
/// `UNKNOWN_SERVER_ERROR`; entries without a topic name cannot be matched to
/// a request and are appended (with an empty name) after the requested ones.
fn map_delete_topics_response(
    requested: &[String],
    response: DeleteTopicsResponse,
) -> Vec<AdminTopicResult> {
    let mut by_name: HashMap<
        String,
        crate::protocol::delete_topics_response::DeletableTopicResult,
    > = HashMap::new();
    let mut unmatched = Vec::new();
    for r in response.responses {
        match r.name.clone() {
            Some(name) => {
                by_name.insert(name, r);
            }
            None => unmatched.push(r),
        }
    }
    let mut results = Vec::with_capacity(requested.len());
    for name in requested {
        match by_name.remove(name) {
            Some(r) => results.push(AdminTopicResult {
                name: name.clone(),
                error_code: KafkaErrorCode::from_i16(r.error_code),
                error_message: r.error_message,
            }),
            None => {
                tracing::warn!(
                    topic = %name,
                    "DeleteTopics response omitted a requested topic"
                );
                results.push(AdminTopicResult {
                    name: name.clone(),
                    error_code: UNKNOWN_SERVER_ERROR,
                    error_message: Some("DeleteTopics response omitted this topic".to_string()),
                });
            }
        }
    }
    for (_, r) in by_name {
        tracing::warn!(
            topic = %r.name.as_deref().unwrap_or(""),
            "DeleteTopics response contained an unexpected topic"
        );
        results.push(AdminTopicResult {
            name: r.name.unwrap_or_default(),
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
        });
    }
    for r in unmatched {
        tracing::warn!(
            topic_id = %r.topic_id,
            error_code = %KafkaErrorCode::from_i16(r.error_code),
            "DeleteTopics response omitted the topic name"
        );
        results.push(AdminTopicResult {
            name: String::new(),
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
        });
    }
    results
}

/// Convert one `MetadataResponseTopic` into an [`AdminTopicDescription`].
fn topic_description(topic: MetadataResponseTopic) -> AdminTopicDescription {
    let partitions = topic
        .partitions
        .iter()
        .map(|p| AdminPartitionInfo {
            partition: p.partition_index,
            leader_id: p.leader_id,
            replicas: p.replica_nodes.clone(),
            isr: p.isr_nodes.clone(),
        })
        .collect();
    AdminTopicDescription {
        name: topic.name.unwrap_or_default(),
        error_code: KafkaErrorCode::from_i16(topic.error_code),
        internal: topic.is_internal,
        partitions,
    }
}

/// Map a `MetadataResponse` into per-topic descriptions in request order.
///
/// A requested topic omitted from the response is reported as
/// `UNKNOWN_SERVER_ERROR` so it cannot silently disappear; unexpected extra
/// entries are appended after the requested ones.
fn map_describe_topics_response(
    requested: &[String],
    response: MetadataResponse,
) -> Vec<AdminTopicDescription> {
    let mut by_name: HashMap<String, MetadataResponseTopic> = HashMap::new();
    let mut unnamed = Vec::new();
    for topic in response.topics {
        match topic.name.clone() {
            Some(name) => {
                by_name.insert(name, topic);
            }
            None => unnamed.push(topic),
        }
    }
    let mut descriptions = Vec::with_capacity(requested.len());
    for name in requested {
        match by_name.remove(name) {
            Some(topic) => descriptions.push(topic_description(topic)),
            None => {
                tracing::warn!(
                    topic = %name,
                    "Metadata response omitted a requested topic"
                );
                descriptions.push(AdminTopicDescription {
                    name: name.clone(),
                    error_code: UNKNOWN_SERVER_ERROR,
                    internal: false,
                    partitions: Vec::new(),
                });
            }
        }
    }
    for (name, topic) in by_name {
        tracing::warn!(
            topic = %name,
            "Metadata response contained an unexpected topic"
        );
        descriptions.push(topic_description(topic));
    }
    for topic in unnamed {
        descriptions.push(topic_description(topic));
    }
    descriptions
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::create_topics_response::CreatableTopicResult;
    use crate::protocol::delete_topics_response::DeletableTopicResult;

    #[test]
    fn creatable_topic_forces_minus_one_for_replica_assignments() {
        let uniform = NewTopic::new("uniform", 3, 2).with_config("retention.ms", "1000");
        let spec = creatable_topic(&uniform);
        assert_eq!(spec.name, "uniform");
        assert_eq!(spec.num_partitions, 3);
        assert_eq!(spec.replication_factor, 2);
        assert!(spec.assignments.is_empty());
        assert_eq!(spec.configs.len(), 1);
        assert_eq!(spec.configs[0].name, "retention.ms");
        assert_eq!(spec.configs[0].value.as_deref(), Some("1000"));

        // Realistic (non -1) values must be ignored when assignments are given:
        // Kafka requires -1/-1 on the wire for manual replica assignments.
        let assigned =
            NewTopic::new("assigned", 4, 3).with_replica_assignments(vec![vec![1, 2], vec![2, 3]]);
        let spec = creatable_topic(&assigned);
        assert_eq!(spec.name, "assigned");
        assert_eq!(
            spec.num_partitions, -1,
            "assignments require num_partitions=-1"
        );
        assert_eq!(
            spec.replication_factor, -1,
            "assignments require replication_factor=-1"
        );
        assert_eq!(spec.assignments.len(), 2);
        assert_eq!(spec.assignments[0].partition_index, 0);
        assert_eq!(spec.assignments[0].broker_ids, vec![1, 2]);
        assert_eq!(spec.assignments[1].partition_index, 1);
        assert_eq!(spec.assignments[1].broker_ids, vec![2, 3]);

        // Passing -1 explicitly keeps working.
        let explicit = NewTopic::new("explicit", -1, -1).with_replica_assignments(vec![vec![0]]);
        let spec = creatable_topic(&explicit);
        assert_eq!(spec.num_partitions, -1);
        assert_eq!(spec.replication_factor, -1);
        assert_eq!(spec.assignments.len(), 1);
    }

    #[test]
    fn topic_response_mapping_reports_missing_entries() {
        let requested_topics = vec![NewTopic::new("a", 1, 1), NewTopic::new("b", 1, 1)];
        let create = CreateTopicsResponse {
            topics: vec![CreatableTopicResult {
                name: "b".to_string(),
                error_code: 0,
                ..Default::default()
            }],
            ..Default::default()
        };
        let results = map_create_topics_response(&requested_topics, create);
        assert_eq!(results.len(), 2, "missing topic must not disappear");
        assert_eq!(results[0].name, "a");
        assert_eq!(results[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(results[1].name, "b");
        assert!(results[1].error_code.is_ok());

        let requested = vec!["a".to_string(), "b".to_string()];
        let delete = DeleteTopicsResponse {
            responses: vec![
                DeletableTopicResult {
                    name: Some("b".to_string()),
                    error_code: 0,
                    ..Default::default()
                },
                DeletableTopicResult {
                    name: None,
                    error_code: KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION.code(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let results = map_delete_topics_response(&requested, delete);
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].name, "a");
        assert_eq!(results[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(results[1].name, "b");
        assert!(results[1].error_code.is_ok());
        // Unnamed entry cannot be matched; it is appended with an empty name.
        assert_eq!(results[2].name, "");
        assert_eq!(
            results[2].error_code,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
        );

        let requested = vec!["a".to_string(), "b".to_string()];
        let metadata = MetadataResponse {
            topics: vec![MetadataResponseTopic {
                name: Some("b".to_string()),
                error_code: 0,
                ..Default::default()
            }],
            ..Default::default()
        };
        let descriptions = map_describe_topics_response(&requested, metadata);
        assert_eq!(descriptions.len(), 2);
        assert_eq!(descriptions[0].name, "a");
        assert_eq!(descriptions[0].error_code, UNKNOWN_SERVER_ERROR);
        assert_eq!(descriptions[1].name, "b");
        assert!(descriptions[1].error_code.is_ok());
    }
}
