//! Broker and topic configuration queries and updates: `get_broker_config`,
//! `alter_configs`, `alter_topic_configs` and `describe_configs`.

use super::types::ConfigEntry;
use super::{
    AdminClient, CONTROLLER_RETRY_BACKOFF, CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
    alter_configs_needs_controller_retry, run_controller_mutation,
};
use crate::error::{
    BrokerConnError, BrokerConnErrors, KafkaError, KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR,
};
use crate::protocol::alter_configs_request::{
    AlterConfigsRequest, AlterConfigsResource, AlterableConfig,
};
use crate::protocol::alter_configs_response::AlterConfigsResponse;
use crate::protocol::describe_configs_request::{DescribeConfigsRequest, DescribeConfigsResource};
use crate::protocol::describe_configs_response::DescribeConfigsResponse;

impl AdminClient {
    // ------------------------------------------------------------------
    // Broker configuration
    // ------------------------------------------------------------------

    /// Query a numeric broker configuration value (e.g.
    /// `"offsets.topic.replication.factor"`).
    ///
    /// Uses the Kafka `DescribeConfigs` API (resource type `BROKER=4`) against
    /// each known broker (trying the broker-id resource name first, then the
    /// empty name as a fallback).
    ///
    /// Semantics of the three outcomes:
    /// - `Ok(Some(value))`: at least one broker answered cleanly and reported
    ///   the key with a numeric value. Failures on *other* brokers are logged
    ///   but do not hide the definitive value.
    /// - `Ok(None)`: **every** broker answered cleanly and none reported the
    ///   key with a value (KRaft only reports explicitly-set configs; a key
    ///   present with a null value also counts as no value). A single broker
    ///   reporting a null value never short-circuits the search.
    /// - `Err`: no definitive value was obtained. This covers:
    ///   - [`KafkaError::NoBrokerAvailable`] when at least one broker could not
    ///     be queried (transport error) or returned an unusable response
    ///     (non-zero resource error code / empty `results`), and no broker
    ///     exposed a value; each failure is listed in
    ///     [`KafkaError::NoBrokerAvailable`]'s `BrokerConnErrors` with its address;
    ///   - [`KafkaError::BrokerError`] when no broker is known at all;
    ///   - [`KafkaError::InvalidConfiguration`] when the key is present with a
    ///     value that is not a valid `usize` (e.g. a non-numeric config).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let rf = admin.get_broker_config("offsets.topic.replication.factor").await?;
    /// if let Some(rf) = rf {
    ///     println!("offsets topic replication factor: {rf}");
    /// }
    /// ```
    pub async fn get_broker_config(&self, key: &str) -> Result<Option<usize>> {
        let mut brokers = self.cluster.metadata().get_all_brokers().await;
        if brokers.is_empty() {
            self.cluster.refresh_metadata().await?;
            brokers = self.cluster.metadata().get_all_brokers().await;
            if brokers.is_empty() {
                return Err(KafkaError::BrokerError {
                    operation: format!("get_broker_config({key})"),
                    code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
                    message: "cluster metadata contains no brokers".to_string(),
                });
            }
        }

        let operation = format!("get_broker_config({key})");
        let mut outcomes: Vec<BrokerConfigOutcome> = Vec::with_capacity(brokers.len());

        for broker in brokers {
            let Some(addr) = self
                .cluster
                .metadata()
                .get_broker_address(broker.node_id)
                .await
            else {
                outcomes.push(BrokerConfigOutcome::Failed(BrokerConnError {
                    addr: format!("broker-{}", broker.node_id),
                    error: KafkaError::BrokerError {
                        operation: operation.clone(),
                        code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
                        message: format!(
                            "broker {}: address could not be resolved",
                            broker.node_id
                        ),
                    },
                }));
                continue;
            };

            // Start with the "no usable response" failure; the first clean
            // answer (absent or found) replaces it. KRaft accepts only the ID
            // of the broker handling the request (or an empty resource name),
            // so try the broker ID first and fall back to the empty name.
            let mut outcome = BrokerConfigOutcome::Failed(BrokerConnError {
                addr: addr.to_string(),
                error: KafkaError::BrokerError {
                    operation: operation.clone(),
                    code: UNKNOWN_SERVER_ERROR,
                    message: format!(
                        "broker {}: no usable DescribeConfigs response",
                        broker.node_id
                    ),
                },
            });
            for resource_name in [broker.node_id.to_string(), String::new()] {
                let request = DescribeConfigsRequest {
                    resources: vec![DescribeConfigsResource {
                        resource_type: 4, // broker
                        resource_name,
                        // No key filter: KRaft only reports explicitly-set
                        // broker configs, so search the returned entries.
                        configuration_keys: None,
                    }],
                    include_synonyms: false,
                    include_documentation: false,
                };
                let response: DescribeConfigsResponse =
                    match self.cluster.send_to_broker(addr, &request).await {
                        Ok(response) => response,
                        Err(error) => {
                            // A transport failure is not retried against the
                            // same broker with another resource name; record
                            // the failure and try the other brokers.
                            outcome = BrokerConfigOutcome::Failed(BrokerConnError {
                                addr: addr.to_string(),
                                error,
                            });
                            break;
                        }
                    };

                match probe_broker_config_response(key, &response)? {
                    BrokerConfigProbe::Found(value) => {
                        outcome = BrokerConfigOutcome::Found(value);
                        break;
                    }
                    BrokerConfigProbe::Absent => {
                        outcome = BrokerConfigOutcome::Absent;
                        break;
                    }
                    BrokerConfigProbe::ResponseError { code, message } => {
                        // Unusable answer for this resource name; record it and
                        // try the empty-name fallback once.
                        outcome = BrokerConfigOutcome::Failed(BrokerConnError {
                            addr: addr.to_string(),
                            error: KafkaError::BrokerError {
                                operation: operation.clone(),
                                code,
                                message: format!("broker {}: {message}", broker.node_id),
                            },
                        });
                    }
                }
            }
            outcomes.push(outcome);
        }

        merge_broker_config_outcomes(outcomes, &operation)
    }

    // ------------------------------------------------------------------
    // Configuration management
    // ------------------------------------------------------------------

    /// Alter the configuration of a broker/topic resource.
    ///
    /// `resource_type` is one of `2` (topic), `4` (broker), `3` (group), etc.
    ///
    /// This is a controller mutation: the request is sent exactly once to the
    /// controller (or to any known broker for the first attempt if the
    /// controller is unknown) and retried once after refreshing metadata only
    /// when **every** resource result reported `NOT_CONTROLLER`. A transport
    /// failure is returned without replaying the request. A broker error for
    /// the resource is returned as [`KafkaError::BrokerError`]; an empty
    /// response (resource omitted) is reported as `UNKNOWN_SERVER_ERROR`.
    pub async fn alter_configs(
        &self,
        resource_type: i8,
        resource_name: &str,
        configs: &[(String, String)],
    ) -> Result<()> {
        let request = AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type,
                resource_name: resource_name.to_string(),
                configs: configs
                    .iter()
                    .map(|(name, value)| AlterableConfig {
                        name: name.clone(),
                        value: Some(value.clone()),
                    })
                    .collect(),
            }],
            validate_only: false,
        };
        let response: AlterConfigsResponse = run_controller_mutation(
            CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || {
                let addr = self.controller_preferred_addr().await?;
                self.cluster.send_to_broker_once(addr, &request).await
            },
            alter_configs_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        if response.responses.is_empty() {
            return Err(KafkaError::BrokerError {
                operation: format!("alter_configs({resource_name})"),
                code: UNKNOWN_SERVER_ERROR,
                message: "AlterConfigs response omitted the resource".to_string(),
            });
        }
        for r in response.responses {
            if r.error_code != 0 {
                return Err(KafkaError::BrokerError {
                    operation: format!("alter_configs({resource_name})"),
                    code: KafkaErrorCode::from_i16(r.error_code),
                    message: r.error_message.unwrap_or_default(),
                });
            }
        }
        Ok(())
    }

    /// Convenience: alter a topic's configuration (e.g. `retention.ms`).
    pub async fn alter_topic_configs(
        &self,
        topic: &str,
        configs: &[(String, String)],
    ) -> Result<()> {
        self.alter_configs(2, topic, configs).await
    }

    /// Describe the configuration entries of a broker/topic resource.
    ///
    /// Read-only; may be served by any broker. Returns `Err` when the resource
    /// reports an error or the response omits it (`UNKNOWN_SERVER_ERROR`).
    pub async fn describe_configs(
        &self,
        resource_type: i8,
        resource_name: &str,
    ) -> Result<Vec<ConfigEntry>> {
        let request = DescribeConfigsRequest {
            resources: vec![DescribeConfigsResource {
                resource_type,
                resource_name: resource_name.to_string(),
                configuration_keys: None,
            }],
            include_synonyms: false,
            include_documentation: false,
        };
        let response: DescribeConfigsResponse = self.cluster.send_to_any_broker(&request).await?;
        if response.results.is_empty() {
            return Err(KafkaError::BrokerError {
                operation: format!("describe_configs({resource_name})"),
                code: UNKNOWN_SERVER_ERROR,
                message: "DescribeConfigs response omitted the resource".to_string(),
            });
        }
        let mut entries = Vec::new();
        for r in response.results {
            if r.error_code != 0 {
                return Err(KafkaError::BrokerError {
                    operation: format!("describe_configs({resource_name})"),
                    code: KafkaErrorCode::from_i16(r.error_code),
                    message: r.error_message.unwrap_or_default(),
                });
            }
            for c in r.configs {
                entries.push(ConfigEntry {
                    name: c.name,
                    value: c.value,
                });
            }
        }
        Ok(entries)
    }
}

/// Result of inspecting one `DescribeConfigs` response for a numeric broker
/// config key.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BrokerConfigProbe {
    /// The key was present with a valid `usize` value.
    Found(usize),
    /// The broker answered cleanly; the key is absent or has no value.
    Absent,
    /// The broker answered, but the response was unusable: a non-zero resource
    /// error code or no result entries (empty `results`).
    ResponseError {
        code: KafkaErrorCode,
        message: String,
    },
}

/// Per-broker outcome of querying a broker config key.
#[derive(Debug, Clone)]
enum BrokerConfigOutcome {
    Found(usize),
    Absent,
    Failed(BrokerConnError),
}

/// Classify one `DescribeConfigs` response for `key`.
///
/// Returns `Err(InvalidConfiguration)` when the key is present with a value
/// that is not a valid `usize`.
fn probe_broker_config_response(
    key: &str,
    response: &DescribeConfigsResponse,
) -> Result<BrokerConfigProbe> {
    if response.results.is_empty() {
        return Ok(BrokerConfigProbe::ResponseError {
            code: UNKNOWN_SERVER_ERROR,
            message: "DescribeConfigs response contained no results".to_string(),
        });
    }
    for result in &response.results {
        let code = KafkaErrorCode::from_i16(result.error_code);
        if !code.is_ok() {
            let message = match result.error_message.as_deref() {
                Some(message) => format!("{code}: {message}"),
                None => code.to_string(),
            };
            return Ok(BrokerConfigProbe::ResponseError { code, message });
        }
        for config in &result.configs {
            if config.name != key {
                continue;
            }
            // Key present without a value: keep searching other results /
            // brokers; it does not short-circuit the lookup.
            if let Some(value) = config.value.as_deref() {
                return value
                    .parse::<usize>()
                    .map(BrokerConfigProbe::Found)
                    .map_err(|_| {
                        KafkaError::InvalidConfiguration(format!(
                            "broker config '{key}' has non-integer value '{value}'"
                        ))
                    });
            }
        }
    }
    Ok(BrokerConfigProbe::Absent)
}

/// Combine per-broker config probe outcomes.
///
/// - any `Found` value is a definitive answer (`Ok(Some(value))`); failures on
///   other brokers are logged and reported via `tracing` but do not hide it;
/// - if no value was found and any broker failed (transport error, unusable or
///   empty response), return `Err(NoBrokerAvailable)` listing every failure;
/// - only when every broker answered cleanly without exposing a value is
///   `Ok(None)` returned.
fn merge_broker_config_outcomes(
    outcomes: Vec<BrokerConfigOutcome>,
    operation: &str,
) -> Result<Option<usize>> {
    let mut found = None;
    let mut failures: Vec<BrokerConnError> = Vec::new();
    let mut absent = 0usize;
    for outcome in outcomes {
        match outcome {
            BrokerConfigOutcome::Found(value) => {
                if found.is_none() {
                    found = Some(value);
                }
            }
            BrokerConfigOutcome::Absent => absent += 1,
            BrokerConfigOutcome::Failed(failure) => failures.push(failure),
        }
    }

    if let Some(value) = found {
        if !failures.is_empty() {
            tracing::warn!(
                operation,
                failures = failures.len(),
                "broker config value found on one broker, but some broker queries failed: {}",
                failures
                    .iter()
                    .map(|failure| failure.to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            );
        }
        return Ok(Some(value));
    }

    if !failures.is_empty() {
        return Err(KafkaError::NoBrokerAvailable(BrokerConnErrors(failures)));
    }

    if absent > 0 {
        Ok(None)
    } else {
        Err(KafkaError::BrokerError {
            operation: operation.to_string(),
            code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
            message: "no broker answered the DescribeConfigs query".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::describe_configs_response::{
        DescribeConfigsResourceResult, DescribeConfigsResult,
    };

    fn config_entry(name: &str, value: Option<&str>) -> DescribeConfigsResourceResult {
        DescribeConfigsResourceResult {
            name: name.to_string(),
            value: value.map(str::to_string),
            ..Default::default()
        }
    }

    fn config_result(
        error_code: i16,
        error_message: Option<&str>,
        configs: Vec<DescribeConfigsResourceResult>,
    ) -> DescribeConfigsResult {
        DescribeConfigsResult {
            error_code,
            error_message: error_message.map(str::to_string),
            resource_type: 4,
            resource_name: String::new(),
            configs,
        }
    }

    fn describe_configs_response(results: Vec<DescribeConfigsResult>) -> DescribeConfigsResponse {
        DescribeConfigsResponse {
            results,
            ..Default::default()
        }
    }

    #[test]
    fn broker_config_probe_classifies_responses() {
        let key = "offsets.topic.replication.factor";

        // Empty results is an unusable answer, not "key absent".
        assert_eq!(
            probe_broker_config_response(key, &describe_configs_response(Vec::new())).unwrap(),
            BrokerConfigProbe::ResponseError {
                code: UNKNOWN_SERVER_ERROR,
                message: "DescribeConfigs response contained no results".to_string(),
            }
        );

        // Resource-level error.
        let response = describe_configs_response(vec![config_result(
            KafkaErrorCode::UNSUPPORTED_VERSION.code(),
            Some("unsupported"),
            Vec::new(),
        )]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::ResponseError {
                code: KafkaErrorCode::UNSUPPORTED_VERSION,
                message: "UNSUPPORTED_VERSION (35): unsupported".to_string(),
            }
        );

        // Key with a numeric value.
        let response = describe_configs_response(vec![config_result(
            0,
            None,
            vec![config_entry(key, Some("3"))],
        )]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::Found(3)
        );

        // Key present with a non-numeric value is caller-visible invalid config.
        let response = describe_configs_response(vec![config_result(
            0,
            None,
            vec![config_entry(key, Some("three"))],
        )]);
        assert!(matches!(
            probe_broker_config_response(key, &response),
            Err(KafkaError::InvalidConfiguration(message)) if message.contains("three")
        ));

        // Key absent, or present without a value, is Absent (not an error).
        let response = describe_configs_response(vec![config_result(
            0,
            None,
            vec![config_entry("other.key", Some("1"))],
        )]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::Absent
        );
        let response =
            describe_configs_response(vec![config_result(0, None, vec![config_entry(key, None)])]);
        assert_eq!(
            probe_broker_config_response(key, &response).unwrap(),
            BrokerConfigProbe::Absent
        );
    }

    fn failed_outcome(addr: &str) -> BrokerConfigOutcome {
        BrokerConfigOutcome::Failed(BrokerConnError {
            addr: addr.to_string(),
            error: KafkaError::RequestTimeout,
        })
    }

    #[test]
    fn broker_config_merge_never_hides_failures() {
        let operation = "get_broker_config(test)";

        // Every broker answered cleanly without a value.
        assert_eq!(
            merge_broker_config_outcomes(
                vec![BrokerConfigOutcome::Absent, BrokerConfigOutcome::Absent],
                operation,
            )
            .unwrap(),
            None
        );

        // A null value on one broker does not short-circuit the value from
        // another broker.
        assert_eq!(
            merge_broker_config_outcomes(
                vec![BrokerConfigOutcome::Absent, BrokerConfigOutcome::Found(1),],
                operation,
            )
            .unwrap(),
            Some(1)
        );

        // A definitive value wins even if another broker failed (logged).
        assert_eq!(
            merge_broker_config_outcomes(
                vec![failed_outcome("b1:9092"), BrokerConfigOutcome::Found(3)],
                operation,
            )
            .unwrap(),
            Some(3)
        );

        // A transport failure must not be reported as Ok(None).
        match merge_broker_config_outcomes(
            vec![failed_outcome("b1:9092"), BrokerConfigOutcome::Absent],
            operation,
        ) {
            Err(KafkaError::NoBrokerAvailable(errors)) => {
                assert_eq!(errors.0.len(), 1);
                assert_eq!(errors.0[0].addr, "b1:9092");
            }
            other => panic!("expected NoBrokerAvailable, got {other:?}"),
        }

        // All brokers failed.
        assert!(matches!(
            merge_broker_config_outcomes(
                vec![failed_outcome("b1:9092"), failed_outcome("b2:9092")],
                operation,
            ),
            Err(KafkaError::NoBrokerAvailable(errors)) if errors.0.len() == 2
        ));

        // No outcomes at all is an error, never Ok(None).
        assert!(matches!(
            merge_broker_config_outcomes(Vec::new(), operation),
            Err(KafkaError::BrokerError { .. })
        ));
    }
}
