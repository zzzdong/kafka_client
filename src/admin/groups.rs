//! Consumer group inspection and deletion: list, describe and delete
//! groups. Offset operations live in [`super::offset_fetch`] and
//! [`super::offset_commit`].

use std::collections::HashSet;
use std::net::SocketAddr;

use futures::future::join_all;

use super::types::{
    AdminBrokerError, AdminGroup, AdminGroupDescription, AdminGroupMember, GroupList,
};
use super::{AdminClient, transport_failure_code};
use crate::error::{
    BrokerConnError, BrokerConnErrors, KafkaError, KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR,
};
use crate::protocol::{
    DeleteGroupsRequest, DeleteGroupsResponse, DescribeGroupsRequest, DescribeGroupsResponse,
    ListGroupsRequest, ListGroupsResponse,
};

impl AdminClient {
    // ------------------------------------------------------------------
    // Consumer group inspection
    // ------------------------------------------------------------------

    /// List all consumer groups in the cluster.
    ///
    /// `ListGroups` only returns the groups coordinated by the broker that
    /// answers, so every broker is queried and the results are merged.
    ///
    /// Partial failure is reported through [`GroupList::errors`] while the
    /// groups collected from the brokers that answered are still returned
    /// (`Ok` with `is_complete() == false`). If **every** broker fails, or no
    /// broker is known, `Err` is returned instead. The returned `GroupList`
    /// dereferences to `[AdminGroup]`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let groups = admin.list_groups().await?;
    /// for g in &groups { println!("{} ({})", g.group_id, g.state); }
    /// if !groups.is_complete() {
    ///     eprintln!("listing may be incomplete: {:?}", groups.errors);
    /// }
    /// ```
    pub async fn list_groups(&self) -> Result<GroupList> {
        let request = ListGroupsRequest {
            states_filter: vec![],
            types_filter: vec![],
        };

        self.cluster.refresh_metadata().await?;

        let mut groups: Vec<AdminGroup> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut errors: Vec<AdminBrokerError> = Vec::new();

        let addrs: Vec<SocketAddr> = self.cluster.all_broker_addresses();
        if addrs.is_empty() {
            return Err(KafkaError::BrokerError {
                operation: "list_groups".to_string(),
                code: KafkaErrorCode::BROKER_NOT_AVAILABLE,
                message: "cluster metadata contains no broker addresses".to_string(),
            });
        }
        // Query every broker in parallel; ListGroups only returns groups
        // coordinated by the broker that answers.
        let futures: Vec<_> = addrs
            .iter()
            .map(|addr| {
                let addr = *addr;
                let value = request.clone();
                async move {
                    (
                        addr,
                        self.cluster
                            .send_to_broker::<ListGroupsRequest, ListGroupsResponse>(addr, &value)
                            .await,
                    )
                }
            })
            .collect();

        for (addr, outcome) in join_all(futures).await {
            match outcome {
                Ok(response) => {
                    let code = KafkaErrorCode::from_i16(response.error_code);
                    if !code.is_ok() {
                        tracing::warn!(%addr, %code, "ListGroups failed on broker");
                        errors.push(AdminBrokerError {
                            addr: addr.to_string(),
                            error: KafkaError::BrokerError {
                                operation: "list_groups".to_string(),
                                code,
                                message: format!("broker {addr} rejected ListGroups"),
                            },
                        });
                        continue;
                    }
                    for g in response.groups {
                        if seen.insert(g.group_id.clone()) {
                            groups.push(AdminGroup {
                                group_id: g.group_id,
                                protocol_type: g.protocol_type,
                                state: g.group_state,
                            });
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(%addr, error = %e, "ListGroups failed on broker");
                    errors.push(AdminBrokerError {
                        addr: addr.to_string(),
                        error: e,
                    });
                }
            }
        }

        // If every broker failed there is no trustworthy listing at all.
        if errors.len() == addrs.len() && groups.is_empty() {
            return Err(KafkaError::NoBrokerAvailable(BrokerConnErrors(
                errors
                    .into_iter()
                    .map(|failure| BrokerConnError {
                        addr: failure.addr,
                        error: failure.error,
                    })
                    .collect(),
            )));
        }

        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(GroupList { groups, errors })
    }

    /// Describe specific consumer groups.
    ///
    /// Returns detailed information including members and their state, one
    /// entry per requested group, sorted by group id.
    ///
    /// Every failure is reported per group in `Ok` through
    /// [`AdminGroupDescription::error_code`] and
    /// [`AdminGroupDescription::error_message`], so one bad group never hides
    /// the others:
    /// - a broker-reported group error (for example `GROUP_ID_NOT_FOUND`) is
    ///   reported with its original code and message;
    /// - a coordinator-lookup or coordinator-request failure is reported only
    ///   for the affected group(s), with a transport-derived error code and
    ///   the original error text;
    /// - a group omitted from a `DescribeGroups` response is reported as
    ///   `UNKNOWN_SERVER_ERROR`.
    ///
    /// The `Result` is kept for API consistency; every per-group failure
    /// (including coordinator lookup/request failures) is reported inside
    /// `Ok`, so callers should inspect each entry's `error_code`.
    pub async fn describe_groups(
        &self,
        group_ids: &[impl AsRef<str>],
    ) -> Result<Vec<AdminGroupDescription>> {
        let ids: Vec<String> = group_ids.iter().map(|s| s.as_ref().to_string()).collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        // DescribeGroups only returns member/state info for groups this
        // broker coordinates. Group the requested ids by their coordinator
        // (found via FindCoordinator) and send one request per coordinator.
        let coord_futures: Vec<_> = ids
            .iter()
            .map(|id| {
                let id = id.clone();
                async move { (id.clone(), self.find_group_coordinator(&id).await) }
            })
            .collect();
        let coord_results = join_all(coord_futures).await;

        let mut by_coordinator: std::collections::HashMap<SocketAddr, Vec<String>> =
            std::collections::HashMap::new();
        let mut descriptions = Vec::new();
        for (id, res) in coord_results {
            match res {
                Ok(coord) => by_coordinator.entry(coord).or_default().push(id),
                Err(error) => {
                    // Do not let one group's coordinator failure drop the
                    // other groups; report it as this group's error entry.
                    tracing::warn!(
                        group_id = %id,
                        %error,
                        "describe_groups: coordinator lookup failed"
                    );
                    descriptions.push(AdminGroupDescription {
                        group_id: id,
                        error_code: transport_failure_code(&error),
                        error_message: Some(error.to_string()),
                        state: String::new(),
                        protocol_type: String::new(),
                        members: Vec::new(),
                    });
                }
            }
        }

        let describe_futures: Vec<_> = by_coordinator
            .into_iter()
            .map(|(coord, coord_groups)| async move {
                let request = DescribeGroupsRequest {
                    groups: coord_groups.clone(),
                    include_authorized_operations: false,
                };

                let outcome = self
                    .cluster
                    .send_to_broker::<DescribeGroupsRequest, DescribeGroupsResponse>(
                        coord, &request,
                    )
                    .await;
                (coord_groups, outcome)
            })
            .collect();
        let describe_results = join_all(describe_futures).await;

        for (requested_groups, outcome) in describe_results {
            match outcome {
                Ok(response) => {
                    let mut reported = HashSet::new();
                    for g in response.groups {
                        reported.insert(g.group_id.clone());
                        let error_code = KafkaErrorCode::from_i16(g.error_code);
                        // Members are only meaningful for a successful
                        // description; drop any (typically empty) members on
                        // error.
                        let members = if error_code.is_ok() {
                            g.members
                                .into_iter()
                                .map(|m| AdminGroupMember {
                                    member_id: m.member_id,
                                    client_id: m.client_id,
                                    client_host: m.client_host,
                                })
                                .collect()
                        } else {
                            Vec::new()
                        };
                        descriptions.push(AdminGroupDescription {
                            group_id: g.group_id,
                            error_code,
                            error_message: g.error_message,
                            state: g.group_state,
                            protocol_type: g.protocol_type,
                            members,
                        });
                    }
                    // A response that omits a requested group must not make
                    // that group silently disappear from the result.
                    for group_id in requested_groups {
                        if !reported.contains(&group_id) {
                            tracing::warn!(
                                group_id = %group_id,
                                "DescribeGroups response omitted a requested group"
                            );
                            descriptions.push(AdminGroupDescription {
                                group_id,
                                error_code: UNKNOWN_SERVER_ERROR,
                                error_message: Some(
                                    "DescribeGroups response omitted this group".to_string(),
                                ),
                                state: String::new(),
                                protocol_type: String::new(),
                                members: Vec::new(),
                            });
                        }
                    }
                }
                Err(error) => {
                    // The coordinator request itself failed; report the
                    // failure for each group routed there, keeping the other
                    // coordinators' results.
                    tracing::warn!(
                        error = %error,
                        "describe_groups: coordinator request failed"
                    );
                    for group_id in requested_groups {
                        descriptions.push(AdminGroupDescription {
                            group_id,
                            error_code: transport_failure_code(&error),
                            error_message: Some(error.to_string()),
                            state: String::new(),
                            protocol_type: String::new(),
                            members: Vec::new(),
                        });
                    }
                }
            }
        }

        descriptions.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(descriptions)
    }

    /// Delete a consumer group.
    ///
    /// The request is sent to the group's coordinator **exactly once** (no
    /// transport replay). A broker error (for example `GROUP_ID_NOT_FOUND` or
    /// `NON_EMPTY_GROUP`) is returned as [`KafkaError::GroupError`] with the
    /// original code; a transport error is returned unchanged after a
    /// best-effort metadata refresh. If the response omits the group,
    /// [`KafkaError::BrokerError`] with `UNKNOWN_SERVER_ERROR` is returned.
    ///
    /// # Example
    ///
    /// ```ignore
    /// admin.delete_group("my-consumer-group").await?;
    /// ```
    pub async fn delete_group(&self, group_id: &str) -> Result<()> {
        let request = DeleteGroupsRequest {
            groups_names: vec![group_id.to_string()],
        };
        let coord = self.find_group_coordinator(group_id).await?;
        let response: DeleteGroupsResponse = self.send_mutation_once(coord, &request).await?;

        let mut matched = false;
        for r in response.results {
            if r.group_id == group_id {
                matched = true;
            }
            if r.error_code != 0 {
                return Err(KafkaError::GroupError {
                    group_id: r.group_id,
                    error: KafkaErrorCode::from_i16(r.error_code),
                });
            }
        }
        if matched {
            Ok(())
        } else {
            Err(KafkaError::BrokerError {
                operation: format!("delete_group({group_id})"),
                code: UNKNOWN_SERVER_ERROR,
                message: "DeleteGroups response omitted the requested group".to_string(),
            })
        }
    }
}
