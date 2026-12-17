//! ACL management: ACL types, create/describe/delete operations and
//! response mapping.

use super::{
    AdminClient, CONTROLLER_RETRY_BACKOFF, CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
    create_acls_needs_controller_retry, delete_acls_needs_controller_retry,
    run_controller_mutation,
};
use crate::error::{KafkaError, KafkaErrorCode, Result, UNKNOWN_SERVER_ERROR};
use crate::protocol::create_acls_request::{AclCreation, CreateAclsRequest};
use crate::protocol::create_acls_response::CreateAclsResponse;
use crate::protocol::delete_acls_request::{DeleteAclsFilter, DeleteAclsRequest};
use crate::protocol::delete_acls_response::DeleteAclsResponse;
use crate::protocol::describe_acls_request::DescribeAclsRequest;
use crate::protocol::describe_acls_response::DescribeAclsResponse;

// ===========================================================================
// ACL types (Kafka AclBinding / AclBindingFilter)
// ===========================================================================

/// Kafka ACL resource types (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclResourceType {
    Unknown,
    Any,
    Topic,
    Group,
    Cluster,
    TransactionalId,
    DelegationToken,
    User,
}

impl AclResourceType {
    pub fn as_i8(self) -> i8 {
        match self {
            AclResourceType::Unknown => 0,
            AclResourceType::Any => 1,
            AclResourceType::Topic => 2,
            AclResourceType::Group => 3,
            AclResourceType::Cluster => 4,
            AclResourceType::TransactionalId => 5,
            AclResourceType::DelegationToken => 6,
            AclResourceType::User => 7,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclResourceType::Any,
            2 => AclResourceType::Topic,
            3 => AclResourceType::Group,
            4 => AclResourceType::Cluster,
            5 => AclResourceType::TransactionalId,
            6 => AclResourceType::DelegationToken,
            7 => AclResourceType::User,
            _ => AclResourceType::Unknown,
        }
    }
}

/// Kafka ACL operations (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclOperation {
    Unknown,
    Any,
    All,
    Read,
    Write,
    Create,
    Delete,
    Alter,
    Describe,
    ClusterAction,
    DescribeConfigs,
    AlterConfigs,
    IdempotentWrite,
}

impl AclOperation {
    pub fn as_i8(self) -> i8 {
        match self {
            AclOperation::Unknown => 0,
            AclOperation::Any => 1,
            AclOperation::All => 2,
            AclOperation::Read => 3,
            AclOperation::Write => 4,
            AclOperation::Create => 5,
            AclOperation::Delete => 6,
            AclOperation::Alter => 7,
            AclOperation::Describe => 8,
            AclOperation::ClusterAction => 9,
            AclOperation::DescribeConfigs => 10,
            AclOperation::AlterConfigs => 11,
            AclOperation::IdempotentWrite => 12,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclOperation::Any,
            2 => AclOperation::All,
            3 => AclOperation::Read,
            4 => AclOperation::Write,
            5 => AclOperation::Create,
            6 => AclOperation::Delete,
            7 => AclOperation::Alter,
            8 => AclOperation::Describe,
            9 => AclOperation::ClusterAction,
            10 => AclOperation::DescribeConfigs,
            11 => AclOperation::AlterConfigs,
            12 => AclOperation::IdempotentWrite,
            _ => AclOperation::Unknown,
        }
    }
}

/// Kafka ACL permission types (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclPermissionType {
    Unknown,
    Any,
    Deny,
    Allow,
}

impl AclPermissionType {
    pub fn as_i8(self) -> i8 {
        match self {
            AclPermissionType::Unknown => 0,
            AclPermissionType::Any => 1,
            AclPermissionType::Deny => 2,
            AclPermissionType::Allow => 3,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclPermissionType::Any,
            2 => AclPermissionType::Deny,
            3 => AclPermissionType::Allow,
            _ => AclPermissionType::Unknown,
        }
    }
}

/// Kafka ACL resource pattern types (numeric values match the wire protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclPatternType {
    Unknown,
    Any,
    Match,
    Literal,
    Prefixed,
}

impl AclPatternType {
    pub fn as_i8(self) -> i8 {
        match self {
            AclPatternType::Unknown => 0,
            AclPatternType::Any => 1,
            AclPatternType::Match => 2,
            AclPatternType::Literal => 3,
            AclPatternType::Prefixed => 4,
        }
    }

    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => AclPatternType::Any,
            2 => AclPatternType::Match,
            3 => AclPatternType::Literal,
            4 => AclPatternType::Prefixed,
            _ => AclPatternType::Unknown,
        }
    }
}

/// A concrete ACL binding: who (principal) may do what (operation) on a
/// resource from which host.
#[derive(Debug, Clone)]
pub struct AclBinding {
    pub resource_type: AclResourceType,
    pub resource_name: String,
    pub pattern_type: AclPatternType,
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclBinding {
    /// Create a literal-pattern ACL binding.
    pub fn new(
        resource_type: AclResourceType,
        resource_name: impl Into<String>,
        principal: impl Into<String>,
        host: impl Into<String>,
        operation: AclOperation,
        permission_type: AclPermissionType,
    ) -> Self {
        Self {
            resource_type,
            resource_name: resource_name.into(),
            pattern_type: AclPatternType::Literal,
            principal: principal.into(),
            host: host.into(),
            operation,
            permission_type,
        }
    }

    pub fn with_pattern_type(mut self, pattern_type: AclPatternType) -> Self {
        self.pattern_type = pattern_type;
        self
    }
}

/// A filter for describing/deleting ACLs. `None` fields match anything.
#[derive(Debug, Clone, Default)]
pub struct AclBindingFilter {
    pub resource_type: Option<AclResourceType>,
    pub resource_name: Option<String>,
    pub pattern_type: Option<AclPatternType>,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: Option<AclOperation>,
    pub permission_type: Option<AclPermissionType>,
}

/// Result of creating an ACL.
#[derive(Debug, Clone)]
pub struct AclCreationResult {
    pub error_code: KafkaErrorCode,
    pub error_message: Option<String>,
}

/// Result of deleting ACLs matching a filter.
#[derive(Debug, Clone)]
pub struct AclDeleteResult {
    pub error_code: KafkaErrorCode,
    pub error_message: Option<String>,
    pub matching_acls: Vec<AclBinding>,
}

impl AdminClient {
    // ------------------------------------------------------------------
    // ACL management
    // ------------------------------------------------------------------

    /// Create one or more ACL bindings.
    ///
    /// This is a controller mutation: the request is sent exactly once to the
    /// controller (or, if the controller is unknown, to any known broker for
    /// the first attempt), and retried once after refreshing metadata only if
    /// **every** result reported `NOT_CONTROLLER`. A transport failure is
    /// returned without replaying the request. Per-ACL broker outcomes are
    /// returned in the `Ok` vector; a result omitted by the broker is reported
    /// as `UNKNOWN_SERVER_ERROR`.
    pub async fn create_acls(&self, acls: &[AclBinding]) -> Result<Vec<AclCreationResult>> {
        if acls.is_empty() {
            return Ok(Vec::new());
        }
        let request = CreateAclsRequest {
            creations: acls
                .iter()
                .map(|a| AclCreation {
                    resource_type: a.resource_type.as_i8(),
                    resource_name: a.resource_name.clone(),
                    resource_pattern_type: a.pattern_type.as_i8(),
                    principal: a.principal.clone(),
                    host: a.host.clone(),
                    operation: a.operation.as_i8(),
                    permission_type: a.permission_type.as_i8(),
                })
                .collect(),
        };
        let response: CreateAclsResponse = run_controller_mutation(
            CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || {
                let addr = self.controller_preferred_addr().await?;
                self.cluster.send_to_broker_once(addr, &request).await
            },
            create_acls_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_create_acls_response(acls.len(), response))
    }

    /// Describe ACLs matching a filter (an empty filter matches everything).
    pub async fn describe_acls(&self, filter: &AclBindingFilter) -> Result<Vec<AclBinding>> {
        let request = DescribeAclsRequest {
            resource_type_filter: filter
                .resource_type
                .map(|t| t.as_i8())
                .unwrap_or(AclResourceType::Any.as_i8()),
            resource_name_filter: filter.resource_name.clone(),
            pattern_type_filter: filter
                .pattern_type
                .map(|p| p.as_i8())
                .unwrap_or(AclPatternType::Any.as_i8()),
            principal_filter: filter.principal.clone(),
            host_filter: filter.host.clone(),
            operation: filter
                .operation
                .map(|o| o.as_i8())
                .unwrap_or(AclOperation::Any.as_i8()),
            permission_type: filter
                .permission_type
                .map(|p| p.as_i8())
                .unwrap_or(AclPermissionType::Any.as_i8()),
        };
        let response: DescribeAclsResponse = self.cluster.send_to_any_broker(&request).await?;
        if response.error_code != 0 {
            return Err(KafkaError::BrokerError {
                operation: "describe_acls".into(),
                code: KafkaErrorCode::from_i16(response.error_code),
                message: response.error_message.unwrap_or_default(),
            });
        }

        let mut bindings = Vec::new();
        for res in response.resources {
            let resource_type = AclResourceType::from_i8(res.resource_type);
            let resource_name = res.resource_name.clone();
            let pattern_type = AclPatternType::from_i8(res.pattern_type);
            for acl in res.acls {
                bindings.push(AclBinding {
                    resource_type,
                    resource_name: resource_name.clone(),
                    pattern_type,
                    principal: acl.principal,
                    host: acl.host,
                    operation: AclOperation::from_i8(acl.operation),
                    permission_type: AclPermissionType::from_i8(acl.permission_type),
                });
            }
        }
        Ok(bindings)
    }

    /// Delete ACLs matching the given filters.
    ///
    /// This is a controller mutation with the same routing/retry contract as
    /// [`AdminClient::create_acls`]: a single send (preferring the controller,
    /// falling back to any known broker for the first attempt when the
    /// controller is unknown), retried once only when every filter result
    /// reported `NOT_CONTROLLER`; transport failures are never replayed.
    /// Per-filter outcomes are returned in the `Ok` vector; a result omitted by
    /// the broker is reported as `UNKNOWN_SERVER_ERROR`.
    pub async fn delete_acls(&self, filters: &[AclBindingFilter]) -> Result<Vec<AclDeleteResult>> {
        if filters.is_empty() {
            return Ok(Vec::new());
        }
        let request = DeleteAclsRequest {
            filters: filters
                .iter()
                .map(|f| DeleteAclsFilter {
                    resource_type_filter: f
                        .resource_type
                        .map(|t| t.as_i8())
                        .unwrap_or(AclResourceType::Any.as_i8()),
                    resource_name_filter: f.resource_name.clone(),
                    pattern_type_filter: f
                        .pattern_type
                        .map(|p| p.as_i8())
                        .unwrap_or(AclPatternType::Any.as_i8()),
                    principal_filter: f.principal.clone(),
                    host_filter: f.host.clone(),
                    operation: f
                        .operation
                        .map(|o| o.as_i8())
                        .unwrap_or(AclOperation::Any.as_i8()),
                    permission_type: f
                        .permission_type
                        .map(|p| p.as_i8())
                        .unwrap_or(AclPermissionType::Any.as_i8()),
                })
                .collect(),
        };
        let response: DeleteAclsResponse = run_controller_mutation(
            CONTROLLER_SINGLE_RETRY_MAX_ATTEMPTS,
            CONTROLLER_RETRY_BACKOFF,
            async || {
                let addr = self.controller_preferred_addr().await?;
                self.cluster.send_to_broker_once(addr, &request).await
            },
            delete_acls_needs_controller_retry,
            async || self.cluster.refresh_metadata().await,
        )
        .await?;
        Ok(map_delete_acls_response(filters.len(), response))
    }
}

/// Map a `CreateAclsResponse` into user-facing per-ACL results.
///
/// The response has no resource identity, so missing entries can only be
/// detected by count: any requested ACL without a result is reported as
/// `UNKNOWN_SERVER_ERROR`.
fn map_create_acls_response(
    requested: usize,
    response: CreateAclsResponse,
) -> Vec<AclCreationResult> {
    let mut results: Vec<AclCreationResult> = response
        .results
        .into_iter()
        .map(|r| AclCreationResult {
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
        })
        .collect();
    if results.len() < requested {
        tracing::warn!(
            requested,
            got = results.len(),
            "CreateAcls response omitted results"
        );
        for _ in results.len()..requested {
            results.push(AclCreationResult {
                error_code: UNKNOWN_SERVER_ERROR,
                error_message: Some("CreateAcls response omitted this ACL".to_string()),
            });
        }
    }
    results
}

/// Map a `DeleteAclsResponse` into user-facing per-filter results.
///
/// The response has no filter identity, so missing entries can only be detected
/// by count: any requested filter without a result is reported as
/// `UNKNOWN_SERVER_ERROR`.
fn map_delete_acls_response(
    requested: usize,
    response: DeleteAclsResponse,
) -> Vec<AclDeleteResult> {
    let mut results: Vec<AclDeleteResult> = response
        .filter_results
        .into_iter()
        .map(|r| AclDeleteResult {
            error_code: KafkaErrorCode::from_i16(r.error_code),
            error_message: r.error_message,
            matching_acls: r
                .matching_acls
                .into_iter()
                .map(|m| AclBinding {
                    resource_type: AclResourceType::from_i8(m.resource_type),
                    resource_name: m.resource_name,
                    pattern_type: AclPatternType::from_i8(m.pattern_type),
                    principal: m.principal,
                    host: m.host,
                    operation: AclOperation::from_i8(m.operation),
                    permission_type: AclPermissionType::from_i8(m.permission_type),
                })
                .collect(),
        })
        .collect();
    if results.len() < requested {
        tracing::warn!(
            requested,
            got = results.len(),
            "DeleteAcls response omitted results"
        );
        for _ in results.len()..requested {
            results.push(AclDeleteResult {
                error_code: UNKNOWN_SERVER_ERROR,
                error_message: Some("DeleteAcls response omitted this filter result".to_string()),
                matching_acls: Vec::new(),
            });
        }
    }
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::create_acls_response::AclCreationResult as ProtoAclCreationResult;

    #[test]
    fn acl_response_mapping_fills_missing_entries() {
        let response = CreateAclsResponse {
            results: vec![ProtoAclCreationResult {
                error_code: 0,
                error_message: None,
            }],
            ..Default::default()
        };
        let creation = map_create_acls_response(2, response);
        assert_eq!(creation.len(), 2);
        assert!(creation[0].error_code.is_ok());
        assert_eq!(creation[1].error_code, UNKNOWN_SERVER_ERROR);

        let deletion = map_delete_acls_response(1, DeleteAclsResponse::default());
        assert_eq!(deletion.len(), 1);
        assert_eq!(deletion[0].error_code, UNKNOWN_SERVER_ERROR);
        assert!(deletion[0].matching_acls.is_empty());
    }
}
