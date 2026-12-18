//! ACL integration tests.
//!
//! The ACL management APIs (CreateAcls/DescribeAcls/DeleteAcls) require the
//! broker to have an authorizer enabled; this test uses a dedicated ACL cluster
//! (tests/docker-compose.acl.yml, StandardAuthorizer + ANONYMOUS super user).
//!
//! Run standalone:
//!   KAFKA_BOOTSTRAP_ACL=127.0.0.1:9098 KAFKA_CLUSTER_SIZE=1 \
//!     cargo test --test acl --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{TestContext, run_with_timeout, wait_until};
use kafka_client::admin::{
    AclBinding, AclBindingFilter, AclOperation, AclPermissionType, AclResourceType,
};
use kafka_client::{Client, KafkaErrorCode};
use std::time::Duration;

async fn acl_client() -> Client {
    let bootstrap =
        std::env::var("KAFKA_BOOTSTRAP_ACL").unwrap_or_else(|_| "127.0.0.1:9098".to_string());
    Client::builder(vec![bootstrap])
        .with_client_id("acl-test")
        .build()
        .await
        .expect("failed to build ACL test client")
}

#[tokio::test]
async fn test_acl_lifecycle() {
    run_with_timeout(async {
        compose::ensure(&compose::clusters::ACL).await;
        let ctx = TestContext::from_client(acl_client().await);
        let client = ctx.client();
        let admin = client.admin();

        let topic = ctx.create_topic("acl-topic", 1).await;

        let binding = AclBinding::new(
            AclResourceType::Topic,
            topic.clone(),
            "User:alice",
            "*",
            AclOperation::Read,
            AclPermissionType::Allow,
        );
        let results = admin
            .create_acls(std::slice::from_ref(&binding))
            .await
            .expect("create_acls");
        // Fallback for clusters without an authorizer (e.g. the default one).
        if results
            .iter()
            .all(|r| r.error_code == KafkaErrorCode::SECURITY_DISABLED)
        {
            println!("  SKIP: broker has no authorizer configured (SECURITY_DISABLED)");
            ctx.close().await.unwrap();
            return;
        }
        assert!(
            results.iter().all(|r| r.error_code.is_ok()),
            "create_acls results: {results:?}"
        );

        let filter = AclBindingFilter {
            resource_type: Some(AclResourceType::Topic),
            resource_name: Some(topic.clone()),
            ..Default::default()
        };
        // KRaft persists ACLs through the metadata log; wait with a hard
        // deadline for the just-created ACL to be describable.
        let found = wait_until(
            "created ACL to become describable",
            Duration::from_secs(10),
            Duration::from_millis(500),
            || async {
                let found = admin.describe_acls(&filter).await.expect("describe_acls");
                found
                    .iter()
                    .any(|a| a.principal == "User:alice" && a.operation == AclOperation::Read)
                    .then_some(found)
            },
        )
        .await;
        assert!(
            found
                .iter()
                .any(|a| a.principal == "User:alice" && a.operation == AclOperation::Read),
            "created ACL should be describable: {found:?}"
        );

        let deleted = admin
            .delete_acls(std::slice::from_ref(&filter))
            .await
            .expect("delete_acls");
        assert!(deleted.iter().all(|d| d.error_code.is_ok()));
        let after = admin
            .describe_acls(&filter)
            .await
            .expect("describe_acls after delete");
        assert!(
            !after.iter().any(|a| a.principal == "User:alice"),
            "deleted ACL should be gone"
        );

        ctx.close().await.unwrap();
    })
    .await;
}
