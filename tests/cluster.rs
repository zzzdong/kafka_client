//! Distributed Kafka cluster integration tests
//!
//! Requires a 3-broker cluster (verifies replica distribution, multi-broker
//! metadata, etc.).
//!
//! Run standalone:
//!   cargo test --test cluster --features integration_tests -- --nocapture
//! (automatically starts the docker-compose.yml 3-broker cluster)

#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{
    TestContext, assert_cluster_size, cluster_size, consume_all, partition_leader_distribution,
    produce_messages, run_with_timeout,
};

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_cluster_metadata_reports_multiple_brokers() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let expected = cluster_size();
        assert_cluster_size(client, expected).await;
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_cluster_produce_consume_with_replication() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-cluster-basic", 3).await;
        produce_messages(client, &topic, 9).await;
        let group = ctx.unique_group("cg-cluster-basic");
        let records = consume_all(client, &group, &topic, 9).await;

        let mut parts: Vec<_> = records.iter().map(|r| r.partition).collect();
        parts.sort();
        parts.dedup();
        println!("  Partitions used: {:?}", parts);
        assert!(!parts.is_empty() && parts.len() <= 3);
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_cluster_partition_leaders_are_distributed() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-cluster-leaders", 6).await;

        let dist = partition_leader_distribution(client, &topic).await;

        println!("  Leader distribution: {:?}", dist);
        let distinct_leaders = dist.len();

        if cluster_size() >= 3 {
            assert!(
                distinct_leaders >= 2,
                "Expected leaders distributed across at least 2 brokers, got {}",
                distinct_leaders
            );
        }
        assert!(
            distinct_leaders >= 1,
            "Expected at least one broker to be leader"
        );
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_cluster_consumer_group_with_multiple_brokers() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-cluster-group", 3).await;
        produce_messages(client, &topic, 6).await;

        let group = ctx.unique_group("cg-cluster-group");
        let records = consume_all(client, &group, &topic, 6).await;
        assert!(records.len() >= 6);
        ctx.close().await.unwrap();
    })
    .await;
}
