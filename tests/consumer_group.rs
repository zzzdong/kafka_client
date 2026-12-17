//! Consumer group assignment and rebalance tests
//!
//! Verifies partition assignment for consumer groups and rebalance behavior with
//! multiple consumers.
//! Requires a 3-broker cluster (consumer groups need a coordinator).
//!
//! Run standalone:
//!   cargo test --test consumer_group --features integration_tests -- --nocapture
//!
//! Run in batch via run-all-tests.sh:
//!   KAFKA_BOOTSTRAP=... ./run-all-tests.sh

#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{build_test_client, consumer_config};
use kafka_client::{AutoOffsetReset, ConsumerConfig, PartitionAssignmentStrategy};
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::sleep;

/// Ensure the cluster is ready
async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

/// Wait for a consumer to receive partition assignments.
async fn wait_for_assignment(
    consumer: &kafka_client::Consumer,
    timeout: Duration,
) -> std::collections::HashMap<String, Vec<i32>> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let a = consumer
            .group()
            .assignment()
            .await
            .expect("group assignment");
        let total: usize = a.values().map(|v| v.len()).sum();
        if total > 0 {
            return a;
        }
        if std::time::Instant::now() > deadline {
            panic!("Consumer failed to join group within {:?}", timeout);
        }
        sleep(Duration::from_secs(1)).await;
    }
}

#[tokio::test]
async fn test_consumer_group_assignment() {
    setup().await;
    let client = build_test_client().await;

    common::create_topic(&client, "tc-group", 3).await;

    // The consumer joins the group and verifies it receives a partition assignment
    let c1_client = build_test_client().await;
    let mut c1 = c1_client
        .consumer(consumer_config("cg-group-test", AutoOffsetReset::Earliest))
        .expect("Failed to create consumer");
    c1.subscribe(vec!["tc-group".to_string()]).await.unwrap();

    // Wait for the group join
    let assignment = wait_for_assignment(&c1, Duration::from_secs(30)).await;

    println!("  Consumer assignment: {:?}", assignment);
    let total: usize = assignment.values().map(|v| v.len()).sum();
    assert!(total > 0, "Consumer should have partitions assigned");
    assert_eq!(total, 3, "Should have all 3 partitions");
}

#[tokio::test]
async fn test_consumer_group_rebalance() {
    setup().await;
    let client = build_test_client().await;

    // Create a 6-partition topic so two consumers can split it evenly
    common::create_topic(&client, "tc-rebalance", 6).await;

    let group_id = "cg-rebalance-test";

    // Consumer 1 joins the group
    let c1_client = build_test_client().await;
    let mut c1 = c1_client
        .consumer(consumer_config(group_id, AutoOffsetReset::Earliest))
        .expect("Failed to create consumer");
    c1.subscribe(vec!["tc-rebalance".to_string()])
        .await
        .unwrap();

    let a1 = wait_for_assignment(&c1, Duration::from_secs(30)).await;
    let total1: usize = a1.values().map(|v| v.len()).sum();
    println!("  Consumer 1 alone: {} partitions", total1);
    assert_eq!(total1, 6, "Single consumer should get all 6 partitions");

    // Consumer 2 joins the same group → triggers a rebalance
    let c2_client = build_test_client().await;
    let mut c2 = c2_client
        .consumer(consumer_config(group_id, AutoOffsetReset::Earliest))
        .expect("Failed to create consumer");
    c2.subscribe(vec!["tc-rebalance".to_string()])
        .await
        .unwrap();

    let a2 = wait_for_assignment(&c2, Duration::from_secs(30)).await;
    let total2: usize = a2.values().map(|v| v.len()).sum();
    println!("  Consumer 2 joined: {} partitions", total2);
    assert!(total2 > 0, "Consumer 2 should get at least 1 partition");

    // Consumer 1's assignment should change (decrease after the rebalance)
    sleep(Duration::from_secs(3)).await;
    let a1_after = c1.group().assignment().await.expect("group assignment");
    let total1_after: usize = a1_after.values().map(|v| v.len()).sum();
    println!("  Consumer 1 after rebalance: {} partitions", total1_after);

    // The two consumers' partition totals should be 6
    assert_eq!(
        total1_after + total2,
        6,
        "Partition total after rebalance should be 6 (c1={} + c2={})",
        total1_after,
        total2
    );

    // Verify the two consumers' partitions do not overlap
    let partitions_c1: std::collections::HashSet<i32> =
        a1_after.values().flat_map(|v| v.iter()).copied().collect();
    let partitions_c2: std::collections::HashSet<i32> =
        a2.values().flat_map(|v| v.iter()).copied().collect();
    let intersection: Vec<_> = partitions_c1.intersection(&partitions_c2).collect();
    assert!(
        intersection.is_empty(),
        "Partitions should not overlap after rebalance: {:?}",
        intersection
    );

    println!(
        "  Rebalance test PASSED: c1={} partitions, c2={} partitions, no overlap",
        total1_after, total2
    );
}

#[tokio::test]
async fn test_consumer_group_sticky_assignment() {
    setup().await;
    let client = build_test_client().await;

    common::create_topic(&client, "tc-sticky", 4).await;
    let group_id = "cg-sticky-test";

    let sticky_config = || {
        ConsumerConfig::new()
            .with_group_id(group_id)
            .with_auto_offset_reset(AutoOffsetReset::Earliest)
            .with_assignment_strategy(PartitionAssignmentStrategy::Sticky)
    };

    // Consumer 1 alone owns all partitions.
    let c1_client = build_test_client().await;
    let mut c1 = c1_client
        .consumer(sticky_config())
        .expect("Failed to create consumer");
    c1.subscribe(vec!["tc-sticky".to_string()]).await.unwrap();
    let a1 = wait_for_assignment(&c1, Duration::from_secs(30)).await;
    let a1_parts: HashSet<i32> = a1.values().flat_map(|v| v.iter()).copied().collect();
    assert_eq!(
        a1_parts.len(),
        4,
        "single consumer should own all partitions"
    );

    // Consumer 2 joins: rebalance hands over exactly half, and the sticky
    // assignor keeps consumer 1 on its previous partitions as much as possible.
    let c2_client = build_test_client().await;
    let mut c2 = c2_client
        .consumer(sticky_config())
        .expect("Failed to create consumer");
    c2.subscribe(vec!["tc-sticky".to_string()]).await.unwrap();
    let a2 = wait_for_assignment(&c2, Duration::from_secs(30)).await;
    let a2_parts: HashSet<i32> = a2.values().flat_map(|v| v.iter()).copied().collect();
    assert_eq!(
        a2_parts.len(),
        2,
        "consumer 2 should get half the partitions"
    );

    sleep(Duration::from_secs(3)).await;
    let a1_after = c1.group().assignment().await.expect("group assignment");
    let a1_after_parts: HashSet<i32> = a1_after.values().flat_map(|v| v.iter()).copied().collect();
    assert_eq!(a1_after_parts.len(), 2, "consumer 1 should keep half");
    let kept = a1_parts.intersection(&a1_after_parts).count();
    assert!(
        kept >= 1,
        "sticky assignment should preserve at least one of consumer 1's partitions (kept {kept})"
    );
    assert!(
        a1_after_parts.is_disjoint(&a2_parts),
        "sticky assignments must not overlap"
    );

    println!(
        "  Sticky test PASSED: c1 keeps {kept} of its {}/4 partitions",
        a1_parts.len()
    );
}
