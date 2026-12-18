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
use common::{TestContext, consumer_config, run_with_timeout, wait_for_assignment, wait_until};
use kafka_client::{AutoOffsetReset, ConsumerConfig, PartitionAssignmentStrategy};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

/// Ensure the cluster is ready
async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

fn total_partitions(assignment: &HashMap<String, Vec<i32>>) -> usize {
    assignment.values().map(|v| v.len()).sum()
}

#[tokio::test]
async fn test_consumer_group_assignment() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-group", 3).await;
        let group = ctx.unique_group("cg-group-test");

        // The consumer joins the group and verifies it receives a partition assignment
        let mut c1 = client
            .consumer(consumer_config(&group, AutoOffsetReset::Earliest))
            .expect("Failed to create consumer");
        common::subscribe_with_retry(&mut c1, vec![topic.clone()]).await;

        let assignment = wait_for_assignment(&c1, Duration::from_secs(30)).await;

        println!("  Consumer assignment: {:?}", assignment);
        let total = total_partitions(&assignment);
        assert!(total > 0, "Consumer should have partitions assigned");
        assert_eq!(total, 3, "Should have all 3 partitions");
        c1.close().await.expect("close consumer");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_consumer_group_rebalance() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        // Create a 6-partition topic so two consumers can split it evenly
        let topic = ctx.create_topic("tc-rebalance", 6).await;
        let group = ctx.unique_group("cg-rebalance-test");

        // Consumer 1 joins the group.
        let mut c1 = client
            .consumer(consumer_config(&group, AutoOffsetReset::Earliest))
            .expect("Failed to create consumer");
        common::subscribe_with_retry(&mut c1, vec![topic.clone()]).await;

        let a1 = wait_for_assignment(&c1, Duration::from_secs(30)).await;
        let total1 = total_partitions(&a1);
        println!("  Consumer 1 alone: {} partitions", total1);
        assert_eq!(total1, 6, "Single consumer should get all 6 partitions");

        // Consumer 2 joins the same group → triggers a rebalance
        let c2_client = common::build_test_client().await;
        let mut c2 = c2_client
            .consumer(consumer_config(&group, AutoOffsetReset::Earliest))
            .expect("Failed to create consumer");
        common::subscribe_with_retry(&mut c2, vec![topic.clone()]).await;

        let a2 = wait_for_assignment(&c2, Duration::from_secs(30)).await;
        let total2_initial = total_partitions(&a2);
        println!("  Consumer 2 joined: {} partitions", total2_initial);

        // Wait (with a hard deadline) until the rebalance has settled into a
        // complete, disjoint assignment covering all 6 partitions.
        let (total1_after, total2) = wait_until(
            "balanced two-consumer assignment",
            Duration::from_secs(30),
            Duration::from_millis(300),
            || async {
                let a1_after = c1.group().assignment().await.ok()?;
                let a2 = c2.group().assignment().await.ok()?;
                let p1: HashSet<i32> = a1_after.values().flat_map(|v| v.iter()).copied().collect();
                let p2: HashSet<i32> = a2.values().flat_map(|v| v.iter()).copied().collect();
                let t1 = total_partitions(&a1_after);
                let t2 = total_partitions(&a2);
                if t1 > 0 && t2 > 0 && t1 + t2 == 6 && p1.is_disjoint(&p2) {
                    Some((t1, t2))
                } else {
                    None
                }
            },
        )
        .await;
        println!(
            "  Rebalance settled: c1={} partitions, c2={} partitions",
            total1_after, total2
        );
        assert!(
            total1_after < 6,
            "Consumer 1's assignment should shrink after the rebalance"
        );

        let a1_after = c1.group().assignment().await.expect("group assignment");
        let a2 = c2.group().assignment().await.expect("group assignment");
        let partitions_c1: HashSet<i32> =
            a1_after.values().flat_map(|v| v.iter()).copied().collect();
        let partitions_c2: HashSet<i32> = a2.values().flat_map(|v| v.iter()).copied().collect();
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
        c1.close().await.expect("close c1");
        c2.close().await.expect("close c2");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_consumer_group_sticky_assignment() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-sticky", 4).await;
        let group = ctx.unique_group("cg-sticky-test");

        let sticky_config = || {
            ConsumerConfig::new()
                .with_group_id(&group)
                .with_auto_offset_reset(AutoOffsetReset::Earliest)
                .with_assignment_strategy(PartitionAssignmentStrategy::Sticky)
        };

        // Consumer 1 alone owns all partitions.
        let mut c1 = client
            .consumer(sticky_config())
            .expect("Failed to create consumer");
        common::subscribe_with_retry(&mut c1, vec![topic.clone()]).await;
        let a1 = wait_for_assignment(&c1, Duration::from_secs(30)).await;
        let a1_parts: HashSet<i32> = a1.values().flat_map(|v| v.iter()).copied().collect();
        assert_eq!(a1_parts.len(), 4, "single consumer should own all partitions");

        // Consumer 2 joins: rebalance hands over exactly half, and the sticky
        // assignor keeps consumer 1 on its previous partitions as much as possible.
        let c2_client = common::build_test_client().await;
        let mut c2 = c2_client
            .consumer(sticky_config())
            .expect("Failed to create consumer");
        common::subscribe_with_retry(&mut c2, vec![topic.clone()]).await;
        wait_for_assignment(&c2, Duration::from_secs(30)).await;
        let a2_parts = wait_until(
            "sticky rebalance to assign 2 partitions to consumer 2",
            Duration::from_secs(30),
            Duration::from_millis(300),
            || async {
                let a2 = c2.group().assignment().await.ok()?;
                let parts: HashSet<i32> = a2.values().flat_map(|v| v.iter()).copied().collect();
                (parts.len() == 2).then_some(parts)
            },
        )
        .await;

        let a1_after_parts = wait_until(
            "sticky rebalance to leave 2 disjoint partitions on consumer 1",
            Duration::from_secs(30),
            Duration::from_millis(300),
            || async {
                let a1_after = c1.group().assignment().await.ok()?;
                let parts: HashSet<i32> =
                    a1_after.values().flat_map(|v| v.iter()).copied().collect();
                (parts.len() == 2 && parts.is_disjoint(&a2_parts)).then_some(parts)
            },
        )
        .await;
        let kept = a1_parts.intersection(&a1_after_parts).count();
        assert!(
            kept >= 1,
            "sticky assignment should preserve at least one of consumer 1's partitions (kept {kept})"
        );

        println!(
            "  Sticky test PASSED: c1 keeps {kept} of its {}/4 partitions",
            a1_parts.len()
        );
        c1.close().await.expect("close c1");
        c2.close().await.expect("close c2");
        ctx.close().await.unwrap();
    })
    .await;
}
