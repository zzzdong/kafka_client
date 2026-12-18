//! Consumer offset seek test
//!
//! Verifies that a consumer can manually seek to a specific offset and
//! re-consume historical messages. Requires a 3-broker cluster (consumer
//! groups need a coordinator).
//!
//! Run individually:
//!   cargo test --test consumer_seek --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{TestContext, compose, run_with_timeout, wait_for_assignment};
use kafka_client::{AutoOffsetReset, ConsumerConfig};
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::sleep;

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_consumer_seek_to_earliest() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        // Unique topic name per test run so repeated executions or leftover
        // broker state do not pollute the assertion set.
        let topic = ctx.create_topic("tc-seek", 2).await;
        common::produce_messages(client, &topic, 10).await;

        // Give metadata time to settle before consumer starts
        client.refresh_metadata().await.unwrap();

        let group_id = ctx.unique_group("cg-seek-test");
        let mut consumer = client
            .consumer(
                ConsumerConfig::new()
                    .with_group_id(&group_id)
                    .with_auto_commit(false)
                    .with_auto_offset_reset(AutoOffsetReset::Latest),
            )
            .expect("Failed to create consumer");

        common::subscribe_with_retry(&mut consumer, vec![topic.clone()]).await;

        let assignment = wait_for_assignment(&consumer, Duration::from_secs(30)).await;
        let total: usize = assignment.values().map(|v| v.len()).sum();
        println!(
            "  Consumer joined group (group={}, partitions={})",
            group_id, total
        );

        // Small extra delay so the reactor can resolve Latest offsets
        sleep(Duration::from_millis(500)).await;

        let records = consumer
            .poll_timeout(Duration::from_secs(3))
            .await
            .expect("First poll failed");
        println!(
            "  Latest consumer got {} messages (expected 0)",
            records.len()
        );
        // Latest consumer should ideally get 0 messages — if it got some
        // it means offset resolution is slow; fast-forward past them.
        if !records.is_empty() {
            let assignment = consumer
                .group()
                .assignment()
                .await
                .expect("group assignment");
            for (topic, partitions) in &assignment {
                for &p in partitions {
                    let max_offset = records
                        .iter()
                        .filter(|r| r.topic == *topic && r.partition == p)
                        .map(|r| r.offset)
                        .max()
                        .unwrap_or(0)
                        + 1;
                    consumer
                        .offsets()
                        .set(topic, p, max_offset)
                        .await
                        .expect("set offset");
                    println!("  Fast-forwarded {}/{} to offset {}", topic, p, max_offset);
                }
            }
            sleep(Duration::from_secs(1)).await;
            let empty = consumer
                .poll_timeout(Duration::from_secs(2))
                .await
                .expect("Second poll failed");
            println!("  After fast-forward: got {} messages", empty.len());
        }

        // Seek every assigned partition to offset 0.
        let assignment = consumer
            .group()
            .assignment()
            .await
            .expect("group assignment");
        for (t, partitions) in &assignment {
            for &p in partitions {
                consumer.offsets().set(t, p, 0).await.expect("set offset");
                println!("  Seeked {}/{} to offset 0", t, p);
            }
        }

        // Re-consume. We should observe all 10 produced messages (duplicates are
        // acceptable because records may already be buffered before the seek).
        let mut all = Vec::new();
        let consume_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while all.len() < 20 && tokio::time::Instant::now() < consume_deadline {
            let remaining = consume_deadline.saturating_duration_since(tokio::time::Instant::now());
            let records = consumer
                .poll_timeout(remaining.min(Duration::from_millis(3000)))
                .await
                .unwrap();
            let count = records.len();
            all.extend(records);
            if count > 0 {
                println!("  Poll returned {} messages (total: {})", count, all.len());
            }
        }

        println!("  Consumed {} messages after seek (expected 10)", all.len());
        // Fetching may return duplicates across partition boundaries or when
        // records were already buffered before the seek. The contract we assert
        // here is that every produced message is observable after seeking to
        // the earliest offset.
        let values: HashSet<_> = all
            .iter()
            .map(|r| {
                r.value
                    .as_deref()
                    .map(|v| String::from_utf8_lossy(v).into_owned())
                    .unwrap_or_else(|| "<tombstone>".to_string())
            })
            .collect();
        println!("  Unique messages after seek: {:?}", values);
        assert!(
            values.len() >= 10,
            "Expected at least 10 unique messages after seek, got {} unique from {} total: {:?}",
            values.len(),
            all.len(),
            values
        );
        for i in 0..10 {
            let expected = format!("msg-{}", i);
            assert!(
                values.contains(&expected),
                "Expected '{}' in consumed messages, got {:?}",
                expected,
                values
            );
        }
        consumer.close().await.expect("close consumer");
        ctx.close().await.unwrap();
    })
    .await;
}
