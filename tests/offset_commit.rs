#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{TestContext, consumer_config, run_with_timeout, wait_for_assignment};
use kafka_client::AutoOffsetReset;
use std::time::Duration;
use tokio::time::sleep;

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_offset_commit() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-offset", 2).await;
        common::produce_messages(client, &topic, 5).await;

        let group = ctx.unique_group("cg-offset-test");
        let mut consumer = client
            .consumer(consumer_config(&group, AutoOffsetReset::Earliest))
            .expect("Failed to create consumer");
        common::subscribe_with_retry(&mut consumer, vec![topic.clone()]).await;

        let assignment = wait_for_assignment(&consumer, Duration::from_secs(30)).await;
        let total: usize = assignment.values().map(|v| v.len()).sum();
        println!("  Consumer joined group (partitions={})", total);

        let mut records = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while records.len() < 5 && tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let r = consumer
                .poll_timeout(remaining.min(Duration::from_millis(3000)))
                .await
                .unwrap();
            records.extend(r);
        }
        println!("  Consumed {} messages", records.len());

        sleep(Duration::from_secs(2)).await;
        consumer.offsets().commit().await.unwrap();
        println!("  Offset committed");

        assert!(records.len() >= 5, "Expected at least 5 messages");
        consumer.close().await.expect("close consumer");
        ctx.close().await.unwrap();
    })
    .await;
}
