#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{TestContext, consumer_config, run_with_timeout, wait_for_assignment};
use kafka_client::AutoOffsetReset;
use std::time::Duration;

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_offset_reset_policies() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let earliest_topic = ctx.create_topic("tc-reset", 2).await;
        common::produce_messages(client, &earliest_topic, 5).await;

        {
            let group = ctx.unique_group("cg-earliest");
            let records = common::consume_all(client, &group, &earliest_topic, 5).await;
            println!(
                "  Earliest consumer: {} messages (expected >=5)",
                records.len()
            );
            assert!(
                records.len() >= 5,
                "Earliest should get at least 5 messages"
            );
        }

        let latest_topic = ctx.create_topic("tc-latest", 2).await;
        common::produce_messages(client, &latest_topic, 3).await;

        let group = ctx.unique_group("cg-latest-test");
        let mut consumer = client
            .consumer(consumer_config(&group, AutoOffsetReset::Latest))
            .expect("Failed to create consumer");
        consumer
            .subscribe(vec![latest_topic.clone()])
            .await
            .unwrap();

        wait_for_assignment(&consumer, Duration::from_secs(30)).await;

        let mut records = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let r = consumer
                .poll_timeout(remaining.min(Duration::from_millis(3000)))
                .await
                .unwrap();
            if r.is_empty() {
                break;
            }
            records.extend(r);
        }
        println!("  Latest consumer: {} messages (may be 0)", records.len());
        consumer.close().await.expect("close consumer");
        ctx.close().await.unwrap();
    })
    .await;
}
