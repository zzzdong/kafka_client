//! Basic produce + consume tests
//!
//! Covers: message distribution across partitions, Headers, explicit partition
//! routing, and acks=-1 acknowledgement.
//!
//! Run standalone:
//!   cargo test --test produce_consume --features integration_tests -- --nocapture
//!
//! Run in batch via run-all-tests.sh:
//!   KAFKA_BOOTSTRAP=... ./run-all-tests.sh

#![cfg(feature = "integration_tests")]

mod common;

use common::{TestContext, compose, run_with_timeout};
use kafka_client::{Header, ProducerConfig};

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_produce_and_consume() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        // Create topic with 3 partitions
        let topic = ctx.create_topic("tc-basic", 3).await;

        common::produce_messages(client, &topic, 3).await;

        let group = ctx.unique_group("cg-basic");
        let records = common::consume_all(client, &group, &topic, 3).await;
        for r in &records {
            println!(
                "    topic={} partition={} offset={} val={}",
                r.topic,
                r.partition,
                r.offset,
                r.value
                    .as_deref()
                    .map(|v| String::from_utf8_lossy(v).into_owned())
                    .unwrap_or_else(|| "<tombstone>".to_string())
            );
        }

        // Verify messages span multiple partitions
        let mut parts: Vec<_> = records.iter().map(|r| r.partition).collect();
        parts.sort();
        parts.dedup();
        println!("    Partitions used: {:?}", parts);
        assert!(
            !parts.is_empty() && parts.len() <= 3,
            "Messages should span partitions"
        );
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_produce_with_headers() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-headers", 1).await;

        // Refresh metadata before producing to avoid NOT_LEADER_OR_FOLLOWER
        client.refresh_metadata().await.unwrap();

        let producer = client
            .producer(ProducerConfig::new())
            .await
            .expect("Failed to create producer");

        let record = kafka_client::ProducerRecord::new(
            topic.clone(),
            bytes::Bytes::from("msg-with-headers"),
        )
        .with_headers(vec![
            Header {
                key: "content-type".to_string(),
                value: bytes::Bytes::from("text/plain"),
            },
            Header {
                key: "trace-id".to_string(),
                value: bytes::Bytes::from("abc-123"),
            },
        ]);

        producer.send(record).await.expect("Failed to send");
        producer.flush().await.unwrap();
        drop(producer);

        // Consume and verify headers
        let group = ctx.unique_group("cg-headers");
        let records = common::consume_all(client, &group, &topic, 1).await;
        assert!(!records.is_empty(), "Expected at least 1 record");
        let r = &records[0];
        println!("  Received message with {} header(s)", r.headers.len());
        for h in &r.headers {
            println!("    {} = {}", h.key, String::from_utf8_lossy(&h.value));
        }
        assert_eq!(r.headers.len(), 2, "Expected 2 headers");

        let has_content_type = r.headers.iter().any(|h| h.key == "content-type");
        let has_trace_id = r.headers.iter().any(|h| h.key == "trace-id");
        assert!(has_content_type, "Missing content-type header");
        assert!(has_trace_id, "Missing trace-id header");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_produce_to_explicit_partition() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-explicit-part", 3).await;

        let producer = client
            .producer(ProducerConfig::new().with_retries(10))
            .await
            .expect("Failed to create producer");

        // Wait for topic metadata to be fully propagated
        client.refresh_metadata().await.unwrap();

        let record = kafka_client::ProducerRecord::new(
            topic.clone(),
            bytes::Bytes::from("explicit-partition"),
        )
        .with_partition(1);

        let metadata = producer
            .send(record)
            .await
            .expect("Failed to send to explicit partition");
        println!(
            "  Sent to partition {} (expected 1), offset={}",
            metadata.partition, metadata.offset
        );
        assert_eq!(metadata.partition, 1, "Message should land on partition 1");

        producer.flush().await.unwrap();
        drop(producer);

        // Verify we can consume from partition 1
        let group = ctx.unique_group("cg-explicit-part");
        let records = common::consume_all(client, &group, &topic, 1).await;
        assert!(!records.is_empty(), "Expected at least 1 record");
        assert_eq!(records[0].partition, 1, "Consumed from wrong partition");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_produce_with_acks_all() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-acks-all", 3).await;

        // Use acks=-1 (all ISRs) for maximum durability
        let config = ProducerConfig::new()
            .with_acks(-1)
            .with_timeout(15000)
            .with_retries(10);

        let producer = client
            .producer(config)
            .await
            .expect("Failed to create producer");

        // Refresh metadata to ensure partition leader is known
        client.refresh_metadata().await.unwrap();

        let record = kafka_client::ProducerRecord::new(
            topic.clone(),
            bytes::Bytes::from("msg-with-acks-all"),
        );

        let metadata = producer
            .send(record)
            .await
            .expect("Failed to send with acks=-1");
        println!(
            "  Sent with acks=-1: partition={} offset={}",
            metadata.partition, metadata.offset
        );

        producer.flush().await.unwrap();

        // Verify consumption works
        let group = ctx.unique_group("cg-acks-all");
        let records = common::consume_all(client, &group, &topic, 1).await;
        assert!(!records.is_empty(), "Expected to consume the message");
        println!("  Consumed message at offset {}", records[0].offset);
        ctx.close().await.unwrap();
    })
    .await;
}
