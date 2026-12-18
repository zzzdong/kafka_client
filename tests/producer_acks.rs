//! Producer acks-level tests
//!
//! Verifies produce behavior under different acks settings:
//! - acks=0 (fire-and-forget): does not wait for acknowledgement and needs timeout protection
//! - acks=1 (leader): waits for the leader's acknowledgement
//! - acks=-1 (all): waits for all ISR acknowledgements
//!
//! Run standalone:
//!   cargo test --test producer_acks --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{TestContext, compose, run_with_timeout};
use kafka_client::{ProducerConfig, ProducerRecord};
use std::time::Duration;

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_producer_acks_zero() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-acks0", 1).await;

        // acks=0: fire-and-forget. The client must not wait for a broker
        // response (none is sent), so `send()` returns after the frame is written.
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            // acks=0 is incompatible with the idempotent producer (which forces
            // acks=-1), so disable idempotence explicitly.
            let config = ProducerConfig::new()
                .with_acks(0)
                .with_retries(5)
                .with_idempotence(false);
            let producer = client.producer(config).await?;

            client.refresh_metadata().await.unwrap();

            for i in 0..5 {
                let record =
                    ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("acks0-{}", i)));
                let metadata = producer.send(record).await?;
                assert_eq!(metadata.offset, -1, "acks=0 has no broker offset");
                println!(
                    "  acks=0 sent: partition={} offset={}",
                    metadata.partition, metadata.offset
                );
            }
            producer.flush().await?;
            drop(producer);

            // Verify messages are still persisted
            let group = ctx.unique_group("cg-acks0");
            let records = common::consume_all(client, &group, &topic, 5).await;
            println!(
                "  Consumed {} messages (expected 5) with acks=0",
                records.len()
            );
            assert!(records.len() >= 5);
            Ok::<_, kafka_client::KafkaError>(())
        })
        .await;

        result
            .expect("acks=0 send must not wait for a broker response")
            .expect("acks=0 produce failed");
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_producer_acks_one() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-acks1", 2).await;

        let config = ProducerConfig::new()
            .with_acks(1)
            .with_timeout(10000)
            .with_retries(10)
            .with_idempotence(false);
        let producer = client
            .producer(config)
            .await
            .expect("Failed to create producer");

        client.refresh_metadata().await.unwrap();

        for i in 0..5 {
            let record =
                ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("acks1-{}", i)));
            let metadata = producer
                .send(record)
                .await
                .expect("Failed to send with acks=1");
            println!(
                "  acks=1 sent: partition={} offset={}",
                metadata.partition, metadata.offset
            );
            assert!(
                metadata.offset >= 0,
                "Expected valid offset with acks=1, got {}",
                metadata.offset
            );
        }
        producer.flush().await.unwrap();
        drop(producer);

        let group = ctx.unique_group("cg-acks1");
        let records = common::consume_all(client, &group, &topic, 5).await;
        println!(
            "  Consumed {} messages (expected 5) with acks=1",
            records.len()
        );
        assert!(records.len() >= 5);
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_producer_acks_all() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-acks-all-2", 3).await;

        let config = ProducerConfig::new()
            .with_acks(-1)
            .with_timeout(15000)
            .with_retries(10);
        let producer = client
            .producer(config)
            .await
            .expect("Failed to create producer");

        client.refresh_metadata().await.unwrap();

        for i in 0..5 {
            let record =
                ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("acks-all-{}", i)));
            let metadata = producer
                .send(record)
                .await
                .expect("Failed to send with acks=-1");
            println!(
                "  acks=-1 sent: partition={} offset={}",
                metadata.partition, metadata.offset
            );
            assert!(
                metadata.offset >= 0,
                "Expected valid offset with acks=-1, got {}",
                metadata.offset
            );
        }
        producer.flush().await.unwrap();
        drop(producer);

        let group = ctx.unique_group("cg-acks-all-2");
        let records = common::consume_all(client, &group, &topic, 5).await;
        println!(
            "  Consumed {} messages (expected 5) with acks=-1",
            records.len()
        );
        assert!(records.len() >= 5);
        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_producer_batch_with_acks_all() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let topic = ctx.create_topic("tc-batch-acks-all", 3).await;

        // Batch send with acks=-1
        let config = ProducerConfig::new()
            .with_acks(-1)
            .with_timeout(15000)
            .with_retries(10);
        let producer = client
            .producer(config)
            .await
            .expect("Failed to create producer");

        client.refresh_metadata().await.unwrap();

        // Use individual send for each message to ensure reliable delivery
        for i in 0..20 {
            let record = ProducerRecord::new(
                topic.clone(),
                bytes::Bytes::from(format!("batch-acks-all-{}", i)),
            );
            producer
                .send(record)
                .await
                .expect("Failed to send in batch acks-all");
        }
        producer.flush().await.unwrap();
        drop(producer);

        let group = ctx.unique_group("cg-batch-acks-all");
        let consumed = common::consume_all(client, &group, &topic, 20).await;
        println!("  Batch acks=-1: sent 20, consumed {}", consumed.len());
        assert!(consumed.len() >= 20);
        ctx.close().await.unwrap();
    })
    .await;
}
