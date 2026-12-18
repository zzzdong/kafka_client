#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{TestContext, run_with_timeout};

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_large_batch() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        let topic = ctx.create_topic("tc-large", 3).await;
        common::produce_messages(client, &topic, 100).await;

        let group = ctx.unique_group("cg-large");
        let records = common::consume_all(client, &group, &topic, 100).await;
        println!("  Consumed {} messages from '{}'", records.len(), topic);
        assert!(
            records.len() >= 100,
            "Expected at least 100, got {}",
            records.len()
        );
        ctx.close().await.unwrap();
    })
    .await;
}
