#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{TestContext, run_with_timeout};

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_produce_to_multiple_topics() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();

        // Unique names and cleanup keep the test repeatable against a long-lived
        // broker (fixed names accumulate records across runs and break the exact
        // count assertions below).
        let topic_a = ctx.create_topic("tc-multi-a", 2).await;
        let topic_b = ctx.create_topic("tc-multi-b", 2).await;
        let group_a = ctx.unique_group("cg-multi-a");
        let group_b = ctx.unique_group("cg-multi-b");

        common::produce_messages(client, &topic_a, 5).await;
        common::produce_messages(client, &topic_b, 5).await;

        let ra = common::consume_all(client, &group_a, &topic_a, 5).await;
        let rb = common::consume_all(client, &group_b, &topic_b, 5).await;
        assert_eq!(ra.len(), 5);
        assert_eq!(rb.len(), 5);

        ctx.close().await.unwrap();
    })
    .await;
}
