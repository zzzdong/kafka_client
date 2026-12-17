#![cfg(feature = "integration_tests")]

mod common;

use common::build_test_client;
use common::compose;
use std::time::{SystemTime, UNIX_EPOCH};

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX epoch")
        .as_nanos();
    format!("{prefix}-{nanos}")
}

#[tokio::test]
async fn test_produce_to_multiple_topics() {
    setup().await;
    let client = build_test_client().await;

    // Unique names and cleanup keep the test repeatable against a long-lived
    // broker (fixed names accumulate records across runs and break the exact
    // count assertions below).
    let topic_a = unique("tc-multi-a");
    let topic_b = unique("tc-multi-b");
    let group_a = unique("cg-multi-a");
    let group_b = unique("cg-multi-b");

    common::create_topic(&client, &topic_a, 2).await;
    common::create_topic(&client, &topic_b, 2).await;

    common::produce_messages(&client, &topic_a, 5).await;
    common::produce_messages(&client, &topic_b, 5).await;

    let ra = common::consume_all(&client, &group_a, &topic_a, 5).await;
    let rb = common::consume_all(&client, &group_b, &topic_b, 5).await;
    assert_eq!(ra.len(), 5);
    assert_eq!(rb.len(), 5);

    for topic in [&topic_a, &topic_b] {
        if let Err(e) = client.admin().delete_topic(topic).await {
            eprintln!("  cleanup: delete_topic({topic}) failed: {e}");
        }
    }
    client.close().await.unwrap();
}
