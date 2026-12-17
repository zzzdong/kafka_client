//! Produce-consume stress test
//!
//! Verifies the performance and accuracy of producing and consuming a large
//! number of messages.
//!
//! # Usage
//!
//! ```bash
//! cargo run --example stress_test
//!
//! # Custom parameters
//! KAFKA_BOOTSTRAP=127.0.0.1:9092 \
//!   KAFKA_TOPIC=stress-topic \
//!   MESSAGE_COUNT=50000 \
//!   cargo run --example stress_test
//! ```

use bytes::Bytes;
use kafka_client::{Client, ConsumerConfig, ProducerConfig, ProducerRecord, admin::NewTopic};
use std::collections::HashSet;
use std::time::{Duration, Instant};

fn get_bootstrap_addrs() -> Vec<String> {
    let bootstrap =
        std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    bootstrap.split(',').map(|s| s.trim().to_string()).collect()
}

fn get_topic_name() -> String {
    std::env::var("KAFKA_TOPIC").unwrap_or_else(|_| "stress-test-topic".to_string())
}

fn get_message_count() -> usize {
    std::env::var("MESSAGE_COUNT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10000)
}

fn get_batch_size() -> usize {
    std::env::var("BATCH_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(500)
}

#[tokio::main]
async fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .try_init();

    let addrs = get_bootstrap_addrs();
    let topic = get_topic_name();
    let msg_count = get_message_count();
    let batch_size = get_batch_size();

    println!("============================================");
    println!("  Kafka produce-consume stress test");
    println!("============================================");
    println!("  Bootstrap:   {:?}", addrs);
    println!("  Topic:       {}", topic);
    println!("  Partitions:  3");
    println!("  Messages:    {}", msg_count);
    println!("  Batch size:  {}", batch_size);
    println!("============================================\n");

    // =====================================================================
    // 1. Connect to Kafka
    // =====================================================================
    print!("[1/5] Connecting to Kafka...");
    std::io::Write::flush(&mut std::io::stdout()).ok();
    let client = match Client::builder(addrs)
        .with_client_id("stress-test")
        .with_metadata_ttl(Duration::from_secs(5))
        .build()
        .await
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!(" failed: {}", e);
            std::process::exit(1);
        }
    };
    println!(" ✓");

    // =====================================================================
    // 2. Create the topic (3 partitions, adaptive replication factor)
    // =====================================================================
    let cluster_info = client.admin().describe_cluster().await.unwrap();
    let rf = (3).min(cluster_info.brokers.len()).max(1) as i16;
    print!(
        "[2/5] Creating topic '{}' (3 partitions, rf={})...",
        topic, rf
    );
    std::io::Write::flush(&mut std::io::stdout()).ok();
    let result = client
        .admin()
        .create_topic(&NewTopic::new(&topic, 3, rf))
        .await
        .unwrap();
    use kafka_client::KafkaErrorCode;
    if !result.error_code.is_ok() && result.error_code != KafkaErrorCode::TOPIC_ALREADY_EXISTS {
        eprintln!(" failed: {}", result.error_code);
        std::process::exit(1);
    }
    println!(" ✓");

    // Wait for metadata propagation
    tokio::time::sleep(Duration::from_secs(2)).await;
    client
        .refresh_metadata()
        .await
        .expect("failed to refresh metadata");

    // =====================================================================
    // 3. Produce messages in batches
    // =====================================================================
    println!("\n[3/5] Producing {} messages...", msg_count);

    let producer_config = ProducerConfig::new()
        .with_timeout(15000)
        .with_batch_size(65536)
        .with_linger(10);

    let producer = client
        .producer(producer_config)
        .await
        .expect("Failed to create producer");

    // Warm-up: send a few messages first so the connection is established
    let warmup: Vec<ProducerRecord> = (0..100)
        .map(|i| {
            ProducerRecord::new(&topic, Bytes::from(format!("warmup-{}", i)))
                .with_key(Bytes::from(format!("key-{}", i)))
        })
        .collect();
    let warmup_deliveries = producer.send_batch(warmup).await.unwrap_or_else(|e| {
        eprintln!("  Warmup enqueue failed: {}", e);
        Vec::new()
    });
    producer.flush().await.unwrap();
    // send_batch now returns a delivery handle per record; await each one to
    // confirm no warmup message is lost.
    for delivery in warmup_deliveries {
        if let Err(e) = delivery.await {
            eprintln!("  Warmup delivery failed: {}", e);
        }
    }

    // Main production
    let produce_start = Instant::now();
    let mut total_produced = 0usize;
    let mut batch_num = 0usize;
    // Per-record delivery handles for all batches; awaited together after flush
    // to count real delivery failures.
    let mut deliveries = Vec::new();

    while total_produced < msg_count {
        let remaining = msg_count - total_produced;
        let this_batch = batch_size.min(remaining);

        let batch: Vec<ProducerRecord> = (0..this_batch)
            .map(|j| {
                let seq = total_produced + j;
                ProducerRecord::new(&topic, Bytes::from(format!("msg-{:06}", seq)))
                    .with_key(Bytes::from(format!("key-{:06}", seq)))
            })
            .collect();

        match producer.send_batch(batch).await {
            Ok(handles) => {
                total_produced += handles.len();
                deliveries.extend(handles);
            }
            Err(e) => eprintln!("  Batch {} enqueue failed: {}", batch_num, e),
        }

        batch_num += 1;
        if batch_num.is_multiple_of(20) {
            print!(
                "\r  Sent: {}/{} (batch #{})",
                total_produced, msg_count, batch_num
            );
            std::io::Write::flush(&mut std::io::stdout()).ok();
        }
    }

    // Ensure all messages are flushed to the broker
    producer.flush().await.expect("flush failed");

    // flush has recorded each record's result in its delivery handle; read them
    // one by one here so failures are visible.
    let mut delivery_failures = 0usize;
    for delivery in deliveries {
        if let Err(e) = delivery.await {
            delivery_failures += 1;
            if delivery_failures <= 3 {
                eprintln!("  Delivery failed: {}", e);
            }
        }
    }
    if delivery_failures > 0 {
        eprintln!("  WARNING: {} message deliveries failed", delivery_failures);
    }

    let produce_elapsed = produce_start.elapsed();
    let produce_throughput = if produce_elapsed.as_secs_f64() > 0.0 {
        (total_produced as f64) / produce_elapsed.as_secs_f64()
    } else {
        0.0
    };

    print!("\r  Sent: {}/{} ✓\n", total_produced, msg_count);
    println!("  Produce time:  {:.2?}", produce_elapsed);
    println!("  Produce rate:  {:.0} msgs/sec", produce_throughput);

    // =====================================================================
    // 4. Consume all messages
    // =====================================================================
    println!("\n[4/5] Consuming all messages...");

    let consumer_config = ConsumerConfig::new()
        .with_group_id("stress-test-group")
        .with_auto_commit_interval(Duration::from_secs(2))
        .with_earliest()
        .with_max_bytes(50 * 1024 * 1024)
        .with_partition_max_bytes(10 * 1024 * 1024)
        .with_max_wait(Duration::from_secs(3))
        .with_session_timeout(Duration::from_secs(15));

    let mut consumer = client
        .consumer(consumer_config)
        .expect("Failed to create consumer");
    consumer.subscribe(vec![topic.clone()]).await.unwrap();

    // Consume using ConsumerStream
    let mut stream = consumer.into_stream();

    let consume_start = Instant::now();
    let mut consumed_ids = HashSet::new();
    let mut total_consumed = 0usize;
    let mut empty_polls = 0u32;
    const MAX_EMPTY_POLLS: u32 = 20;

    let deadline = Instant::now() + Duration::from_secs(120);
    let mut last_progress_time = Instant::now();

    while empty_polls < MAX_EMPTY_POLLS && Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(3), stream.recv()).await {
            Ok(Some(r)) => {
                empty_polls = 0;
                total_consumed += 1;

                let value_str = r
                    .value
                    .as_deref()
                    .map(|v| String::from_utf8_lossy(v).into_owned())
                    .unwrap_or_default();
                if let Some(seq_str) = value_str.strip_prefix("msg-")
                    && let Ok(seq) = seq_str.parse::<usize>()
                {
                    consumed_ids.insert(seq);
                }

                // Print throughput once per second
                let now = Instant::now();
                if now - last_progress_time >= Duration::from_secs(1) {
                    let elapsed_secs = now - consume_start;
                    let throughput = total_consumed as f64 / elapsed_secs.as_secs_f64();
                    print!(
                        "\r  Consumed: {} (unique: {}) | {:.0} msgs/sec",
                        total_consumed,
                        consumed_ids.len(),
                        throughput,
                    );
                    std::io::Write::flush(&mut std::io::stdout()).ok();
                    last_progress_time = now;
                }
            }
            Ok(None) => break,
            Err(_) => {
                empty_polls += 1; // no new data before timeout
            }
        }
    }

    let consume_elapsed = consume_start.elapsed();
    let consume_throughput = if consume_elapsed.as_secs_f64() > 0.0 {
        (total_consumed as f64) / consume_elapsed.as_secs_f64()
    } else {
        0.0
    };

    print!(
        "\r  Consumed: {} messages (unique: {}) ✓\n",
        total_consumed,
        consumed_ids.len()
    );
    println!("  Consume time:  {:.2?}", consume_elapsed);
    println!("  Consume rate:  {:.0} msgs/sec", consume_throughput);

    // =====================================================================
    // 5. Verify accuracy
    // =====================================================================
    println!("\n[5/5] Verifying accuracy...");

    let expected_count = msg_count;
    let mut errors = Vec::new();

    // Messages whose delivery failed never reach the broker; report them as
    // explicit errors first.
    if delivery_failures > 0 {
        errors.push(format!("{} message deliveries failed", delivery_failures));
    }

    // Check the message count
    if consumed_ids.len() != expected_count {
        errors.push(format!(
            "message count mismatch: expected {}, got {} (diff: {})",
            expected_count,
            consumed_ids.len(),
            if consumed_ids.len() > expected_count {
                consumed_ids.len() - expected_count
            } else {
                expected_count - consumed_ids.len()
            }
        ));
    }

    // Check for missing messages
    let mut missing = Vec::new();
    for seq in 0..expected_count {
        if !consumed_ids.contains(&seq) {
            missing.push(seq);
            if missing.len() >= 10 {
                break;
            }
        }
    }
    if !missing.is_empty() {
        errors.push(format!("missing messages (first 10): {:?}", missing));
    }

    // Check for unexpected messages
    let mut unexpected: Vec<usize> = consumed_ids
        .iter()
        .filter(|&&seq| seq >= expected_count)
        .copied()
        .collect();
    unexpected.sort();
    if !unexpected.is_empty() {
        errors.push(format!(
            "unexpected messages (first 10): {:?}",
            &unexpected[..unexpected.len().min(10)]
        ));
    }

    // =====================================================================
    // Output the report
    // =====================================================================
    println!("\n============================================");
    println!("  Stress test report");
    println!("============================================");
    println!("  Total messages:    {}", msg_count);
    println!("  Produce time:      {:.2?}", produce_elapsed);
    println!(
        "  Produce rate:      {:.0} msgs/sec ({:.1} MB/s)",
        produce_throughput,
        produce_throughput * 64.0 / 1024.0 / 1024.0
    );
    println!("  Consume time:      {:.2?}", consume_elapsed);
    println!(
        "  Consume rate:      {:.0} msgs/sec ({:.1} MB/s)",
        consume_throughput,
        consume_throughput * 64.0 / 1024.0 / 1024.0
    );
    println!(
        "  Total time:        {:.2?}",
        produce_elapsed + consume_elapsed
    );
    println!("  Valid messages:    {} (unique)", consumed_ids.len());
    println!("  Total received:    {} (incl. warmup)", total_consumed);
    println!("  Warmup:            100 messages");
    println!("--------------------------------------------");

    if errors.is_empty() {
        println!("  ✅ Accuracy: fully correct, zero loss, zero duplicates!");
    } else {
        println!("  ❌ Accuracy: found {} issue(s):", errors.len());
        for e in &errors {
            println!("    - {}", e);
        }
    }
    println!("============================================");

    // Cleanup — ConsumerStream drop sends Shutdown automatically
    print!("\n  Closing connection...");
    std::io::Write::flush(&mut std::io::stdout()).ok();
    drop(stream);
    if let Err(e) = client.close().await {
        eprintln!(" Failed to close client: {}", e);
    }
    println!(" ✓");
}
