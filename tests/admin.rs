//! Admin API integration tests.
//!
//! Covers:
//! - Topics: create (including manual replica assignment) / describe / list / delete
//! - Cluster: describe_cluster / get_broker_config / describe_configs
//! - Consumer groups: list_groups / describe_groups / fetch_group_offsets /
//!   commit_offsets / reset_group_offsets / delete_group
//! - Error paths: unknown/missing topic, unknown group, partial commit failures,
//!   resetting an unknown topic, lag=None when ListOffsets fails, delete_records
//!   on an unknown partition
//!
//! Run standalone:
//!   cargo test --test admin --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{TestContext, compose, run_with_timeout, wait_until};
use kafka_client::admin::{GroupOffsetError, NewTopic, OffsetCommitSpec};
use kafka_client::{ConsumerConfig, KafkaErrorCode};
use std::time::Duration;

async fn setup() {
    compose::ensure(&compose::clusters::THREE_BROKER).await;
}

#[tokio::test]
async fn test_admin_topic_and_cluster_operations() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();

        // Cluster inspection.
        let cluster = admin.describe_cluster().await.expect("describe_cluster");
        assert!(!cluster.brokers.is_empty(), "expected at least one broker");
        assert!(
            cluster.brokers.iter().all(|b| !b.host.is_empty()),
            "broker host should be reported"
        );

        // Broker config query.
        // Diagnostic: surface the broker's actual DescribeConfigs response
        // for BROKER resources (empty name and broker id variants).
        match admin.describe_configs(4, "").await {
            Ok(entries) => {
                println!("  describe_configs(4, ''): {} entries", entries.len());
                for e in &entries {
                    println!("    {} = {:?}", e.name, e.value);
                }
            }
            Err(e) => println!("  describe_configs(4, '') failed: {e}"),
        }

        // KRaft only reports explicitly-set broker configs. The test clusters
        // set KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR explicitly: 3 for the
        // three-broker docker-compose cluster, 1 for the local/single-node
        // cluster. Assert the exact value against the cluster size instead of
        // a hard-coded constant.
        let expected_rf = if common::cluster_size() >= 3 { 3 } else { 1 };
        let rf = admin
            .get_broker_config("offsets.topic.replication.factor")
            .await
            .expect("get_broker_config should answer against a healthy broker");
        assert_eq!(
            rf,
            Some(expected_rf),
            "explicitly-set broker config offsets.topic.replication.factor should match \
             the test cluster size ({})",
            common::cluster_size()
        );
        println!("  offsets.topic.replication.factor = {rf:?}");
        println!(
            "  max.message.bytes = {:?} (may be Ok(None) when not explicitly set)",
            admin.get_broker_config("max.message.bytes").await
        );
        assert!(
            admin
                .get_broker_config("no.such.config.key")
                .await
                .expect("unknown key query should not fail")
                .is_none(),
            "unknown config key should return Ok(None)"
        );

        // Create with explicit replica assignments (exercises the
        // partition_index mapping). Realistic num_partitions/replication_factor
        // values are passed on purpose: create_topics must ignore them and send
        // num_partitions=-1, replication_factor=-1 as Kafka requires whenever
        // replica assignments are present.
        let assigned_topic = ctx.unique_topic("admin-assigned");
        let broker_id = cluster.brokers[0].id;
        let result = admin
            .create_topic(
                &NewTopic::new(assigned_topic.clone(), 1, 1)
                    .with_replica_assignments(vec![vec![broker_id]]),
            )
            .await
            .expect("create_topic with replica assignments");
        assert!(
            result.is_success() || result.already_exists(),
            "create topic with assignments failed: {}",
            result.error_code
        );
        common::wait_for_topic_ready(client, &assigned_topic, 1).await;
        let assigned = admin
            .describe_topics(std::slice::from_ref(&assigned_topic))
            .await
            .expect("describe assigned topic");
        assert_eq!(
            assigned[0].partitions.len(),
            1,
            "explicit replica assignment defines exactly one partition"
        );
        assert!(
            assigned[0].partitions[0].replicas.contains(&broker_id),
            "assigned partition must be hosted on the requested broker {broker_id}: {:?}",
            assigned[0].partitions[0].replicas
        );

        // Regular topic + describe + list + delete.
        let topic = ctx.unique_topic("admin-topic");
        let result = admin
            .create_topic(&NewTopic::new(topic.clone(), 3, 1))
            .await
            .expect("create_topic");
        assert!(result.is_success() || result.already_exists());
        common::wait_for_topic_ready(client, &topic, 3).await;

        let descriptions = admin
            .describe_topics(std::slice::from_ref(&topic))
            .await
            .expect("describe_topics");
        assert_eq!(descriptions.len(), 1);
        assert_eq!(descriptions[0].partitions.len(), 3);
        assert!(
            descriptions[0]
                .partitions
                .iter()
                .all(|p| !p.replicas.is_empty()),
            "each partition should report replicas"
        );
        assert!(
            descriptions[0].error_code.is_ok(),
            "existing topic should not report an error: {}",
            descriptions[0].error_code
        );

        // A missing topic is reported per topic instead of failing the call.
        let missing_topic = common::unique("admin-missing");
        let missing = admin
            .describe_topics(std::slice::from_ref(&missing_topic))
            .await
            .expect("describe_topics missing topic");
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].name, missing_topic);
        assert_eq!(
            missing[0].error_code,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            "missing topic should report UNKNOWN_TOPIC_OR_PARTITION"
        );
        assert!(
            missing[0].partitions.is_empty(),
            "missing topic should not report partitions"
        );

        let listed = admin.list_topics().await.expect("list_topics");
        assert!(
            listed.iter().any(|t| t.name == topic),
            "listed topics should include the created topic"
        );

        let deleted = admin
            .delete_topics(&[topic.clone(), assigned_topic])
            .await
            .expect("delete_topics");
        for r in deleted {
            assert!(r.is_success(), "delete {} failed: {}", r.name, r.error_code);
        }

        // Deleting a topic that does not exist must surface the broker error
        // per topic (not silently succeed and not fail the whole call).
        let missing_delete = common::unique("admin-delete-missing");
        let deleted_missing = admin
            .delete_topics(std::slice::from_ref(&missing_delete))
            .await
            .expect("delete_topics missing topic request");
        assert_eq!(deleted_missing.len(), 1);
        assert_eq!(deleted_missing[0].name, missing_delete);
        assert_eq!(
            deleted_missing[0].error_code,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            "deleting a missing topic should report UNKNOWN_TOPIC_OR_PARTITION: {:?}",
            deleted_missing[0]
        );
        assert!(!deleted_missing[0].is_success());

        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_admin_commit_and_fetch_offsets_roundtrip() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-commit");
        let topic = ctx.unique_topic("admin-offset-topic");

        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        let cached = client.metadata().get_topic(&topic).await;
        println!(
            "  topic metadata before commit: {:?}",
            cached.map(|t| (t.name, t.topic_id))
        );

        // On a fresh broker the group coordinator may still be initializing
        // (e.g. COORDINATOR_LOAD_IN_PROGRESS); retry only retriable broker
        // codes with a hard deadline so the first-request transient does not
        // make the test flaky.
        let commit_results = wait_until(
            "admin offset commit to be accepted",
            Duration::from_secs(15),
            Duration::from_millis(500),
            || async {
                let results = admin
                    .commit_offsets(
                        &group,
                        &[OffsetCommitSpec {
                            topic: topic.clone(),
                            partition: 0,
                            offset: 42,
                            metadata: Some("admin".to_string()),
                        }],
                    )
                    .await
                    .expect("admin commit_offsets");
                if results[0].error_code.is_ok() || !results[0].error_code.is_retriable() {
                    Some(results)
                } else {
                    eprintln!(
                        "  commit_offsets transient error {}; retrying",
                        results[0].error_code
                    );
                    None
                }
            },
        )
        .await;
        assert_eq!(commit_results.len(), 1);
        assert!(commit_results[0].error_code.is_ok());
        assert_eq!(commit_results[0].topic.as_deref(), Some(topic.as_str()));
        assert_eq!(commit_results[0].partition, 0);

        let offsets = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets");
        assert!(
            offsets.is_complete(),
            "no offset lookup errors expected: {:?}",
            offsets.errors
        );
        let fetched = offsets
            .iter()
            .find(|o| o.topic == topic && o.partition == 0)
            .unwrap_or_else(|| panic!("committed offset should be visible: {offsets:?}"));
        assert_eq!(fetched.committed_offset, 42);
        assert!(
            fetched.log_end_offset.is_some(),
            "high-watermark should be resolved for an existing topic"
        );
        assert!(
            fetched.lag.is_some(),
            "lag should be computed when both offsets are known"
        );

        ctx.close().await.unwrap();
    })
    .await;
}

/// Mixed commit: a valid partition succeeds, an unknown partition on a known
/// topic is rejected by the broker, and an unknown topic is reported locally
/// (`UNKNOWN_TOPIC_ID`) with its requested name preserved.
#[tokio::test]
async fn test_admin_commit_offsets_partial_failure_and_unknown_topic() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-partial");
        let topic = ctx.unique_topic("admin-partial-topic");
        let unknown_topic = common::unique("admin-unknown-topic");

        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        let results = admin
            .commit_offsets(
                &group,
                &[
                    OffsetCommitSpec {
                        topic: topic.clone(),
                        partition: 0,
                        offset: 5,
                        metadata: Some("ok".to_string()),
                    },
                    OffsetCommitSpec {
                        topic: topic.clone(),
                        partition: 99,
                        offset: 9,
                        metadata: None,
                    },
                    OffsetCommitSpec {
                        topic: unknown_topic.clone(),
                        partition: 0,
                        offset: 7,
                        metadata: None,
                    },
                ],
            )
            .await
            .expect("commit_offsets mixed request");
        assert_eq!(
            results.len(),
            3,
            "one result per requested partition: {results:?}"
        );

        let ok = results
            .iter()
            .find(|r| r.topic.as_deref() == Some(topic.as_str()) && r.partition == 0)
            .unwrap_or_else(|| panic!("valid partition result missing: {results:?}"));
        assert!(
            ok.error_code.is_ok(),
            "valid partition commit failed: {ok:?}"
        );

        let bad_partition = results
            .iter()
            .find(|r| r.topic.as_deref() == Some(topic.as_str()) && r.partition == 99)
            .unwrap_or_else(|| panic!("unknown partition result missing: {results:?}"));
        assert_eq!(
            bad_partition.error_code,
            KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
            "unknown partition should be rejected by the broker: {bad_partition:?}"
        );

        let unknown = results
            .iter()
            .find(|r| r.topic.as_deref() == Some(unknown_topic.as_str()) && r.partition == 0)
            .unwrap_or_else(|| panic!("unknown topic result missing: {results:?}"));
        assert_eq!(
            unknown.error_code,
            KafkaErrorCode::UNKNOWN_TOPIC_ID,
            "unknown topic should be reported locally: {unknown:?}"
        );
        assert_eq!(
            unknown.topic_id, None,
            "unknown topic must not be sent with a placeholder topic ID"
        );

        // The valid partition was committed even though the other two failed.
        let fetched = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets");
        assert!(
            fetched.is_complete(),
            "unexpected offset errors: {:?}",
            fetched.errors
        );
        assert_eq!(
            fetched.len(),
            1,
            "only the successful partition should be committed: {fetched:?}"
        );
        let offset = fetched
            .iter()
            .find(|o| o.topic == topic && o.partition == 0)
            .unwrap_or_else(|| panic!("committed offset missing: {fetched:?}"));
        assert_eq!(offset.committed_offset, 5);

        ctx.close().await.unwrap();
    })
    .await;
}

/// Resetting offsets for a topic that does not exist must not send nil-UUID
/// topics to the broker: every requested partition is reported locally as
/// `UNKNOWN_TOPIC_ID` with the requested topic name preserved.
#[tokio::test]
async fn test_admin_reset_group_offsets_unknown_topic() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-reset-unknown");
        let unknown_topic = common::unique("admin-reset-unknown-topic");

        let results = admin
            .reset_group_offsets(
                &group,
                &[(unknown_topic.clone(), 0, 7), (unknown_topic.clone(), 1, 9)],
            )
            .await
            .expect("reset_group_offsets unknown topic");
        assert_eq!(results.len(), 2);
        for (result, expected_partition) in results.iter().zip([0, 1]) {
            assert_eq!(
                result.topic.as_deref(),
                Some(unknown_topic.as_str()),
                "requested topic name must be preserved: {result:?}"
            );
            assert_eq!(result.topic_id, None);
            assert_eq!(result.partition, expected_partition);
            assert_eq!(result.error_code, KafkaErrorCode::UNKNOWN_TOPIC_ID);
        }

        // Nothing was sent to the broker, so nothing can have been committed.
        let fetched = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets after unknown-topic reset");
        assert!(
            fetched.is_empty(),
            "unknown-topic reset must not commit anything: {fetched:?}"
        );
        assert!(
            fetched.is_complete(),
            "unexpected offset errors: {:?}",
            fetched.errors
        );

        ctx.close().await.unwrap();
    })
    .await;
}

/// Fetching offsets for a group that has never committed anything is a normal
/// empty result, not an error and not a fabricated offset.
#[tokio::test]
async fn test_admin_fetch_group_offsets_empty_group() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-empty");

        let offsets = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets empty group");
        assert!(
            offsets.is_empty(),
            "an empty group should have no committed offsets: {offsets:?}"
        );
        assert!(
            offsets.errors.is_empty(),
            "empty group lookup should not report errors: {:?}",
            offsets.errors
        );
        assert!(offsets.is_complete());

        ctx.close().await.unwrap();
    })
    .await;
}

/// A stored committed offset of `-1` means "no committed offset": the entry is
/// still returned with the partition's high-watermark resolved, and `lag` is
/// `None` (never a negative or fabricated lag). The `ListOffsets` failure path
/// (`lag = None` plus a `LogEndOffset` error) is covered deterministically by
/// the unit test `resolve_group_offsets_records_log_end_failure_and_lag_semantics`,
/// because a healthy single-broker cluster cannot be made to fail `ListOffsets`
/// for an existing partition.
#[tokio::test]
async fn test_admin_fetch_group_offsets_negative_committed_offset_has_no_lag() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-negative-offset");
        let topic = ctx.unique_topic("admin-negative-offset-topic");

        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        let commit_results = admin
            .commit_offsets(
                &group,
                &[OffsetCommitSpec {
                    topic: topic.clone(),
                    partition: 0,
                    offset: -1,
                    metadata: None,
                }],
            )
            .await
            .expect("commit_offsets");
        println!("  commit(-1) results: {commit_results:?}");
        assert!(
            commit_results.iter().all(|r| r.error_code.is_ok()),
            "broker rejected committed_offset = -1: {commit_results:?}"
        );

        let offsets = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets");
        assert!(
            offsets.is_complete(),
            "unexpected offset errors: {:?}",
            offsets.errors
        );
        let offset = offsets
            .iter()
            .find(|o| o.topic == topic && o.partition == 0)
            .unwrap_or_else(|| panic!("committed offset entry missing: {offsets:?}"));
        assert_eq!(offset.committed_offset, -1);
        assert!(
            offset.log_end_offset.is_some(),
            "high-watermark should still resolve: {offset:?}"
        );
        assert_eq!(offset.lag, None, "a -1 offset has no lag");

        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_admin_group_lifecycle() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-lifecycle");
        let topic = ctx.unique_topic("admin-group-topic");

        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;
        common::produce_messages(client, &topic, 5).await;

        // Create the group with a real consumer and committed offsets.
        common::consume_all_timeout(client, &group, &topic, 5, Duration::from_secs(20)).await;

        // Ensure the group has committed offsets (auto-commit may not have
        // fired yet after a fast consume) by committing explicitly.
        //
        // The consumer has just left the group, and a simple commit
        // (generation -1) is only accepted once the coordinator has marked the
        // group Empty. Retry transient group-state errors until then.
        let commit_deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            let commit_results = admin
                .commit_offsets(
                    &group,
                    &[OffsetCommitSpec {
                        topic: topic.clone(),
                        partition: 0,
                        offset: 5,
                        metadata: None,
                    }],
                )
                .await
                .expect("admin commit_offsets request");
            if commit_results.iter().all(|r| r.error_code.is_ok()) {
                break;
            }
            let retryable = commit_results.iter().all(|r| {
                let code = r.error_code;
                code == KafkaErrorCode::UNKNOWN_MEMBER_ID
                    || code == KafkaErrorCode::ILLEGAL_GENERATION
                    || code == KafkaErrorCode::REBALANCE_IN_PROGRESS
                    || code == KafkaErrorCode::NOT_COORDINATOR
                    || code == KafkaErrorCode::COORDINATOR_NOT_AVAILABLE
                    || code == KafkaErrorCode::COORDINATOR_LOAD_IN_PROGRESS
            });
            if !retryable || std::time::Instant::now() > commit_deadline {
                panic!("commit_offsets reported failures: {commit_results:?}");
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // list_groups should eventually include it.
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            let groups = admin.list_groups().await.expect("list_groups");
            assert!(
                groups.is_complete(),
                "healthy cluster should report no broker errors: {:?}",
                groups.errors
            );
            if groups.iter().any(|g| g.group_id == group) {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("group {group} not listed by list_groups");
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // describe_groups returns the group with its committed offsets.
        let described = admin
            .describe_groups(std::slice::from_ref(&group))
            .await
            .expect("describe_groups");
        assert_eq!(described.len(), 1);
        assert_eq!(described[0].group_id, group);
        assert!(
            described[0].error_code.is_ok(),
            "existing group should not report an error: {}",
            described[0].error_code
        );
        assert!(
            described[0].error_message.is_none(),
            "successful description should carry no error message: {:?}",
            described[0].error_message
        );

        // An unknown group must be reported per group without hiding the
        // existing group's description.
        let missing_group = common::unique("admin-cg-missing");
        let mixed = admin
            .describe_groups(&[group.clone(), missing_group.clone()])
            .await
            .expect("describe_groups with an unknown group");
        assert_eq!(mixed.len(), 2, "both requested groups should be reported");
        let existing = mixed
            .iter()
            .find(|d| d.group_id == group)
            .expect("existing group entry missing");
        assert!(
            existing.error_code.is_ok(),
            "existing group should still be described: {:?}",
            existing.error_code
        );
        let unknown = mixed
            .iter()
            .find(|d| d.group_id == missing_group)
            .expect("unknown group entry missing");
        // Newer brokers report GROUP_ID_NOT_FOUND; older 3.9-era brokers
        // describe the unknown group as error-free with state "Dead".
        assert!(
            unknown.error_code == KafkaErrorCode::GROUP_ID_NOT_FOUND
                || (unknown.error_code.is_ok() && unknown.state == "Dead"),
            "unknown group should report GROUP_ID_NOT_FOUND (or Dead state): {unknown:?}"
        );
        assert!(unknown.members.is_empty());

        let offsets = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets");
        assert!(
            offsets.is_complete(),
            "no offset lookup errors expected: {:?}",
            offsets.errors
        );
        assert_eq!(
            offsets.len(),
            1,
            "one partition should have committed offsets"
        );
        assert!(
            offsets.iter().all(|o| o.log_end_offset.is_some()),
            "high-watermark should be resolved: {offsets:?}"
        );

        // delete_group after the consumer left.
        // The consumer left via LeaveGroup; the coordinator may need a moment
        // to mark the group empty before deletion is allowed.
        let delete_deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            match admin.delete_group(&group).await {
                Ok(()) => break,
                Err(e) if std::time::Instant::now() < delete_deadline => {
                    println!("  delete_group retry: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => panic!("delete_group failed: {e}"),
            }
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let groups = admin.list_groups().await.expect("list_groups");
            if !groups.iter().any(|g| g.group_id == group) {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("group {group} still listed after delete_group");
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_admin_config_alter_and_describe() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let topic = ctx.unique_topic("admin-config");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        admin
            .alter_topic_configs(&topic, &[("retention.ms".into(), "3600000".into())])
            .await
            .expect("alter_topic_configs");

        // AlterConfigs can return before every broker's metadata cache has
        // picked up the new topic config (observed on KRaft 4.2), so poll
        // instead of asserting on the first DescribeConfigs response.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let entries = admin
                .describe_configs(2, &topic)
                .await
                .expect("describe_configs");
            if entries
                .iter()
                .any(|c| c.name == "retention.ms" && c.value.as_deref() == Some("3600000"))
            {
                break;
            }
            if std::time::Instant::now() >= deadline {
                panic!("altered config should be visible: {entries:?}");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_admin_delete_records() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let topic = ctx.unique_topic("admin-delete-records");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;
        common::produce_messages(client, &topic, 5).await;

        // Partition 0 exists; partition 99 does not. The existing partition
        // must still be deleted while the unknown partition is reported
        // individually instead of aborting the whole call.
        let results = admin
            .delete_records(&topic, &[(0, -1), (99, -1)])
            .await
            .expect("delete_records");
        assert_eq!(results.len(), 2, "each requested partition needs a result");
        let ok = results
            .iter()
            .find(|r| r.partition == 0)
            .expect("partition 0 result missing");
        assert!(
            ok.error_code.is_ok(),
            "delete_records error: {}",
            ok.error_code
        );
        assert!(ok.error_message.is_none());
        let unknown = results
            .iter()
            .find(|r| r.partition == 99)
            .expect("partition 99 result missing");
        assert_eq!(
            unknown.error_code,
            KafkaErrorCode::LEADER_NOT_AVAILABLE,
            "unknown partition should be reported as LEADER_NOT_AVAILABLE: {unknown:?}"
        );
        assert_eq!(unknown.low_watermark, -1);
        assert!(
            unknown.error_message.is_some(),
            "local failures should carry a message: {unknown:?}"
        );

        // Records before the deletion point must be gone.
        let mut consumer = client
            .consumer(ConsumerConfig::new().with_earliest())
            .expect("Failed to create consumer");
        consumer.assign(topic.clone(), vec![0]).await.unwrap();
        let records = consumer
            .poll_timeout(Duration::from_secs(5))
            .await
            .expect("poll after delete");
        assert!(
            records.is_empty(),
            "deleted records should not be consumable (got {})",
            records.len()
        );

        ctx.close().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn test_admin_reset_group_offsets() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-reset");
        let topic = ctx.unique_topic("admin-reset-topic");
        common::create_topic(client, &topic, 1).await;
        common::wait_for_topic_ready(client, &topic, 1).await;

        let reset_results = admin
            .reset_group_offsets(&group, &[(topic.clone(), 0, 7)])
            .await
            .expect("reset_group_offsets");
        assert!(
            reset_results.iter().all(|r| r.error_code.is_ok()),
            "reset_group_offsets reported failures: {reset_results:?}"
        );
        let offsets = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets");
        assert!(
            offsets.is_complete(),
            "no offset lookup errors expected: {:?}",
            offsets.errors
        );
        assert!(
            offsets
                .iter()
                .any(|o| o.topic == topic && o.partition == 0 && o.committed_offset == 7),
            "reset offsets should be visible: {offsets:?}"
        );

        ctx.close().await.unwrap();
    })
    .await;
}

/// Regression guard for D-04: a fetched partition error must be surfaced, and
/// a topic ID that cannot be resolved must never turn into a synthetic
/// `unknown-<uuid>` topic.
///
/// The unit tests under `src/admin/` cover the response-extraction path
/// directly; this test exercises the live path and asserts that a normal
/// lookup is complete and that any error entry carries a real error code
/// instead of a placeholder topic name.
#[tokio::test]
async fn test_admin_fetch_group_offsets_reports_complete_results() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::new().await;
        let client = ctx.client();
        let admin = client.admin();
        let group = ctx.unique_group("admin-cg-offsets-check");
        let topic = ctx.unique_topic("admin-offsets-check-topic");

        common::create_topic(client, &topic, 2).await;
        common::wait_for_topic_ready(client, &topic, 2).await;

        let commit_results = admin
            .commit_offsets(
                &group,
                &[
                    OffsetCommitSpec {
                        topic: topic.clone(),
                        partition: 0,
                        offset: 3,
                        metadata: Some("p0".to_string()),
                    },
                    OffsetCommitSpec {
                        topic: topic.clone(),
                        partition: 1,
                        offset: 5,
                        metadata: None,
                    },
                ],
            )
            .await
            .expect("commit_offsets");
        assert_eq!(commit_results.len(), 2);
        assert!(
            commit_results.iter().all(|r| r.error_code.is_ok()),
            "commit_offsets reported failures: {commit_results:?}"
        );

        let offsets = admin
            .fetch_group_offsets(&group)
            .await
            .expect("fetch_group_offsets");
        assert!(
            offsets.is_complete(),
            "healthy fetch should not report errors: {:?}",
            offsets.errors
        );
        assert_eq!(offsets.len(), 2, "both partitions should be returned");
        for offset in offsets.iter() {
            assert_eq!(offset.topic, topic, "real topic name must be reported");
            assert!(
                !offset.topic.starts_with("unknown-"),
                "synthetic topic name must never be produced"
            );
            assert!(
                offset.log_end_offset.is_some(),
                "high-watermark should resolve for {offset:?}"
            );
        }
        for error in &offsets.errors {
            assert!(
                !matches!(error, GroupOffsetError::UnresolvedTopic { .. }),
                "topic ID should resolve through metadata: {error:?}"
            );
        }

        ctx.close().await.unwrap();
    })
    .await;
}
