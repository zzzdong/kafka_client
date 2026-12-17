//! Regression tests for nullable fields whose nullability starts at a later
//! version (classic and flexible wire formats).
//!
//! These lock in the derive rule that a `nullable_versions` range narrows when
//! `None` is encoded as null vs. as an empty/default value.

use bytes::BytesMut;
use kafka_client_protocol::{
    Message, MetadataRequest, MetadataRequestTopic, MetadataResponseBroker,
};

fn roundtrip<M: Message>(msg: &M, version: i16) -> M {
    let flexible = M::is_flexible_version(version);
    let mut buf = BytesMut::new();
    let expected_size = if flexible {
        msg.flexible_encode(&mut buf, version).unwrap();
        msg.flexible_size(version)
    } else {
        msg.encode(&mut buf, version).unwrap();
        msg.size(version)
    };
    assert_eq!(buf.len(), expected_size, "size mismatch at v{version}");
    let mut bytes = buf.freeze();
    let decoded = if flexible {
        M::flexible_decode(&mut bytes, version).unwrap()
    } else {
        M::decode(&mut bytes, version).unwrap()
    };
    assert!(bytes.is_empty(), "trailing bytes at v{version}");
    decoded
}

#[test]
fn metadata_request_topics_are_nullable_from_v1() {
    let with_topics = MetadataRequest {
        topics: Some(vec![MetadataRequestTopic {
            topic_id: uuid::Uuid::nil(),
            name: Some("orders".to_string()),
        }]),
        allow_auto_topic_creation: true,
        include_cluster_authorized_operations: false,
        include_topic_authorized_operations: false,
    };
    for version in [0i16, 1, 9] {
        assert_eq!(roundtrip(&with_topics, version), with_topics, "v{version}");
    }

    // v0 is not nullable: None is encoded as an empty array and decodes as
    // Some(empty) — matching Kafka's non-nullable array rule.
    let no_topics = MetadataRequest {
        topics: None,
        ..Default::default()
    };
    assert_eq!(
        roundtrip(&no_topics, 0).topics,
        Some(Vec::new()),
        "v0 must not carry a null marker for the non-nullable topics field"
    );
    // v1+ (classic) and flexible v9+ preserve null.
    assert_eq!(roundtrip(&no_topics, 1).topics, None);
    assert_eq!(roundtrip(&no_topics, 9).topics, None);
}

#[test]
fn metadata_request_topic_name_is_nullable_from_v10() {
    let named = MetadataRequestTopic {
        // topic_id only exists from v10; use nil so the roundtrip compares
        // equal across v0/v9/v10 while exercising the name field.
        topic_id: uuid::Uuid::nil(),
        name: Some("orders".to_string()),
    };
    for version in [0i16, 9, 10] {
        assert_eq!(roundtrip(&named, version), named, "v{version}");
    }

    // v0-9 are non-nullable: None becomes the empty string.
    let unnamed = MetadataRequestTopic {
        topic_id: uuid::Uuid::from_u128(1),
        name: None,
    };
    assert_eq!(
        roundtrip(&unnamed, 9).name,
        Some(String::new()),
        "v9 name is non-nullable"
    );
    assert_eq!(roundtrip(&unnamed, 10).name, None, "v10 name is nullable");
}

#[test]
fn metadata_broker_rack_is_absent_at_v0_and_nullable_from_v1() {
    let with_rack = MetadataResponseBroker {
        node_id: 1,
        host: "broker.example.com".to_string(),
        port: 9092,
        rack: Some("rack-a".to_string()),
    };
    // v0 has no rack field at all: the value is not encoded and decode yields
    // the field default (None).
    let decoded_v0 = roundtrip(&with_rack, 0);
    assert_eq!(decoded_v0.rack, None);
    assert_eq!((decoded_v0.node_id, decoded_v0.port), (1, 9092));

    for version in [1i16, 9, 10] {
        assert_eq!(roundtrip(&with_rack, version), with_rack, "v{version}");
    }

    let no_rack = MetadataResponseBroker {
        rack: None,
        ..with_rack.clone()
    };
    assert_eq!(roundtrip(&no_rack, 0).rack, None);
    assert_eq!(roundtrip(&no_rack, 1).rack, None);
    assert_eq!(roundtrip(&no_rack, 9).rack, None);
}
