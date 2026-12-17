//! Kafka 协议定义
//!
//! 包含 Kafka 协议的具体定义，由 codegen 生成，随 Kafka 版本更新
#![allow(unused)]

pub mod api;
pub mod version;

// 重新导出生成的 API 结构体
pub use api::*;

// 导出常用消息的内联子类型，避免外部模块引用私有子模块
pub use api::consumer_protocol_assignment::{ConsumerProtocolAssignment, TopicPartition};
pub use api::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
pub use api::fetch_response::{FetchResponse, FetchableTopicResponse, PartitionData};
pub use api::find_coordinator_request::FindCoordinatorRequest;
pub use api::find_coordinator_response::FindCoordinatorResponse;
pub use api::heartbeat_request::HeartbeatRequest;
pub use api::heartbeat_response::HeartbeatResponse;
pub use api::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
pub use api::join_group_response::JoinGroupResponse;
pub use api::leave_group_request::{LeaveGroupRequest, MemberIdentity};
pub use api::leave_group_response::LeaveGroupResponse;
pub use api::list_offsets_request::{ListOffsetsPartition, ListOffsetsRequest, ListOffsetsTopic};
pub use api::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsResponse, ListOffsetsTopicResponse,
};
pub use api::metadata_request::{MetadataRequest, MetadataRequestTopic};
pub use api::metadata_response::{
    MetadataResponse, MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
pub use api::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
pub use api::offset_commit_response::{
    OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
pub use api::offset_fetch_request::{
    OffsetFetchRequest, OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
pub use api::offset_fetch_response::{
    OffsetFetchResponse, OffsetFetchResponseGroup, OffsetFetchResponsePartition,
    OffsetFetchResponsePartitions, OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
pub use api::produce_request::{PartitionProduceData, ProduceRequest, TopicProduceData};
pub use api::produce_response::{PartitionProduceResponse, ProduceResponse, TopicProduceResponse};
pub use api::sync_group_request::{SyncGroupRequest, SyncGroupRequestAssignment};
pub use api::sync_group_response::SyncGroupResponse;

// 重新导出 version
pub use version::{VersionRange, versions};

// 重新导出 core 中的核心类型（方便用户使用）
pub use kafka_client_protocol_core::{
    KafkaErrorCode, KafkaMessage, Message, ProtocolError, Record, RecordBatch, Request, Response,
};

// 重新导出结构化协议头（header + body 分开编解码的 API 使用）
pub use kafka_client_protocol_core::header::{
    RequestHeader, RequestHeaderV1, RequestHeaderV2, ResponseHeader, ResponseHeaderV0,
    ResponseHeaderV1, TaggedField,
};

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_client_protocol_core::bytes::{Bytes, BytesMut};

    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(
        api_key = 999,
        msg_type = "request",
        valid_versions = "0-1",
        flexible_versions = "1+"
    )]
    struct DefaultProbe {
        #[kafka(versions = "0+")]
        a: i32,
        #[kafka(versions = "1+", default = -1)]
        b: i32,
        #[kafka(versions = "1+", default = true)]
        flag: bool,
    }

    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(
        api_key = 998,
        msg_type = "request",
        valid_versions = "0-1",
        flexible_versions = "1+"
    )]
    struct NullableProbe {
        #[kafka(versions = "0+", nullable_versions = "0+")]
        s: Option<String>,
    }

    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(
        api_key = 997,
        msg_type = "request",
        valid_versions = "0+",
        flexible_versions = "0+"
    )]
    struct TaggedProbe {
        #[kafka(versions = "0+")]
        id: i32,
        #[kafka(versions = "0+", tag = 0, tagged_versions = "0+")]
        note: String,
    }

    #[test]
    fn defaults_apply_for_older_versions() {
        let mut body = Bytes::from_static(&[0, 0, 0, 7]);
        let decoded = <DefaultProbe as Message>::decode(&mut body, 0).unwrap();
        assert_eq!(decoded.a, 7);
        assert_eq!(decoded.b, -1, "default = -1 must survive derive parsing");
        assert!(decoded.flag, "default = true must survive derive parsing");
    }

    #[test]
    fn defaults_do_not_override_present_versions() {
        let mut body = Bytes::from_static(&[0, 0, 0, 7, 0, 0, 0, 9, 1]);
        let decoded = <DefaultProbe as Message>::decode(&mut body, 1).unwrap();
        assert_eq!(decoded.b, 9);
        assert!(decoded.flag);
    }

    #[test]
    fn legacy_nullable_string_uses_int16_length() {
        let mut null = Bytes::from_static(&[0xFF, 0xFF]);
        assert_eq!(
            <NullableProbe as Message>::decode(&mut null, 0).unwrap().s,
            None
        );

        let mut value = Bytes::from_static(&[0x00, 0x03, b'a', b'b', b'c']);
        assert_eq!(
            <NullableProbe as Message>::decode(&mut value, 0)
                .unwrap()
                .s
                .as_deref(),
            Some("abc")
        );
    }

    #[test]
    fn tagged_field_uses_raw_length_prefix() {
        let probe = TaggedProbe {
            id: 7,
            note: "hello".to_string(),
        };
        let mut buf = BytesMut::new();
        probe.flexible_encode(&mut buf, 0).unwrap();

        // id(4) | tag-count(1) | tag(1) | len(1) | compact-string(1+5)
        assert_eq!(
            &buf[..],
            &[
                0, 0, 0, 7, 0x01, 0x00, 0x06, 0x06, b'h', b'e', b'l', b'l', b'o'
            ]
        );
        assert_eq!(probe.flexible_size(0), buf.len());

        // Decode restores tagged fields from their own compact wire format.
        let mut bytes = buf.freeze();
        let decoded = TaggedProbe::flexible_decode(&mut bytes, 0).unwrap();
        assert_eq!(decoded, probe);
        assert!(bytes.is_empty());

        // A protocol-default tagged field (empty string) is omitted entirely.
        let empty = TaggedProbe {
            id: 7,
            note: String::new(),
        };
        let mut buf = BytesMut::new();
        empty.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0, 0, 0, 7, 0x00]);
        assert_eq!(empty.flexible_size(0), buf.len());
        let mut bytes = buf.freeze();
        assert_eq!(TaggedProbe::flexible_decode(&mut bytes, 0).unwrap(), empty);

        // Unknown tags are skipped; known tags are still restored.
        let with_unknown = [
            0, 0, 0, 7,    // id
            0x02, // two tagged fields
            0x00, 0x06, 0x06, b'h', b'e', b'l', b'l', b'o', // tag 0 = note
            0x05, 0x01, 0xAA, // unknown tag 5, 1 byte payload
        ];
        let mut bytes = Bytes::copy_from_slice(&with_unknown);
        assert_eq!(
            TaggedProbe::flexible_decode(&mut bytes, 0).unwrap(),
            TaggedProbe {
                id: 7,
                note: "hello".to_string()
            }
        );
        assert!(bytes.is_empty());

        // A known tag whose payload has trailing bytes is rejected.
        let trailing = [
            0, 0, 0, 7,    // id
            0x01, // one tagged field
            0x00, 0x07, 0x06, b'h', b'e', b'l', b'l', b'o', 0x00, // tag 0 + extra byte
        ];
        let mut bytes = Bytes::copy_from_slice(&trailing);
        assert!(TaggedProbe::flexible_decode(&mut bytes, 0).is_err());
    }

    // ========================================================================
    // P-04: Option<T> / nullable field encode-size-decode symmetry
    // ========================================================================

    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(versions = "0+")]
    struct EndpointProbe {
        #[kafka(versions = "0+")]
        host: String,
        #[kafka(versions = "0+")]
        port: u16,
    }

    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(
        api_key = 996,
        msg_type = "request",
        valid_versions = "0-1",
        flexible_versions = "1+"
    )]
    struct NullableFieldsProbe {
        #[kafka(versions = "0+", nullable_versions = "0+")]
        name: Option<String>,
        #[kafka(versions = "0+", nullable_versions = "0+")]
        payload: Option<Bytes>,
        #[kafka(versions = "0+", nullable_versions = "0+")]
        ids: Option<Vec<i32>>,
        #[kafka(versions = "0+", nullable_versions = "0+")]
        endpoint: Option<EndpointProbe>,
        #[kafka(versions = "0+")]
        tail: i32,
    }

    /// `Option<struct>` without an explicit `nullable_versions`: derive treats
    /// `Option` fields as nullable at every version.
    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(
        api_key = 995,
        msg_type = "request",
        valid_versions = "0+",
        flexible_versions = "0+"
    )]
    struct OptionStructNoVersionsProbe {
        #[kafka(versions = "0+")]
        endpoint: Option<EndpointProbe>,
    }

    /// A field that only became nullable in v1: v0 must use the plain wire
    /// format and encode `None` as the empty/default value.
    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(
        api_key = 994,
        msg_type = "request",
        valid_versions = "0-1",
        flexible_versions = "1+"
    )]
    struct NullableSinceV1Probe {
        #[kafka(versions = "0+", nullable_versions = "1+")]
        name: Option<String>,
        #[kafka(versions = "0+", nullable_versions = "1+")]
        ids: Option<Vec<i32>>,
        #[kafka(versions = "0+")]
        tail: i32,
    }

    /// Assert that `size`/`flexible_size` always matches the encoded length.
    fn assert_size_matches_encoding<T: Message + std::fmt::Debug>(value: &T, version: i16) {
        let mut buf = BytesMut::new();
        value.encode(&mut buf, version).unwrap();
        assert_eq!(
            value.size(version),
            buf.len(),
            "{} standard size != encoded length at v{}",
            T::type_name(),
            version
        );
        let decoded = T::decode(&mut buf.freeze(), version).unwrap();
        assert_eq!(&decoded, value, "{} standard roundtrip", T::type_name());

        let mut buf = BytesMut::new();
        value.flexible_encode(&mut buf, version).unwrap();
        assert_eq!(
            value.flexible_size(version),
            buf.len(),
            "{} flexible size != encoded length at v{}",
            T::type_name(),
            version
        );
        let decoded = T::flexible_decode(&mut buf.freeze(), version).unwrap();
        assert_eq!(&decoded, value, "{} flexible roundtrip", T::type_name());
    }

    fn nullable_probe(
        name: Option<&str>,
        payload: Option<&[u8]>,
        ids: Option<Vec<i32>>,
        endpoint: Option<EndpointProbe>,
    ) -> NullableFieldsProbe {
        NullableFieldsProbe {
            name: name.map(str::to_string),
            payload: payload.map(Bytes::copy_from_slice),
            ids,
            endpoint,
            tail: 9,
        }
    }

    #[test]
    fn nullable_fields_roundtrip_and_size_match() {
        let endpoint = EndpointProbe {
            host: "example.org".to_string(),
            port: 9092,
        };
        let values = [
            nullable_probe(None, None, None, None),
            nullable_probe(Some(""), Some(b""), Some(vec![]), Some(endpoint.clone())),
            nullable_probe(
                Some("probe"),
                Some(b"payload"),
                Some(vec![1, -2, 3]),
                Some(endpoint),
            ),
            nullable_probe(Some("only-name"), None, None, None),
        ];
        for value in &values {
            // v0 = classic format, v1 = flexible format.
            assert_size_matches_encoding(value, 0);
            assert_size_matches_encoding(value, 1);
        }
    }

    #[test]
    fn classic_nullable_field_wire_format() {
        let all_null = nullable_probe(None, None, None, None);
        let mut buf = BytesMut::new();
        all_null.encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            &[
                0xFF, 0xFF, // name: null (INT16 -1)
                0xFF, 0xFF, 0xFF, 0xFF, // payload: null (INT32 -1)
                0xFF, 0xFF, 0xFF, 0xFF, // ids: null (INT32 -1)
                0xFF, 0xFF, 0xFF, 0xFF, // endpoint: null (INT32 -1)
                0, 0, 0, 9, // tail
            ]
        );
        assert_eq!(all_null.size(0), buf.len());

        // Empty values are encoded as non-null zero-length values, never as -1.
        let endpoint = EndpointProbe {
            host: String::new(),
            port: 0,
        };
        let empty = nullable_probe(Some(""), Some(b""), Some(vec![]), Some(endpoint));
        let mut buf = BytesMut::new();
        empty.encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            &[
                0, 0, // name: empty string
                0, 0, 0, 0, // payload: empty bytes
                0, 0, 0, 0, // ids: empty array
                // endpoint: nullable struct envelope = INT32 length + payload
                0, 0, 0, 4, // payload length (host i16 len + port u16)
                0, 0, // host: empty string (INT16 len)
                0, 0, // port
                0, 0, 0, 9, // tail
            ]
        );
        assert_eq!(empty.size(0), buf.len());
    }

    #[test]
    fn flexible_nullable_field_wire_format() {
        let all_null = nullable_probe(None, None, None, None);
        let mut buf = BytesMut::new();
        all_null.flexible_encode(&mut buf, 1).unwrap();
        assert_eq!(
            &buf[..],
            &[
                0x00, // name: varint(0)
                0x00, // payload: varint(0)
                0x00, // ids: varint(0)
                0xFF, // endpoint: Kafka compact nullable struct null marker (-1)
                0, 0, 0, 9,    // tail
                0x00, // empty tagged-field section
            ]
        );
        assert_eq!(all_null.flexible_size(1), buf.len());

        let endpoint = EndpointProbe {
            host: "h".to_string(),
            port: 1,
        };
        let some = nullable_probe(Some(""), Some(b""), Some(vec![]), Some(endpoint));
        let mut buf = BytesMut::new();
        some.flexible_encode(&mut buf, 1).unwrap();
        assert_eq!(
            &buf[..],
            &[
                0x01, // name: varint(0 + 1) = empty compact string
                0x01, // payload: varint(0 + 1) = empty compact bytes
                0x01, // ids: varint(0 + 1) = empty compact array
                0x01, // endpoint: Kafka compact nullable struct present marker
                0x02, b'h', // host: varint(1 + 1) + "h"
                0, 1,    // port
                0x00, // endpoint's empty tagged-field section
                0, 0, 0, 9,    // tail
                0x00, // empty tagged-field section
            ]
        );
        assert_eq!(some.flexible_size(1), buf.len());
    }

    #[test]
    fn option_struct_without_nullable_versions_uses_byte_marker() {
        // The Kafka compact nullable struct marker is emitted even without
        // `nullable_versions`; `Option` fields are nullable by default.
        let none = OptionStructNoVersionsProbe { endpoint: None };
        assert_size_matches_encoding(&none, 0);
        let mut buf = BytesMut::new();
        none.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0xFF, 0x00]);

        let some = OptionStructNoVersionsProbe {
            endpoint: Some(EndpointProbe {
                host: "host".to_string(),
                port: 2,
            }),
        };
        assert_size_matches_encoding(&some, 0);
        let mut buf = BytesMut::new();
        some.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            &[
                0x01, // present marker
                0x05, b'h', b'o', b's', b't', // compact string "host"
                0, 2,    // port
                0x00, // inner tagged-field section
                0x00, // outer tagged-field section
            ]
        );
    }

    #[test]
    fn nullable_versions_only_apply_from_that_version() {
        let endpoint_probe = NullableSinceV1Probe {
            name: Some("n".to_string()),
            ids: Some(vec![1]),
            tail: 7,
        };
        // v0 (classic, not nullable): plain string/array wire format.
        assert_size_matches_encoding(&endpoint_probe, 0);
        let mut buf = BytesMut::new();
        endpoint_probe.encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0, 1, b'n', 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 7]);

        // v1 (flexible, nullable): varint lengths and null markers.
        let null = NullableSinceV1Probe {
            name: None,
            ids: None,
            tail: 7,
        };
        assert_size_matches_encoding(&null, 1);
        let mut buf = BytesMut::new();
        null.flexible_encode(&mut buf, 1).unwrap();
        assert_eq!(&buf[..], &[0x00, 0x00, 0, 0, 0, 7, 0x00]);

        // v0 with None must encode the empty/default value, not a null marker.
        let null = NullableSinceV1Probe {
            name: None,
            ids: None,
            tail: 7,
        };
        let mut buf = BytesMut::new();
        null.encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0, 0, 0, 0, 0, 0, 0, 0, 0, 7]);
        assert_eq!(null.size(0), buf.len());
        // At v0 the field is not nullable on the wire, so null decodes as the
        // empty default value rather than `None`.
        let decoded = NullableSinceV1Probe::decode(&mut buf.freeze(), 0).unwrap();
        assert_eq!(decoded.name.as_deref(), Some(""));
        assert_eq!(decoded.ids, Some(vec![]));
        assert_eq!(decoded.tail, 7);
    }

    #[test]
    fn generated_messages_size_matches_encoding() {
        use crate::describe_configs_response::{
            DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
        };
        use crate::produce_request::{PartitionProduceData, ProduceRequest, TopicProduceData};

        fn assert_size_only<T: Message>(value: &T, version: i16) {
            let mut buf = BytesMut::new();
            value.encode(&mut buf, version).unwrap();
            assert_eq!(
                value.size(version),
                buf.len(),
                "{} standard size != encoded length at v{}",
                T::type_name(),
                version
            );
            let mut buf = BytesMut::new();
            value.flexible_encode(&mut buf, version).unwrap();
            assert_eq!(
                value.flexible_size(version),
                buf.len(),
                "{} flexible size != encoded length at v{}",
                T::type_name(),
                version
            );
        }

        let config = DescribeConfigsResponse {
            throttle_time_ms: 0,
            results: vec![DescribeConfigsResult {
                error_code: 0,
                error_message: None,
                resource_type: 4,
                resource_name: "t".to_string(),
                configs: vec![DescribeConfigsResourceResult {
                    name: "n".to_string(),
                    value: Some("v".to_string()),
                    read_only: false,
                    config_source: 4,
                    is_sensitive: false,
                    synonyms: vec![],
                    config_type: 2,
                    documentation: None,
                }],
            }],
        };
        // v4 is flexible for DescribeConfigs; roundtrip is covered by
        // tests/describe_configs_roundtrip.rs.
        assert_size_matches_encoding(&config, 4);

        let mut batch = RecordBatch::new(0);
        batch.add_record(Record::new(0, 0).with_value(Bytes::from_static(b"value")));
        let request = ProduceRequest {
            transactional_id: None,
            acks: -1,
            timeout_ms: 1000,
            topic_data: vec![TopicProduceData {
                name: "topic".to_string(),
                topic_id: uuid::Uuid::nil(),
                partition_data: vec![PartitionProduceData {
                    index: 0,
                    records: Some(batch),
                }],
            }],
        };
        // v3 = classic records (INT32 length), v9 = flexible records (varint).
        // (Decoded RecordBatch carries server-populated metadata such as CRC
        // and batch_length, so compare sizes and record payloads instead of
        // whole-struct equality.)
        assert_size_only(&request, 3);
        assert_size_only(&request, 9);

        let mut buf = BytesMut::new();
        request.flexible_encode(&mut buf, 9).unwrap();
        let decoded = ProduceRequest::flexible_decode(&mut buf.freeze(), 9).unwrap();
        assert_eq!(decoded.acks, -1);
        assert_eq!(decoded.topic_data.len(), 1);
        assert_eq!(decoded.topic_data[0].name, "topic");
        let records = decoded.topic_data[0].partition_data[0]
            .records
            .as_ref()
            .expect("batch present");
        assert_eq!(records.records.len(), 1);
        assert_eq!(
            records.records[0].value.as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[test]
    fn produce_request_roundtrips_compressed_batches() {
        use crate::produce_request::{PartitionProduceData, ProduceRequest, TopicProduceData};
        use kafka_client_protocol_core::CompressionType;

        for compression in [
            CompressionType::None,
            CompressionType::Gzip,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let mut batch = RecordBatch::new(0).with_compression(compression);
            batch.first_timestamp = 10;
            batch.max_timestamp = 10;
            for i in 0..4 {
                batch.add_record(
                    Record::new(i, 0)
                        .with_key(format!("key-{i}").into_bytes())
                        .with_value(format!("payload-{i}-").repeat(128).into_bytes()),
                );
            }
            let request = ProduceRequest {
                transactional_id: Some("txn".to_string()),
                acks: 1,
                timeout_ms: 500,
                topic_data: vec![TopicProduceData {
                    name: "topic".to_string(),
                    topic_id: uuid::Uuid::nil(),
                    partition_data: vec![PartitionProduceData {
                        index: 0,
                        records: Some(batch.clone()),
                    }],
                }],
            };

            // v3 = classic records (INT32 length); v9 = compact records (varint).
            for version in [3i16, 9i16] {
                let mut buf = BytesMut::new();
                let decoded = if version >= 9 {
                    request.flexible_encode(&mut buf, version).unwrap();
                    assert_eq!(request.flexible_size(version), buf.len());
                    ProduceRequest::flexible_decode(&mut buf.freeze(), version).unwrap()
                } else {
                    request.encode(&mut buf, version).unwrap();
                    assert_eq!(request.size(version), buf.len());
                    ProduceRequest::decode(&mut buf.freeze(), version).unwrap()
                };

                let decoded_batch = decoded.topic_data[0].partition_data[0]
                    .records
                    .as_ref()
                    .expect("batch present");
                assert_eq!(
                    decoded_batch.compression_type(),
                    compression,
                    "{compression:?} v{version}: attributes codec bits"
                );
                assert_eq!(decoded_batch.records_count, 4);
                assert_eq!(decoded_batch.records.len(), 4);
                for (got, want) in decoded_batch.records.iter().zip(&batch.records) {
                    assert_eq!(got.key, want.key);
                    assert_eq!(got.value, want.value);
                }
            }
        }
    }

    // ========================================================================
    // P-04: golden message bodies captured from Apache Kafka 4.4.0
    // ========================================================================

    /// Hex fixture from Kafka 4.4.0:
    /// `MessageUtil.toByteBufferAccessor(new ConsumerGroupHeartbeatResponseData()
    ///   .setThrottleTimeMs(0).setErrorCode((short) 0).setErrorMessage(null)
    ///   .setMemberId("member-1").setMemberEpoch(5).setHeartbeatIntervalMs(1000)
    ///   .setAssignment(null), (short) 0)`.
    ///
    /// This locks the derive's nullable-string (compact varint) and nullable
    /// struct (single signed byte marker, -1 = null) wire format to Kafka.
    const KAFKA_44_CGHB_NULL_ASSIGNMENT: &str =
        "00000000000000096d656d6265722d3100000005000003e8ff00";

    /// Same message with `assignment = Assignment{topic_partitions:
    /// [{topic_id: Uuid(1,2), partitions: [0,1,2]}]}`; the assignment field is
    /// encoded as marker byte `0x01` followed by the struct fields.
    const KAFKA_44_CGHB_WITH_ASSIGNMENT: &str = concat!(
        "00000000000000096d656d6265722d3100000005000003e8",
        "01020000000000000001000000000000000204000000000000000100000002000000",
    );

    fn kafka_hex(hex: &str) -> Vec<u8> {
        assert!(hex.len() % 2 == 0, "odd-length hex fixture");
        (0..hex.len())
            .step_by(2)
            .map(|offset| u8::from_str_radix(&hex[offset..offset + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn nullable_struct_message_matches_kafka_44_golden_bytes() {
        use crate::consumer_group_heartbeat_response as cghb;

        let base = cghb::ConsumerGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: None,
            member_id: Some("member-1".to_string()),
            member_epoch: 5,
            heartbeat_interval_ms: 1000,
            assignment: None,
        };

        // Encode: null assignment -> byte-identical to Kafka 4.4.
        let mut buf = BytesMut::new();
        base.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            kafka_hex(KAFKA_44_CGHB_NULL_ASSIGNMENT).as_slice()
        );
        assert_eq!(base.flexible_size(0), buf.len());

        // Decode: Kafka's null-assignment body yields `None`.
        let mut bytes = Bytes::from(kafka_hex(KAFKA_44_CGHB_NULL_ASSIGNMENT));
        let decoded = cghb::ConsumerGroupHeartbeatResponse::flexible_decode(&mut bytes, 0).unwrap();
        assert_eq!(decoded, base);

        // Encode: present assignment -> marker 0x01 + struct fields.
        let with_assignment = cghb::ConsumerGroupHeartbeatResponse {
            assignment: Some(cghb::Assignment {
                topic_partitions: vec![cghb::TopicPartitions {
                    topic_id: uuid::Uuid::from_u128((1u128 << 64) | 2),
                    partitions: vec![0, 1, 2],
                }],
            }),
            ..base.clone()
        };
        let mut buf = BytesMut::new();
        with_assignment.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            kafka_hex(KAFKA_44_CGHB_WITH_ASSIGNMENT).as_slice()
        );
        assert_eq!(with_assignment.flexible_size(0), buf.len());

        // Decode: Kafka's present-assignment body yields the struct back.
        let mut bytes = Bytes::from(kafka_hex(KAFKA_44_CGHB_WITH_ASSIGNMENT));
        let decoded = cghb::ConsumerGroupHeartbeatResponse::flexible_decode(&mut bytes, 0).unwrap();
        assert_eq!(decoded, with_assignment);
    }

    /// Golden `StreamsGroupHeartbeatRequest` bodies captured from Kafka 4.4.0.
    ///
    /// `UserEndpoint` is declared `nullableVersions: "0+"` in
    /// `protocol-definitions/StreamsGroupHeartbeatRequest.json`, but the
    /// generated Rust field has no `nullable_versions` attribute (the codegen's
    /// `can_be_nullable` check only covers scalar/nullable field types and
    /// inline structs, not referenced struct types). Derive now treats every
    /// `Option<T>` field as nullable by default, so the wire format still
    /// matches Kafka's single-byte nullable-struct marker (`0xFF` = null,
    /// `0x01` = present).
    const KAFKA_44_STREAMS_HEARTBEAT_NO_ENDPOINT: &str =
        "0267026d00000000000000000000ffffffffff00000000ff0000000000";
    const KAFKA_44_STREAMS_HEARTBEAT_ENDPOINT: &str =
        "0267026d00000000000000000000ffffffffff000000000105686f73740002000000000000";

    #[test]
    fn nullable_struct_without_attribute_matches_kafka_44_golden() {
        use crate::streams_group_heartbeat_request::{Endpoint, StreamsGroupHeartbeatRequest};

        let base = StreamsGroupHeartbeatRequest {
            group_id: "g".to_string(),
            member_id: "m".to_string(),
            member_epoch: 0,
            endpoint_information_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: -1,
            topology: None,
            active_tasks: None,
            standby_tasks: None,
            warmup_tasks: None,
            process_id: None,
            user_endpoint: None,
            client_tags: None,
            task_offsets: None,
            task_end_offsets: None,
            shutdown_application: false,
        };

        let mut buf = BytesMut::new();
        base.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            kafka_hex(KAFKA_44_STREAMS_HEARTBEAT_NO_ENDPOINT).as_slice()
        );
        assert_eq!(base.flexible_size(0), buf.len());

        let with_endpoint = StreamsGroupHeartbeatRequest {
            user_endpoint: Some(Endpoint {
                host: "host".to_string(),
                port: 2,
            }),
            ..base.clone()
        };
        let mut buf = BytesMut::new();
        with_endpoint.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(
            &buf[..],
            kafka_hex(KAFKA_44_STREAMS_HEARTBEAT_ENDPOINT).as_slice()
        );
        assert_eq!(with_endpoint.flexible_size(0), buf.len());

        let mut bytes = Bytes::from(kafka_hex(KAFKA_44_STREAMS_HEARTBEAT_NO_ENDPOINT));
        let decoded = StreamsGroupHeartbeatRequest::flexible_decode(&mut bytes, 0).unwrap();
        assert_eq!(decoded, base);
        let mut bytes = Bytes::from(kafka_hex(KAFKA_44_STREAMS_HEARTBEAT_ENDPOINT));
        let decoded = StreamsGroupHeartbeatRequest::flexible_decode(&mut bytes, 0).unwrap();
        assert_eq!(decoded, with_endpoint);
    }

    // ========================================================================
    // P-01 / M3 / B1: tagged fields (encode, size, decode, protocol defaults)
    // ========================================================================

    /// Assert flexible encoding matches a Kafka golden body byte-for-byte,
    /// `flexible_size` agrees, and decoding the golden yields `value`.
    fn assert_flexible_matches_golden<T: Message + std::fmt::Debug>(
        value: &T,
        version: i16,
        hex: &str,
        label: &str,
    ) {
        let expected = kafka_hex(hex);
        let mut buf = BytesMut::new();
        value.flexible_encode(&mut buf, version).unwrap();
        assert_eq!(
            &buf[..],
            expected.as_slice(),
            "{label}: flexible_encode must match Kafka 4.4"
        );
        assert_eq!(
            value.flexible_size(version),
            buf.len(),
            "{label}: flexible_size must equal encoded length"
        );
        let mut bytes = Bytes::from(expected);
        let decoded = T::flexible_decode(&mut bytes, version).unwrap();
        assert!(bytes.is_empty(), "{label}: trailing bytes after decode");
        assert_eq!(&decoded, value, "{label}: decode(golden)");
    }

    // Golden bodies captured from Kafka 4.4.0 (see TaggedGolden.java notes in
    // the task report): `MessageUtil.toByteBufferAccessor(msg, version)`.
    const KAFKA_44_SNAP_NONE: &str = "ffffffff7fffffff0100";
    const KAFKA_44_SNAP_X: &str = "ffffffff7fffffff010100020278";
    const KAFKA_44_FETCH_BASE: &str = "00000000000000007fffffff0000000000ffffffff01010100";
    const KAFKA_44_FETCH_X: &str = "00000000000000007fffffff0000000000ffffffff0101010100020278";
    const KAFKA_44_FETCH_STATE: &str =
        "00000000000000007fffffff0000000000ffffffff01010101010d00000001000000000000000200";
    const KAFKA_44_PART_HWMAX: &str =
        "00000000ffffffff0000000000000000ffffffffffffffffffffffff0000000000";
    const KAFKA_44_PART_HW0: &str =
        "00000000ffffffff0000000000000000ffffffffffffffffffffffff000000000101080000000000000000";
    const KAFKA_44_PART_DIR_HW0: &str = concat!(
        "00000000ffffffff0000000000000000ffffffffffffffffffffffff00000000020010000000000000",
        "0003000000000000000401080000000000000000",
    );
    const KAFKA_44_HB_NONE: &str = "00000000ffffffffffffffff0000000000000000000000";
    const KAFKA_44_HB_CORDONED: &str =
        "00000000ffffffffffffffff000000000000000000000101110200000000000000000000000000000000";
    const KAFKA_44_HB_OFFLINE: &str =
        "00000000ffffffffffffffff000000000000000000000100110200000000000000010000000000000002";
    const KAFKA_44_AV_EPOCH_NEG1: &str = "0000010000000000";
    const KAFKA_44_AV_EPOCH0: &str = "000001000000000101080000000000000000";
    const KAFKA_44_AV_ALL: &str =
        "0000010000000004000802026600000001000108000000000000000502080202660001000000030101";
    const KAFKA_44_FETCHRESP_PART_DEFAULT_TAGS: &str =
        "00000000000000000000000000640000000000000064000000000000000001ffffffff0000";
    const KAFKA_44_FETCHRESP_PART_TAGS: &str = concat!(
        "00000000000000000000000000640000000000000064000000000000000001ffffffff0003000d",
        "00000000000000000000000a000109000000010000000200020d00000000000000140000000300",
    );

    #[test]
    fn tagged_option_fields_match_kafka_44_golden() {
        use crate::broker_heartbeat_request::BrokerHeartbeatRequest;
        use crate::fetch_snapshot_request::FetchSnapshotRequest;

        // B1: FetchSnapshotRequest v0, cluster_id is tag 0 Option<String>.
        let snap_none = FetchSnapshotRequest {
            cluster_id: None,
            replica_id: -1,
            max_bytes: i32::MAX,
            topics: vec![],
        };
        assert_flexible_matches_golden(&snap_none, 0, KAFKA_44_SNAP_NONE, "snap-none");
        let snap_x = FetchSnapshotRequest {
            cluster_id: Some("x".to_string()),
            ..snap_none
        };
        assert_flexible_matches_golden(&snap_x, 0, KAFKA_44_SNAP_X, "snap-x");
        // Tag payload is the field's compact nullable string (`02 78`), not the
        // `Option<String>` envelope (`03` + ... or `uvint(len+1)` wrapper).
        assert_eq!(
            kafka_hex(KAFKA_44_SNAP_X)[9..],
            [0x01, 0x00, 0x02, 0x02, 0x78]
        );

        // B1: BrokerHeartbeatRequest v2, cordoned_log_dirs is tag 1
        // Option<Vec<Uuid>>; None omits the tag, Some writes compact array
        // (`02` + 16 zero bytes, payload length 17).
        let hb_none = BrokerHeartbeatRequest {
            broker_id: 0,
            broker_epoch: -1,
            current_metadata_offset: 0,
            want_fence: false,
            want_shut_down: false,
            offline_log_dirs: vec![],
            cordoned_log_dirs: None,
        };
        assert_flexible_matches_golden(&hb_none, 2, KAFKA_44_HB_NONE, "hb-none");
        let hb_cordoned = BrokerHeartbeatRequest {
            cordoned_log_dirs: Some(vec![uuid::Uuid::nil()]),
            ..hb_none.clone()
        };
        assert_flexible_matches_golden(&hb_cordoned, 2, KAFKA_44_HB_CORDONED, "hb-cordoned");
        let hb_offline = BrokerHeartbeatRequest {
            offline_log_dirs: vec![uuid::Uuid::from_u128((1u128 << 64) | 2)],
            ..hb_none
        };
        assert_flexible_matches_golden(&hb_offline, 2, KAFKA_44_HB_OFFLINE, "hb-offline");
    }

    fn fetch_request_probe(cluster_id: Option<&str>) -> crate::fetch_request::FetchRequest {
        use crate::fetch_request::{FetchRequest, ReplicaState};
        FetchRequest {
            cluster_id: cluster_id.map(str::to_string),
            replica_id: -1,
            replica_state: ReplicaState {
                replica_id: -1,
                replica_epoch: -1,
            },
            max_wait_ms: 0,
            min_bytes: 0,
            max_bytes: i32::MAX,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            topics: vec![],
            forgotten_topics_data: vec![],
            rack_id: String::new(),
        }
    }

    #[test]
    fn tagged_fields_in_fetch_request_match_kafka_44_golden() {
        use crate::fetch_request::ReplicaState;

        // cluster_id = None, replica_state = protocol default (-1, -1): both
        // tags omitted (`01 01 01 00` end of body).
        let base = fetch_request_probe(None);
        assert_flexible_matches_golden(&base, 18, KAFKA_44_FETCH_BASE, "fetch-base");

        // cluster_id = Some("x"): tag 0 payload = compact nullable string.
        let with_cluster = fetch_request_probe(Some("x"));
        assert_flexible_matches_golden(&with_cluster, 18, KAFKA_44_FETCH_X, "fetch-x");

        // replica_state = (1, 2): tag 1 payload = 4-byte id + 8-byte epoch +
        // inner empty tagged-field section (13 bytes).
        let mut with_state = fetch_request_probe(None);
        with_state.replica_state = ReplicaState {
            replica_id: 1,
            replica_epoch: 2,
        };
        assert_flexible_matches_golden(&with_state, 18, KAFKA_44_FETCH_STATE, "fetch-state");

        // Nested struct protocol default is (-1, -1), not Rust's (0, 0):
        // a value equal to the protocol default must omit the tag.
        let mut explicit_default_state = fetch_request_probe(None);
        explicit_default_state.replica_state = ReplicaState {
            replica_id: -1,
            replica_epoch: -1,
        };
        assert_flexible_matches_golden(
            &explicit_default_state,
            18,
            KAFKA_44_FETCH_BASE,
            "fetch-state-explicit-default",
        );
    }

    #[test]
    fn tagged_scalar_defaults_match_kafka_44_golden() {
        use crate::fetch_request::FetchPartition;
        use crate::fetch_response::{
            EpochEndOffset, LeaderIdAndEpoch as FetchLeaderIdAndEpoch, PartitionData,
            SnapshotId as FetchSnapshotId,
        };

        // --- FetchPartition v18: high_watermark protocol default is i64::MAX,
        // so i64::MAX omits tag 1 while 0 writes it.
        let hw_max = FetchPartition {
            partition: 0,
            current_leader_epoch: -1,
            fetch_offset: 0,
            last_fetched_epoch: -1,
            log_start_offset: -1,
            partition_max_bytes: 0,
            replica_directory_id: uuid::Uuid::nil(),
            high_watermark: i64::MAX,
        };
        assert_flexible_matches_golden(&hw_max, 18, KAFKA_44_PART_HWMAX, "part-hwmax");
        let hw_zero = FetchPartition {
            high_watermark: 0,
            ..hw_max.clone()
        };
        assert_flexible_matches_golden(&hw_zero, 18, KAFKA_44_PART_HW0, "part-hw0");
        let dir_and_hw = FetchPartition {
            replica_directory_id: uuid::Uuid::from_u128((3u128 << 64) | 4),
            ..hw_zero
        };
        assert_flexible_matches_golden(&dir_and_hw, 18, KAFKA_44_PART_DIR_HW0, "part-dir-hw0");

        // --- FetchResponse PartitionData v12: nested struct tags are omitted
        // when equal to their protocol defaults (-1, -1).
        let default_tags = PartitionData {
            partition_index: 0,
            error_code: 0,
            high_watermark: 100,
            last_stable_offset: 100,
            log_start_offset: 0,
            diverging_epoch: EpochEndOffset {
                epoch: -1,
                end_offset: -1,
            },
            current_leader: FetchLeaderIdAndEpoch {
                leader_id: -1,
                leader_epoch: -1,
            },
            snapshot_id: FetchSnapshotId {
                end_offset: -1,
                epoch: -1,
            },
            aborted_transactions: Some(vec![]),
            preferred_read_replica: -1,
            records: None,
        };
        assert_flexible_matches_golden(
            &default_tags,
            12,
            KAFKA_44_FETCHRESP_PART_DEFAULT_TAGS,
            "fetchresp-part-default-tags",
        );

        let some_tags = PartitionData {
            diverging_epoch: EpochEndOffset {
                epoch: 0,
                end_offset: 10,
            },
            current_leader: FetchLeaderIdAndEpoch {
                leader_id: 1,
                leader_epoch: 2,
            },
            snapshot_id: FetchSnapshotId {
                end_offset: 20,
                epoch: 3,
            },
            ..default_tags
        };
        assert_flexible_matches_golden(
            &some_tags,
            12,
            KAFKA_44_FETCHRESP_PART_TAGS,
            "fetchresp-part-tags",
        );
    }

    #[test]
    fn tagged_fields_roundtrip_and_decode_protocol_defaults() {
        use crate::api_versions_response::{
            ApiVersionsResponse, FinalizedFeatureKey, SupportedFeatureKey,
        };
        use crate::fetch_request::{FetchPartition, FetchRequest};

        // --- ApiVersionsResponse v3: finalized_features_epoch default is -1.
        let av_base = ApiVersionsResponse {
            error_code: 0,
            api_keys: vec![],
            throttle_time_ms: 0,
            supported_features: vec![],
            finalized_features_epoch: -1,
            finalized_features: vec![],
            zk_migration_ready: false,
        };
        // epoch = -1 equals the protocol default: tag 1 is omitted, and decode
        // of a body without tag 1 must restore -1 (not Rust's zero value 0).
        assert_flexible_matches_golden(&av_base, 3, KAFKA_44_AV_EPOCH_NEG1, "av-epoch-neg1");
        assert_eq!(av_base.finalized_features_epoch, -1);

        // epoch = 0 differs from the default: tag 1 must be written.
        let av_epoch0 = ApiVersionsResponse {
            finalized_features_epoch: 0,
            ..av_base.clone()
        };
        assert_flexible_matches_golden(&av_epoch0, 3, KAFKA_44_AV_EPOCH0, "av-epoch0");

        // All four tags present (supported features, epoch, finalized
        // features, zk migration ready).
        let av_all = ApiVersionsResponse {
            supported_features: vec![SupportedFeatureKey {
                name: "f".to_string(),
                min_version: 0,
                max_version: 1,
            }],
            finalized_features_epoch: 5,
            finalized_features: vec![FinalizedFeatureKey {
                name: "f".to_string(),
                max_version_level: 1,
                min_version_level: 0,
            }],
            zk_migration_ready: true,
            ..av_base
        };
        assert_flexible_matches_golden(&av_all, 3, KAFKA_44_AV_ALL, "av-all");

        // --- protocol_default(): tagged omission and old-version fallbacks use
        // protocol defaults, not Rust's all-zero Default.
        let part_default = FetchPartition::protocol_default();
        assert_eq!(part_default.high_watermark, i64::MAX);
        assert_eq!(part_default.current_leader_epoch, -1);
        assert_eq!(part_default.last_fetched_epoch, -1);
        assert_eq!(part_default.log_start_offset, -1);
        assert_eq!(part_default.replica_directory_id, uuid::Uuid::nil());

        let fetch_default = FetchRequest::protocol_default();
        assert_eq!(
            fetch_default.replica_state,
            crate::fetch_request::ReplicaState {
                replica_id: -1,
                replica_epoch: -1,
            }
        );
        assert_eq!(fetch_default.max_bytes, i32::MAX);
        assert_eq!(fetch_default.session_epoch, -1);
        assert_eq!(
            ApiVersionsResponse::protocol_default().finalized_features_epoch,
            -1
        );

        let pd_default = crate::fetch_response::PartitionData::protocol_default();
        assert_eq!(
            pd_default.diverging_epoch,
            crate::fetch_response::EpochEndOffset {
                epoch: -1,
                end_offset: -1,
            }
        );
        assert_eq!(
            pd_default.snapshot_id,
            crate::fetch_response::SnapshotId {
                end_offset: -1,
                epoch: -1,
            }
        );
    }

    // ========================================================================
    // M1: non-Option `encoded_as_bytes` (FetchSnapshotResponse.PartitionSnapshot)
    // ========================================================================

    /// Single-record batch (value `"payload"`, no key): 75 bytes.
    const KAFKA_44_SNAPSHOT_RECORDS: &str = concat!(
        "00000000000000000000003fffffffff02534a2eac00000000000000000000000003e800000000000003e8ff",
        "ffffffffffffffffffffffffff000000011a000000010e7061796c6f616400",
    );
    const KAFKA_44_SNAPSHOT_PARTITION: &str = concat!(
        "000000030000000000000000000a0000000200000000000000004b00000000000000004c0000000000000000",
        "0000003fffffffff02534a2eac00000000000000000000000003e800000000000003e8ffffffffffffffffff",
        "ffffffffff000000011a000000010e7061796c6f616400010009000000010000000200",
    );
    const KAFKA_44_SNAPSHOT_PARTITION_LEADER_DEFAULT: &str = concat!(
        "000000030000000000000000000a0000000200000000000000004b00000000000000004c0000000000000000",
        "0000003fffffffff02534a2eac00000000000000000000000003e800000000000003e8ffffffffffffffffff",
        "ffffffffff000000011a000000010e7061796c6f61640000",
    );

    #[test]
    fn non_option_encoded_as_bytes_matches_kafka_44_golden() {
        use crate::fetch_snapshot_response::{LeaderIdAndEpoch, PartitionSnapshot, SnapshotId};

        let mut records_buf = Bytes::from(kafka_hex(KAFKA_44_SNAPSHOT_RECORDS));
        let batch = RecordBatch::decode(&mut records_buf, 0).unwrap();
        assert!(records_buf.is_empty());
        assert_eq!(batch.records_count, 1);
        assert_eq!(
            batch.records[0].value.as_deref(),
            Some(b"payload".as_slice())
        );

        let snapshot = PartitionSnapshot {
            index: 3,
            error_code: 0,
            snapshot_id: SnapshotId {
                end_offset: 10,
                epoch: 2,
            },
            current_leader: LeaderIdAndEpoch {
                leader_id: 1,
                leader_epoch: 2,
            },
            size: 75,
            position: 0,
            unaligned_records: batch,
        };
        let golden = kafka_hex(KAFKA_44_SNAPSHOT_PARTITION);
        // Records payload starts after a compact length prefix `4c` (= 75 + 1);
        // the prefix is *not* raw batch bytes without a length.
        assert_eq!(
            golden[35..].first().copied(),
            Some(0x4c),
            "Kafka encodes records as varint(len+1) before the 75-byte batch"
        );
        assert_flexible_matches_golden(
            &snapshot,
            0,
            KAFKA_44_SNAPSHOT_PARTITION,
            "snapshot-partition",
        );

        // Default current_leader (0, 0) omits tag 0.
        let snapshot_default_leader = PartitionSnapshot {
            current_leader: LeaderIdAndEpoch::default(),
            ..snapshot
        };
        assert_flexible_matches_golden(
            &snapshot_default_leader,
            0,
            KAFKA_44_SNAPSHOT_PARTITION_LEADER_DEFAULT,
            "snapshot-partition-leader-default",
        );

        // Non-flexible (classic) encoding of the same non-Option
        // `encoded_as_bytes` field uses INT32 length + payload; tagged fields
        // do not exist in classic format, so current_leader keeps its default.
        let snapshot_classic = PartitionSnapshot {
            current_leader: LeaderIdAndEpoch::default(),
            ..snapshot_default_leader
        };
        let mut buf = BytesMut::new();
        snapshot_classic.encode(&mut buf, 0).unwrap();
        assert_eq!(snapshot_classic.size(0), buf.len());
        // index(4) + error(2) + snapshot_id(12) + size(8) + position(8) = 34,
        // then INT32 records length (75) + batch payload.
        assert_eq!(&buf[34..38], &75i32.to_be_bytes());
        assert_eq!(buf.len(), 34 + 4 + 75);
        let decoded = PartitionSnapshot::decode(&mut buf.freeze(), 0).unwrap();
        assert_eq!(decoded, snapshot_classic);
    }
}
