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
    }
}
