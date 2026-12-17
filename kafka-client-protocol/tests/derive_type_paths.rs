//! Derive robustness for path-qualified types.
//!
//! The macro used to classify fields by comparing the full type token string
//! (`std::string::String` != `String`, `bytes::Bytes` != `Bytes`) and decoded
//! unknown types through `syn::Ident::new`, which panics for path types such as
//! `crate::custom::Wrapper`. These tests lock in wire-type-aware classification
//! and path-safe code generation.

use bytes::{Bytes, BytesMut};
use kafka_client_protocol::{KafkaMessage, Message};
use kafka_client_protocol_core::error::ProtocolResult;
use uuid::Uuid;

mod custom {
    use super::*;

    /// A user-defined message type referenced through a module path.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct Wrapper(pub i32);

    impl Message for Wrapper {
        fn type_name() -> &'static str {
            "Wrapper"
        }
        fn max_version() -> i16 {
            i16::MAX
        }
        fn min_version() -> i16 {
            0
        }
        fn encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
            buf.extend_from_slice(&self.0.to_be_bytes());
            Ok(())
        }
        fn flexible_encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()> {
            self.encode(buf, version)
        }
        fn decode(buf: &mut bytes::Bytes, _version: i16) -> ProtocolResult<Self> {
            if buf.len() < 4 {
                return Err(kafka_client_protocol::ProtocolError::invalid_data(
                    "Wrapper needs 4 bytes",
                ));
            }
            let value = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
            let _ = buf.split_to(4);
            Ok(Wrapper(value))
        }
        fn flexible_decode(buf: &mut bytes::Bytes, version: i16) -> ProtocolResult<Self> {
            Self::decode(buf, version)
        }
        fn size(&self, _version: i16) -> usize {
            4
        }
        fn flexible_size(&self, _version: i16) -> usize {
            4
        }
    }
}

#[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
#[kafka(
    api_key = 990,
    msg_type = "request",
    valid_versions = "0-1",
    flexible_versions = "1+"
)]
struct PathProbe {
    #[kafka(versions = "0+")]
    count: std::primitive::i32,
    #[kafka(versions = "0+")]
    label: std::string::String,
    #[kafka(versions = "0+")]
    payload: bytes::Bytes,
    #[kafka(versions = "0+")]
    maybe_label: Option<std::string::String>,
    #[kafka(versions = "0+")]
    maybe_payload: Option<bytes::Bytes>,
    #[kafka(versions = "0+")]
    maybe_counts: Option<std::vec::Vec<std::primitive::i32>>,
    #[kafka(versions = "0+")]
    maybe_id: Option<uuid::Uuid>,
    #[kafka(versions = "0+")]
    wrapper: crate::custom::Wrapper,
    #[kafka(versions = "0+")]
    maybe_wrapper: Option<crate::custom::Wrapper>,
}

fn sample() -> PathProbe {
    PathProbe {
        count: 42,
        label: "label".to_string(),
        payload: Bytes::from_static(b"payload"),
        maybe_label: Some("maybe".to_string()),
        maybe_payload: Some(Bytes::from_static(b"maybe-payload")),
        maybe_counts: Some(vec![1, 2, 3]),
        maybe_id: Some(Uuid::from_u128(7)),
        wrapper: custom::Wrapper(9),
        maybe_wrapper: Some(custom::Wrapper(10)),
    }
}

#[test]
fn path_qualified_fields_roundtrip_in_classic_and_flexible_versions() {
    let msg = sample();
    for version in [0i16, 1] {
        let flexible = PathProbe::is_flexible_version(version);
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
            PathProbe::flexible_decode(&mut bytes, version).unwrap()
        } else {
            PathProbe::decode(&mut bytes, version).unwrap()
        };
        assert_eq!(decoded, msg, "roundtrip mismatch at v{version}");
        assert!(bytes.is_empty(), "trailing bytes at v{version}");
    }
}

#[test]
fn path_qualified_none_values_roundtrip() {
    let msg = PathProbe {
        count: 0,
        label: String::new(),
        payload: Bytes::new(),
        maybe_label: None,
        maybe_payload: None,
        maybe_counts: None,
        maybe_id: None,
        wrapper: custom::Wrapper(0),
        maybe_wrapper: None,
    };
    let mut buf = BytesMut::new();
    msg.flexible_encode(&mut buf, 1).unwrap();
    assert_eq!(buf.len(), msg.flexible_size(1));
    let mut bytes = buf.freeze();
    let decoded = PathProbe::flexible_decode(&mut bytes, 1).unwrap();
    assert_eq!(decoded, msg);
    assert!(bytes.is_empty());
}
