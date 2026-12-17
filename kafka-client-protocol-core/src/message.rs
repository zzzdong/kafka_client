// src/message.rs
use crate::{
    error::ProtocolResult,
    header::{RequestHeader, ResponseHeader},
};
use bytes::{Bytes, BytesMut};

// ============================================================================
// Core Message trait (all encodable/decodable types)
// ============================================================================

/// Base trait for encodable and decodable types.
///
/// Every type that needs serialization or deserialization implements this trait.
///
/// Each operation comes in a regular and a flexible (compact) form:
/// - `encode` / `decode` / `size`: standard wire format (int16 length prefixes, etc.)
/// - `flexible_encode` / `flexible_decode` / `flexible_size`: flexible wire format (varint length prefixes, etc.)
pub trait Message: Sized + Default + PartialEq {
    /// Message type name
    fn type_name() -> &'static str;

    /// Highest version supported by the message
    fn max_version() -> i16;

    /// Lowest version supported by the message
    fn min_version() -> i16;

    /// Lowest version that supports the flexible format
    fn flexible_version() -> Option<i16> {
        None
    }

    /// Check whether a version supports the flexible format
    fn is_flexible_version(version: i16) -> bool {
        Self::flexible_version()
            .map(|v| version >= v)
            .unwrap_or(false)
    }

    /// Standard encoding: uses int16/32 length prefixes (non-compact format)
    fn encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()>;

    /// Flexible encoding: uses varint length prefixes (compact format)
    fn flexible_encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()>;

    /// Standard decoding
    fn decode(buf: &mut Bytes, version: i16) -> ProtocolResult<Self>;

    /// Flexible decoding (compact format)
    fn flexible_decode(buf: &mut Bytes, version: i16) -> ProtocolResult<Self>;

    /// Size after standard encoding
    fn size(&self, version: i16) -> usize;

    /// Size after flexible encoding
    fn flexible_size(&self, version: i16) -> usize;

    /// Default version
    fn default_version() -> i16 {
        Self::min_version()
    }

    /// Check whether the current value is the default value
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Protocol default: the value used when a field is omitted, absent in an
    /// older version, or a tagged field does not appear on the wire.
    ///
    /// Unlike Rust's `Default`, Kafka's protocol default for a field is not
    /// necessarily the type's zero value (for example, `finalized_features_epoch`
    /// defaults to -1 and `ReplicaState` defaults to (-1, -1)). The derive
    /// generates this value recursively from each field's
    /// `#[kafka(default = ...)]`; hand-written impls that do not override it
    /// fall back to [`Default::default`].
    fn protocol_default() -> Self {
        Self::default()
    }
}

// ============================================================================
// Request trait (all request messages)
// ============================================================================

/// Kafka request message.
///
/// Implemented by every request message (top-level messages with an api_key).
pub trait Request: Message {
    /// Get the API key
    fn api_key(&self) -> i16;

    /// Encode as request data (header + body, without the length prefix).
    ///
    /// The length prefix is added by the layer above.
    fn encode_frame(
        &self,
        version: i16,
        correlation_id: i32,
        client_id: Option<String>,
    ) -> ProtocolResult<Bytes> {
        let use_flexible = Self::is_flexible_version(version);

        let mut buf = BytesMut::new();

        // 1. Encode the request header
        if use_flexible {
            RequestHeader::new_v2(self.api_key(), version, correlation_id, client_id)
                .encode(&mut buf);
        } else {
            RequestHeader::new_v1(self.api_key(), version, correlation_id, client_id)
                .encode(&mut buf);
        }

        // 2. Encode the request body
        if use_flexible {
            self.flexible_encode(&mut buf, version)?;
        } else {
            self.encode(&mut buf, version)?;
        }

        Ok(buf.freeze())
    }
}

/// Kafka response message.
///
/// Implemented by every response message (top-level messages with an api_key).
pub trait Response: Message {
    /// Get the API key (the response's api_key matches the request's)
    fn api_key(&self) -> i16;

    /// Decode from response data (header + body, without the length prefix).
    ///
    /// Returns (response body, response header); the connection layer needs the
    /// correlation_id to match responses to requests.
    fn decode_frame(data: Bytes, version: i16) -> ProtocolResult<(ResponseHeader, Self)> {
        let use_flexible = Self::is_flexible_version(version);
        let mut buf = data;

        let header = ResponseHeader::decode(&mut buf, use_flexible)?;
        let body = if use_flexible {
            Self::flexible_decode(&mut buf, version)?
        } else {
            Self::decode(&mut buf, version)?
        };

        Ok((header, body))
    }
}
