// src/header.rs
//! Kafka protocol header definitions

use crate::{
    ProtocolError, ProtocolResult, decode_nullable_string, decode_unsigned_varint_checked,
    encode_nullable_string, encode_unsigned_varint, read_i16, read_i32,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Request header v1 (legacy format)
#[derive(Debug, Clone)]
pub struct RequestHeaderV1 {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

impl RequestHeaderV1 {
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_i16(self.api_key);
        buf.put_i16(self.api_version);
        buf.put_i32(self.correlation_id);
        encode_nullable_string(buf, &self.client_id);
    }

    pub fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        let api_key = read_i16(buf)?;
        let api_version = read_i16(buf)?;
        let correlation_id = read_i32(buf)?;
        let client_id = decode_nullable_string(buf)?;

        Ok(Self {
            api_key,
            api_version,
            correlation_id,
            client_id,
        })
    }
}

/// Request header v2 (flexible format)
#[derive(Debug, Clone)]
pub struct RequestHeaderV2 {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
    pub tagged_fields: Vec<TaggedField>,
}

impl RequestHeaderV2 {
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_i16(self.api_key);
        buf.put_i16(self.api_version);
        buf.put_i32(self.correlation_id);
        encode_nullable_string(buf, &self.client_id);

        // Encode tagged fields
        encode_unsigned_varint(buf, self.tagged_fields.len() as u32);
        for field in &self.tagged_fields {
            field.encode(buf);
        }
    }

    pub fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        let api_key = read_i16(buf)?;
        let api_version = read_i16(buf)?;
        let correlation_id = read_i32(buf)?;
        let client_id = decode_nullable_string(buf)?;

        let tagged_fields = decode_tagged_fields(buf)?;

        Ok(Self {
            api_key,
            api_version,
            correlation_id,
            client_id,
            tagged_fields,
        })
    }
}

/// Response header v0 (legacy format)
#[derive(Debug, Clone)]
pub struct ResponseHeaderV0 {
    pub correlation_id: i32,
}

impl ResponseHeaderV0 {
    pub fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        Ok(Self {
            correlation_id: read_i32(buf)?,
        })
    }
}

/// Response header v1 (flexible format)
#[derive(Debug, Clone)]
pub struct ResponseHeaderV1 {
    pub correlation_id: i32,
    pub tagged_fields: Vec<TaggedField>,
}

impl ResponseHeaderV1 {
    pub fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        let correlation_id = read_i32(buf)?;
        let tagged_fields = decode_tagged_fields(buf)?;

        Ok(Self {
            correlation_id,
            tagged_fields,
        })
    }
}

/// Tagged field
#[derive(Debug, Clone, PartialEq)]
pub struct TaggedField {
    pub tag: u32,
    pub data: Bytes,
}

impl TaggedField {
    pub fn encode(&self, buf: &mut BytesMut) {
        encode_unsigned_varint(buf, self.tag);
        encode_unsigned_varint(buf, self.data.len() as u32);
        buf.extend_from_slice(&self.data);
    }

    pub fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        let tag = decode_unsigned_varint_checked(buf)?;
        let len = decode_unsigned_varint_checked(buf)? as usize;
        let data = if len > 0 {
            if buf.remaining() < len {
                return Err(ProtocolError::insufficient_data(len, buf.remaining()));
            }
            buf.copy_to_bytes(len)
        } else {
            Bytes::new()
        };

        Ok(Self { tag, data })
    }
}

/// Decode tagged fields
pub fn decode_tagged_fields(buf: &mut Bytes) -> ProtocolResult<Vec<TaggedField>> {
    let num_fields = decode_unsigned_varint_checked(buf)? as usize;
    if num_fields > buf.remaining() {
        return Err(ProtocolError::invalid_data("Too many tagged fields"));
    }
    let mut fields = Vec::with_capacity(num_fields.min(1024));
    for _ in 0..num_fields {
        fields.push(TaggedField::decode(buf)?);
    }
    Ok(fields)
}

/// Skip tagged fields (used to ignore unknown fields while decoding).
///
/// Deprecated for untrusted input: errors are swallowed. Use
/// [`try_skip_tagged_fields`] when the caller can propagate them.
pub fn skip_tagged_fields(buf: &mut Bytes) {
    let _ = try_skip_tagged_fields(buf);
}

/// Skip tagged fields and return a parse error (for untrusted input).
pub fn try_skip_tagged_fields(buf: &mut Bytes) -> ProtocolResult<()> {
    let num_fields = decode_unsigned_varint_checked(buf)?;
    for _ in 0..num_fields {
        let _tag = decode_unsigned_varint_checked(buf)?;
        let len = decode_unsigned_varint_checked(buf)?;
        if len > 0 {
            if buf.remaining() < len as usize {
                return Err(ProtocolError::insufficient_data(
                    len as usize,
                    buf.remaining(),
                ));
            }
            buf.advance(len as usize);
        }
    }
    Ok(())
}

/// Request header enum
#[derive(Debug, Clone)]
pub enum RequestHeader {
    V1(RequestHeaderV1),
    V2(RequestHeaderV2),
}

impl RequestHeader {
    pub fn new_v1(
        api_key: i16,
        api_version: i16,
        correlation_id: i32,
        client_id: Option<String>,
    ) -> Self {
        RequestHeader::V1(RequestHeaderV1 {
            api_key,
            api_version,
            correlation_id,
            client_id,
        })
    }

    pub fn new_v2(
        api_key: i16,
        api_version: i16,
        correlation_id: i32,
        client_id: Option<String>,
    ) -> Self {
        RequestHeader::V2(RequestHeaderV2 {
            api_key,
            api_version,
            correlation_id,
            client_id,
            tagged_fields: Vec::new(),
        })
    }

    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            RequestHeader::V1(h) => h.encode(buf),
            RequestHeader::V2(h) => h.encode(buf),
        }
    }

    pub fn api_key(&self) -> i16 {
        match self {
            RequestHeader::V1(h) => h.api_key,
            RequestHeader::V2(h) => h.api_key,
        }
    }

    pub fn api_version(&self) -> i16 {
        match self {
            RequestHeader::V1(h) => h.api_version,
            RequestHeader::V2(h) => h.api_version,
        }
    }

    pub fn correlation_id(&self) -> i32 {
        match self {
            RequestHeader::V1(h) => h.correlation_id,
            RequestHeader::V2(h) => h.correlation_id,
        }
    }
}

/// Response header enum
#[derive(Debug, Clone)]
pub enum ResponseHeader {
    V0(ResponseHeaderV0),
    V1(ResponseHeaderV1),
}

impl ResponseHeader {
    pub fn decode(buf: &mut Bytes, use_flexible: bool) -> ProtocolResult<Self> {
        if use_flexible {
            Ok(ResponseHeader::V1(ResponseHeaderV1::decode(buf)?))
        } else {
            Ok(ResponseHeader::V0(ResponseHeaderV0::decode(buf)?))
        }
    }

    pub fn correlation_id(&self) -> i32 {
        match self {
            ResponseHeader::V0(h) => h.correlation_id,
            ResponseHeader::V1(h) => h.correlation_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_request_header_is_an_error_not_a_panic() {
        let mut buf = Bytes::from_static(&[0, 0, 0, 0, 0, 0, 0]);
        assert!(RequestHeaderV1::decode(&mut buf).is_err());

        let mut buf = Bytes::from_static(&[0, 0, 0, 0, 0, 0, 0]);
        assert!(RequestHeaderV2::decode(&mut buf).is_err());
    }

    #[test]
    fn truncated_tagged_field_is_an_error() {
        // tag count = 1, tag = 0, length = 5, but no payload.
        let mut buf = Bytes::from_static(&[1, 0, 5]);
        assert!(decode_tagged_fields(&mut buf).is_err());
    }
}
