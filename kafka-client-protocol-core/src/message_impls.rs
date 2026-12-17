// kafka-client-protocol-core/src/message_impls.rs
//! Implement the Message trait for primitive types

use crate::codec::*;
use crate::error::{ProtocolError, ProtocolResult};
use crate::message::Message;
use bytes::{Buf, BufMut, Bytes, BytesMut};

// ============================================================================
// Integer types
// ============================================================================

macro_rules! impl_message_for_int {
    ($type:ty, $size:expr, $getter:ident, $putter:ident) => {
        impl Message for $type {
            fn type_name() -> &'static str {
                stringify!($type)
            }

            fn max_version() -> i16 {
                i16::MAX
            }

            fn min_version() -> i16 {
                0
            }

            fn flexible_version() -> Option<i16> {
                None
            }

            fn encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
                buf.$putter(*self);
                Ok(())
            }

            fn flexible_encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
                buf.$putter(*self);
                Ok(())
            }

            fn decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
                if buf.remaining() < $size {
                    return Err(ProtocolError::insufficient_data($size, buf.remaining()));
                }
                Ok(buf.$getter())
            }

            fn flexible_decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
                if buf.remaining() < $size {
                    return Err(ProtocolError::insufficient_data($size, buf.remaining()));
                }
                Ok(buf.$getter())
            }

            fn size(&self, _version: i16) -> usize {
                $size
            }

            fn flexible_size(&self, _version: i16) -> usize {
                $size
            }
        }
    };
}

impl_message_for_int!(i8, 1, get_i8, put_i8);
impl_message_for_int!(i16, 2, get_i16, put_i16);
impl_message_for_int!(i32, 4, get_i32, put_i32);
impl_message_for_int!(i64, 8, get_i64, put_i64);
impl_message_for_int!(u8, 1, get_u8, put_u8);
impl_message_for_int!(u16, 2, get_u16, put_u16);
impl_message_for_int!(u32, 4, get_u32, put_u32);
impl_message_for_int!(u64, 8, get_u64, put_u64);
impl_message_for_int!(f64, 8, get_f64, put_f64);

// ============================================================================
// Boolean type
// ============================================================================

impl Message for bool {
    fn type_name() -> &'static str {
        "bool"
    }

    fn max_version() -> i16 {
        i16::MAX
    }

    fn min_version() -> i16 {
        0
    }

    fn flexible_version() -> Option<i16> {
        None
    }

    fn encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        buf.put_i8(if *self { 1 } else { 0 });
        Ok(())
    }

    fn flexible_encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        buf.put_i8(if *self { 1 } else { 0 });
        Ok(())
    }

    fn decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        if buf.remaining() < 1 {
            return Err(ProtocolError::insufficient_data(1, buf.remaining()));
        }
        Ok(buf.get_i8() != 0)
    }

    fn flexible_decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        if buf.remaining() < 1 {
            return Err(ProtocolError::insufficient_data(1, buf.remaining()));
        }
        Ok(buf.get_i8() != 0)
    }

    fn size(&self, _version: i16) -> usize {
        1
    }

    fn flexible_size(&self, _version: i16) -> usize {
        1
    }
}

// ============================================================================
// String type
// ============================================================================

impl Message for String {
    fn type_name() -> &'static str {
        "String"
    }

    fn max_version() -> i16 {
        i16::MAX
    }

    fn min_version() -> i16 {
        0
    }

    fn flexible_version() -> Option<i16> {
        Some(9)
    }

    fn encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        encode_string(buf, self);
        Ok(())
    }

    fn flexible_encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        encode_compact_string(buf, self);
        Ok(())
    }

    fn decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        decode_string(buf)
    }

    fn flexible_decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        decode_compact_string(buf)
    }

    fn size(&self, _version: i16) -> usize {
        string_size(self)
    }

    fn flexible_size(&self, _version: i16) -> usize {
        compact_string_size(self)
    }
}

// ============================================================================
// Bytes type
// ============================================================================

impl Message for Bytes {
    fn type_name() -> &'static str {
        "Bytes"
    }

    fn max_version() -> i16 {
        i16::MAX
    }

    fn min_version() -> i16 {
        0
    }

    fn flexible_version() -> Option<i16> {
        Some(9)
    }

    fn encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        encode_bytes(buf, self);
        Ok(())
    }

    fn flexible_encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        encode_compact_bytes(buf, self);
        Ok(())
    }

    fn decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        decode_bytes(buf)
    }

    fn flexible_decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        decode_compact_bytes(buf)
    }

    fn size(&self, _version: i16) -> usize {
        bytes_size(self)
    }

    fn flexible_size(&self, _version: i16) -> usize {
        compact_bytes_size(self)
    }
}

// ============================================================================
// Option<T> type
// ============================================================================

/// `Option<T>` as a uniform wrapper for a "nullable message body".
///
/// In the Kafka protocol, field-level null semantics are defined per underlying
/// type (nullable string/bytes/array use a length of -1 or compact varint 0 to
/// represent null; nullable structs use a presence marker in flexible versions).
/// Those wire formats are generated by the derive macro from the field type and
/// do **not** go through this impl. This impl only provides a self-describing,
/// nestable "nullable message body" wire format:
///
/// - Standard format: `i32 length` (-1 means null) followed by the bytes of
///   `T::encode`.
/// - Flexible format: unsigned varint `length + 1` (0 means null) followed by
///   the bytes of `T::flexible_encode`.
///
/// As with Kafka's nullable string/bytes, `Some(T::default())` encodes as a
/// length-0 payload (non-null), so null and "empty value" remain
/// distinguishable. `encode`/`size`/`decode` share this semantics and must stay
/// strictly symmetric.
impl<T: Message> Message for Option<T> {
    fn type_name() -> &'static str {
        "Option"
    }

    fn max_version() -> i16 {
        T::max_version()
    }

    fn min_version() -> i16 {
        T::min_version()
    }

    fn flexible_version() -> Option<i16> {
        T::flexible_version()
    }

    fn encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()> {
        match self {
            Some(v) => {
                // Length-delimited payload: the length is only known after
                // encoding, so encode into a scratch buffer first.
                let mut payload = BytesMut::new();
                v.encode(&mut payload, version)?;
                if payload.len() > i32::MAX as usize {
                    return Err(ProtocolError::invalid_data(
                        "Option<T> payload exceeds i32::MAX bytes",
                    ));
                }
                buf.put_i32(payload.len() as i32);
                buf.put_slice(&payload);
                Ok(())
            }
            None => {
                buf.put_i32(-1);
                Ok(())
            }
        }
    }

    fn flexible_encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()> {
        match self {
            Some(v) => {
                let mut payload = BytesMut::new();
                v.flexible_encode(&mut payload, version)?;
                if payload.len() >= u32::MAX as usize {
                    return Err(ProtocolError::invalid_data(
                        "Option<T> payload exceeds u32::MAX bytes",
                    ));
                }
                encode_unsigned_varint(buf, payload.len() as u32 + 1);
                buf.put_slice(&payload);
                Ok(())
            }
            None => {
                encode_unsigned_varint(buf, 0);
                Ok(())
            }
        }
    }

    fn decode(buf: &mut Bytes, version: i16) -> ProtocolResult<Self> {
        let len = read_i32(buf)?;
        if len == -1 {
            return Ok(None);
        }
        if len < -1 {
            return Err(ProtocolError::invalid_data(format!(
                "invalid nullable length {len}: only -1 (null) or >= 0 are allowed"
            )));
        }
        let len = len as usize;
        if buf.remaining() < len {
            return Err(ProtocolError::insufficient_data(len, buf.remaining()));
        }
        let mut payload = buf.split_to(len);
        let value = T::decode(&mut payload, version)?;
        if payload.has_remaining() {
            return Err(ProtocolError::invalid_data(format!(
                "Option<{}> payload has {} trailing bytes",
                T::type_name(),
                payload.remaining()
            )));
        }
        Ok(Some(value))
    }

    fn flexible_decode(buf: &mut Bytes, version: i16) -> ProtocolResult<Self> {
        let len = decode_unsigned_varint_checked(buf)? as usize;
        if len == 0 {
            return Ok(None);
        }
        let len = len - 1;
        if buf.remaining() < len {
            return Err(ProtocolError::insufficient_data(len, buf.remaining()));
        }
        let mut payload = buf.split_to(len);
        let value = T::flexible_decode(&mut payload, version)?;
        if payload.has_remaining() {
            return Err(ProtocolError::invalid_data(format!(
                "Option<{}> payload has {} trailing bytes",
                T::type_name(),
                payload.remaining()
            )));
        }
        Ok(Some(value))
    }

    fn size(&self, version: i16) -> usize {
        match self {
            Some(v) => 4usize.saturating_add(v.size(version)),
            None => 4,
        }
    }

    fn flexible_size(&self, version: i16) -> usize {
        match self {
            Some(v) => {
                let inner_size = v.flexible_size(version);
                // Compact prefix is `varint(inner_size + 1)`. Use the
                // usize-width helper so huge sizes cannot truncate or overflow
                // before the encoder rejects them.
                varint_len_usize(inner_size.saturating_add(1)).saturating_add(inner_size)
            }
            None => 1,
        }
    }
}

// ============================================================================
// Vec<T> type
// ============================================================================

impl<T: Message> Message for Vec<T> {
    fn type_name() -> &'static str {
        "Vec"
    }

    fn max_version() -> i16 {
        T::max_version()
    }

    fn min_version() -> i16 {
        T::min_version()
    }

    fn flexible_version() -> Option<i16> {
        T::flexible_version()
    }

    fn encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()> {
        encode_array(buf, self, |b, item| item.encode(b, version))?;
        Ok(())
    }

    fn flexible_encode(&self, buf: &mut BytesMut, version: i16) -> ProtocolResult<()> {
        encode_compact_array(buf, self, |b, item| item.flexible_encode(b, version))?;
        Ok(())
    }

    fn decode(buf: &mut Bytes, version: i16) -> ProtocolResult<Self> {
        decode_array(buf, |b| T::decode(b, version))
    }

    fn flexible_decode(buf: &mut Bytes, version: i16) -> ProtocolResult<Self> {
        decode_compact_array(buf, |b| T::flexible_decode(b, version))
    }

    fn size(&self, version: i16) -> usize {
        array_size(self, |item| item.size(version))
    }

    fn flexible_size(&self, version: i16) -> usize {
        compact_array_size(self, |item| item.flexible_size(version))
    }
}

// ============================================================================
// Uuid type
// ============================================================================

impl Message for uuid::Uuid {
    fn type_name() -> &'static str {
        "Uuid"
    }

    fn max_version() -> i16 {
        i16::MAX
    }

    fn min_version() -> i16 {
        0
    }

    fn flexible_version() -> Option<i16> {
        None
    }

    fn encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        buf.put_slice(self.as_bytes());
        Ok(())
    }

    fn flexible_encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        buf.put_slice(self.as_bytes());
        Ok(())
    }

    fn decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        if buf.remaining() < 16 {
            return Err(ProtocolError::insufficient_data(16, buf.remaining()));
        }
        let mut bytes = [0u8; 16];
        buf.copy_to_slice(&mut bytes);
        Ok(uuid::Uuid::from_bytes(bytes))
    }

    fn flexible_decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        if buf.remaining() < 16 {
            return Err(ProtocolError::insufficient_data(16, buf.remaining()));
        }
        let mut bytes = [0u8; 16];
        buf.copy_to_slice(&mut bytes);
        Ok(uuid::Uuid::from_bytes(bytes))
    }

    fn size(&self, _version: i16) -> usize {
        16
    }

    fn flexible_size(&self, _version: i16) -> usize {
        16
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::KafkaMessage;

    /// Derive stays available for nested `Option<struct>` probes.
    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(valid_versions = "0+")]
    struct Empty {}

    #[derive(KafkaMessage, Debug, Clone, Default, PartialEq)]
    #[kafka(valid_versions = "0+")]
    struct Point {
        #[kafka(versions = "0+")]
        x: i32,
        #[kafka(versions = "0+")]
        y: i32,
    }

    /// Assert that `encode`, `size` and `decode` agree for one format.
    fn assert_roundtrip<T: Message + std::fmt::Debug>(value: &T, version: i16, flexible: bool) {
        let mut buf = BytesMut::new();
        if flexible {
            value.flexible_encode(&mut buf, version).unwrap();
            assert_eq!(
                value.flexible_size(version),
                buf.len(),
                "flexible size mismatch for {}",
                T::type_name()
            );
            let decoded = T::flexible_decode(&mut buf.freeze(), version).unwrap();
            assert_eq!(&decoded, value, "flexible roundtrip for {}", T::type_name());
        } else {
            value.encode(&mut buf, version).unwrap();
            assert_eq!(
                value.size(version),
                buf.len(),
                "standard size mismatch for {}",
                T::type_name()
            );
            let decoded = T::decode(&mut buf.freeze(), version).unwrap();
            assert_eq!(&decoded, value, "standard roundtrip for {}", T::type_name());
        }
    }

    fn assert_roundtrip_both<T: Message + std::fmt::Debug>(value: &T) {
        assert_roundtrip(value, 0, false);
        assert_roundtrip(value, 0, true);
    }

    #[test]
    fn option_scalar_is_length_delimited_in_both_formats() {
        let some: Option<i32> = Some(42);
        assert_roundtrip_both(&some);
        let none: Option<i32> = None;
        assert_roundtrip_both(&none);

        let mut buf = BytesMut::new();
        some.encode(&mut buf, 0).unwrap();
        // i32 length(4) + payload(4)
        assert_eq!(&buf[..], &[0, 0, 0, 4, 0, 0, 0, 42]);
        assert_eq!(some.size(0), buf.len());

        let mut buf = BytesMut::new();
        none.encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0xFF, 0xFF, 0xFF, 0xFF]);
        assert_eq!(none.size(0), 4);
    }

    #[test]
    fn option_compact_uses_varint_length_plus_one() {
        let some: Option<i32> = Some(42);
        let mut buf = BytesMut::new();
        some.flexible_encode(&mut buf, 0).unwrap();
        // varint(4 + 1) + i32 payload
        assert_eq!(&buf[..], &[0x05, 0, 0, 0, 42]);
        assert_eq!(some.flexible_size(0), buf.len());

        let none: Option<i32> = None;
        let mut buf = BytesMut::new();
        none.flexible_encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0x00]);
        assert_eq!(none.flexible_size(0), 1);
    }

    #[test]
    fn null_and_empty_payload_are_distinguishable() {
        // `Empty` encodes to zero bytes, so `Some(Empty)` has an empty payload
        // that must not be confused with `None`.
        assert_roundtrip_both(&Some(Empty {}));
        assert_roundtrip_both(&(None::<Empty>));

        let mut buf = BytesMut::new();
        Some(Empty {}).encode(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &[0, 0, 0, 0]);

        let mut buf = BytesMut::new();
        Some(Empty {}).flexible_encode(&mut buf, 0).unwrap();
        // varint(1 + 1) + one byte for Empty's empty tagged-field section.
        assert_eq!(&buf[..], &[0x02, 0x00]);
    }

    #[test]
    fn nested_option_roundtrips() {
        assert_roundtrip_both(&(Some(Some(7i32))));
        assert_roundtrip_both(&(Some(None::<i32>)));
        assert_roundtrip_both(&(None::<Option<i32>>));
        assert_roundtrip_both(&(Some(Some(0i32))));
    }

    #[test]
    fn option_struct_roundtrips() {
        assert_roundtrip_both(&Some(Point { x: 1, y: -2 }));
        assert_roundtrip_both(&(None::<Point>));
    }

    #[test]
    fn option_decode_rejects_malformed_lengths() {
        // len = -2 is not a valid nullable length.
        let mut buf = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFE]);
        assert!(Option::<i32>::decode(&mut buf, 0).is_err());

        // len = 8 but only 4 payload bytes present.
        let mut buf = Bytes::from_static(&[0, 0, 0, 8, 0, 0, 0, 1]);
        assert!(Option::<i32>::decode(&mut buf, 0).is_err());

        // Compact payload length 3 but only 2 payload bytes present.
        let mut buf = Bytes::from_static(&[0x04, 0, 0]);
        assert!(Option::<i32>::flexible_decode(&mut buf, 0).is_err());
    }

    #[test]
    fn option_decode_rejects_trailing_payload_bytes() {
        // len = 5 for a 4-byte i32 payload: the envelope is self-describing,
        // so a payload larger than the inner encoding is corrupt.
        let mut buf = Bytes::from_static(&[0, 0, 0, 5, 0, 0, 0, 1, 0]);
        assert!(Option::<i32>::decode(&mut buf, 0).is_err());

        // varint(5 + 1) + 4-byte payload + 1 trailing byte inside the envelope.
        let mut buf = Bytes::from_static(&[0x06, 0, 0, 0, 1, 0]);
        assert!(Option::<i32>::flexible_decode(&mut buf, 0).is_err());
    }

    #[test]
    fn option_decode_is_bounded_by_payload_length() {
        // The envelope must not let the inner decoder consume bytes that
        // belong to the following field.
        let mut buf = BytesMut::new();
        Some(Point { x: 1, y: 2 }).encode(&mut buf, 0).unwrap();
        buf.put_i32(0x7FFF_FFFF);
        let mut bytes = buf.freeze();
        let decoded = Option::<Point>::decode(&mut bytes, 0).unwrap();
        assert_eq!(decoded, Some(Point { x: 1, y: 2 }));
        assert_eq!(bytes.remaining(), 4);
    }

    /// A pathological inner message whose reported size is `usize::MAX`.
    #[derive(Debug, Default, PartialEq)]
    struct Huge;

    impl Message for Huge {
        fn type_name() -> &'static str {
            "Huge"
        }
        fn max_version() -> i16 {
            i16::MAX
        }
        fn min_version() -> i16 {
            0
        }
        fn encode(&self, _buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
            Ok(())
        }
        fn flexible_encode(&self, _buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
            Ok(())
        }
        fn decode(_buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
            Ok(Huge)
        }
        fn flexible_decode(_buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
            Ok(Huge)
        }
        fn size(&self, _version: i16) -> usize {
            usize::MAX
        }
        fn flexible_size(&self, _version: i16) -> usize {
            usize::MAX
        }
    }

    #[test]
    fn option_size_does_not_overflow_for_huge_inner_sizes() {
        let huge: Option<Huge> = Some(Huge);
        assert_eq!(huge.size(0), usize::MAX);
        assert_eq!(huge.flexible_size(0), usize::MAX);
    }
}
