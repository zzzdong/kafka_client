// src/frame.rs
//! Generic frame handling (length prefix only)
//!
//! Provides protocol-agnostic frame encoding and decoding.

use crate::error::{ProtocolError, ProtocolResult};
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Encode a raw frame (length prefix only)
///
/// # Arguments
/// - `data`: data to encode
///
/// # Returns
/// The encoded frame (4-byte length + data)
pub fn encode_raw_frame(data: &[u8]) -> BytesMut {
    let mut frame = BytesMut::with_capacity(4 + data.len());
    frame.put_i32(data.len() as i32);
    frame.extend_from_slice(data);
    frame
}

/// Decode a raw frame (length prefix only)
///
/// # Arguments
/// - `buf`: buffer containing the frame data
///
/// # Returns
/// The decoded data (without the length prefix)
pub fn decode_raw_frame(buf: &mut Bytes) -> ProtocolResult<Bytes> {
    if buf.remaining() < 4 {
        return Err(ProtocolError::insufficient_data(4, buf.remaining()));
    }

    let len = buf.get_i32();
    if len < 0 {
        return Err(ProtocolError::invalid_data(
            "Negative frame size".to_string(),
        ));
    }

    if buf.remaining() < len as usize {
        return Err(ProtocolError::insufficient_data(
            len as usize,
            buf.remaining(),
        ));
    }

    Ok(buf.copy_to_bytes(len as usize))
}

/// Compute the total frame size (length prefix + data)
pub fn frame_size(data_len: usize) -> usize {
    4 + data_len
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_raw_frame() {
        let data = b"hello world";
        let frame = encode_raw_frame(data);

        let decoded = decode_raw_frame(&mut frame.freeze()).unwrap();
        assert_eq!(&decoded[..], data);
    }

    #[test]
    fn test_frame_size() {
        assert_eq!(frame_size(10), 14);
        assert_eq!(frame_size(0), 4);
    }
}
