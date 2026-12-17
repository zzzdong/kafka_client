// kafka-client-protocol-core/src/codec.rs
//! 基础编解码辅助函数

use crate::error::{ProtocolError, ProtocolResult};
use bytes::{Buf, BufMut, Bytes, BytesMut};

// ============================================================================
// 带边界检查的标量读取
// ============================================================================

/// Ensure `buf` has at least `needed` bytes, otherwise return the standard
/// "insufficient data" error. All generated decoders go through these helpers
/// instead of calling `bytes::Buf::get_*` directly.
fn require(buf: &Bytes, needed: usize) -> ProtocolResult<()> {
    if buf.remaining() < needed {
        return Err(ProtocolError::insufficient_data(needed, buf.remaining()));
    }
    Ok(())
}

pub fn read_i8(buf: &mut Bytes) -> ProtocolResult<i8> {
    require(buf, 1)?;
    Ok(buf.get_i8())
}

pub fn read_u8(buf: &mut Bytes) -> ProtocolResult<u8> {
    require(buf, 1)?;
    Ok(buf.get_u8())
}

pub fn read_bool(buf: &mut Bytes) -> ProtocolResult<bool> {
    Ok(read_i8(buf)? != 0)
}

pub fn read_i16(buf: &mut Bytes) -> ProtocolResult<i16> {
    require(buf, 2)?;
    Ok(buf.get_i16())
}

pub fn read_u16(buf: &mut Bytes) -> ProtocolResult<u16> {
    require(buf, 2)?;
    Ok(buf.get_u16())
}

pub fn read_i32(buf: &mut Bytes) -> ProtocolResult<i32> {
    require(buf, 4)?;
    Ok(buf.get_i32())
}

pub fn read_u32(buf: &mut Bytes) -> ProtocolResult<u32> {
    require(buf, 4)?;
    Ok(buf.get_u32())
}

pub fn read_i64(buf: &mut Bytes) -> ProtocolResult<i64> {
    require(buf, 8)?;
    Ok(buf.get_i64())
}

pub fn read_u64(buf: &mut Bytes) -> ProtocolResult<u64> {
    require(buf, 8)?;
    Ok(buf.get_u64())
}

pub fn read_f64(buf: &mut Bytes) -> ProtocolResult<f64> {
    require(buf, 8)?;
    Ok(buf.get_f64())
}

// ============================================================================
// 变长整数
// ============================================================================

/// 编码无符号变长整数
pub fn encode_unsigned_varint(buf: &mut BytesMut, mut value: u32) {
    while value >= 0x80 {
        buf.put_u8((value & 0x7F) as u8 | 0x80);
        value >>= 7;
    }
    buf.put_u8(value as u8);
}

/// 解码无符号变长整数。
///
/// **Deprecated for untrusted input**: this panics on a truncated or
/// malformed varint (it is kept for source compatibility). New code should
/// use [`decode_unsigned_varint_checked`].
pub fn decode_unsigned_varint(buf: &mut Bytes) -> u32 {
    decode_unsigned_varint_checked(buf).expect("invalid unsigned varint")
}

/// 解码无符号变长整数，失败返回错误而不是 panic。
///
/// Kafka's unsigned varint is at most 5 bytes (32-bit value).
pub fn decode_unsigned_varint_checked(buf: &mut Bytes) -> ProtocolResult<u32> {
    let mut value = 0u32;
    for index in 0..5 {
        if !buf.has_remaining() {
            return Err(ProtocolError::insufficient_data(1, 0));
        }
        let byte = buf.get_u8();
        // The 5th byte may only carry the remaining 4 bits of a u32.
        if index == 4 && (byte & 0x7F) > 0x0F {
            return Err(ProtocolError::invalid_data(
                "unsigned varint overflow (more than 32 bits)",
            ));
        }
        value |= ((byte & 0x7F) as u32) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(ProtocolError::invalid_data(
        "unsigned varint too long (more than 5 bytes)",
    ))
}

/// 计算无符号变长整数编码长度
pub fn varint_len(mut value: u32) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        len += 1;
        value >>= 7;
    }
    len
}

/// 计算 `value` 编码为 unsigned varint 所需的字节数（面向 `usize`，不截断）。
///
/// 用于 size 计算中可能出现的大 payload 长度，避免先转 `u32` 再 `+1` 时
/// 发生截断或溢出；实际编码仍会拒绝超过协议上限的长度。
pub fn varint_len_usize(mut value: usize) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        len += 1;
        value >>= 7;
    }
    len
}

// ============================================================================
// 字符串
// ============================================================================

/// 传统字符串编码（长度 INT16 + UTF-8）
pub fn encode_string(buf: &mut BytesMut, s: &str) {
    buf.put_i16(s.len() as i16);
    buf.put_slice(s.as_bytes());
}

/// 传统字符串解码
pub fn decode_string(buf: &mut Bytes) -> ProtocolResult<String> {
    if buf.remaining() < 2 {
        return Err(ProtocolError::insufficient_data(2, buf.remaining()));
    }
    let len = buf.get_i16();
    if len < 0 {
        return Err(ProtocolError::invalid_data(
            "negative length for non-nullable string",
        ));
    }
    if buf.remaining() < len as usize {
        return Err(ProtocolError::insufficient_data(
            len as usize,
            buf.remaining(),
        ));
    }
    let bytes = buf.copy_to_bytes(len as usize);
    Ok(String::from_utf8_lossy(&bytes).to_string())
}

/// 传统可空字符串编码（-1 表示 null）
pub fn encode_nullable_string(buf: &mut BytesMut, s: &Option<String>) {
    match s {
        Some(s) => {
            buf.put_i16(s.len() as i16);
            buf.put_slice(s.as_bytes());
        }
        None => {
            buf.put_i16(-1);
        }
    }
}

/// 传统可空字符串解码
pub fn decode_nullable_string(buf: &mut Bytes) -> ProtocolResult<Option<String>> {
    if buf.remaining() < 2 {
        return Err(ProtocolError::insufficient_data(2, buf.remaining()));
    }
    let len = buf.get_i16();
    if len < 0 {
        return Ok(None);
    }
    if buf.remaining() < len as usize {
        return Err(ProtocolError::insufficient_data(
            len as usize,
            buf.remaining(),
        ));
    }
    let bytes = buf.copy_to_bytes(len as usize);
    Ok(Some(String::from_utf8_lossy(&bytes).to_string()))
}

/// Compact 字符串编码（长度 VARINT+1 + UTF-8）
pub fn encode_compact_string(buf: &mut BytesMut, s: &str) {
    encode_unsigned_varint(buf, s.len() as u32 + 1);
    buf.put_slice(s.as_bytes());
}

/// Compact 字符串解码
pub fn decode_compact_string(buf: &mut Bytes) -> ProtocolResult<String> {
    let len = decode_unsigned_varint_checked(buf)? as usize;
    if len == 0 {
        return Err(ProtocolError::invalid_data(
            "null compact string for non-nullable field",
        ));
    }
    if buf.remaining() < len - 1 {
        return Err(ProtocolError::insufficient_data(len - 1, buf.remaining()));
    }
    let bytes = buf.copy_to_bytes(len - 1);
    Ok(String::from_utf8_lossy(&bytes).to_string())
}

/// Compact 可空字符串编码（0 表示 null）
pub fn encode_compact_nullable_string(buf: &mut BytesMut, s: &Option<String>) {
    match s {
        Some(s) => {
            encode_unsigned_varint(buf, s.len() as u32 + 1);
            buf.put_slice(s.as_bytes());
        }
        None => {
            encode_unsigned_varint(buf, 0);
        }
    }
}

/// Compact 可空字符串解码
pub fn decode_compact_nullable_string(buf: &mut Bytes) -> ProtocolResult<Option<String>> {
    let len = decode_unsigned_varint_checked(buf)? as usize;
    if len == 0 {
        return Ok(None);
    }
    if buf.remaining() < len - 1 {
        return Err(ProtocolError::insufficient_data(len - 1, buf.remaining()));
    }
    let bytes = buf.copy_to_bytes(len - 1);
    Ok(Some(String::from_utf8_lossy(&bytes).to_string()))
}

/// 传统字符串大小
pub fn string_size(s: &str) -> usize {
    2 + s.len()
}

/// Compact 字符串大小
pub fn compact_string_size(s: &str) -> usize {
    varint_len(s.len() as u32 + 1) + s.len()
}

/// 可空字符串大小（传统格式）
pub fn nullable_string_size(s: &Option<String>) -> usize {
    match s {
        Some(s) => 2 + s.len(),
        None => 2,
    }
}

/// 可空字符串大小（Compact 格式）
pub fn compact_nullable_string_size(s: &Option<String>) -> usize {
    match s {
        Some(s) => varint_len(s.len() as u32 + 1) + s.len(),
        None => 1,
    }
}

// ============================================================================
// 字节数组
// ============================================================================

/// 传统字节数组编码（长度 INT32 + 数据）
pub fn encode_bytes(buf: &mut BytesMut, data: &[u8]) {
    buf.put_i32(data.len() as i32);
    buf.extend_from_slice(data);
}

/// 传统字节数组解码
pub fn decode_bytes(buf: &mut Bytes) -> ProtocolResult<Bytes> {
    if buf.remaining() < 4 {
        return Err(ProtocolError::insufficient_data(4, buf.remaining()));
    }
    let len = buf.get_i32();
    if len < 0 {
        return Err(ProtocolError::invalid_data(
            "negative length for non-nullable bytes",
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

/// Compact 字节数组编码（长度 VARINT+1 + 数据）
pub fn encode_compact_bytes(buf: &mut BytesMut, data: &[u8]) {
    encode_unsigned_varint(buf, data.len() as u32 + 1);
    buf.extend_from_slice(data);
}

/// Compact 字节数组解码
pub fn decode_compact_bytes(buf: &mut Bytes) -> ProtocolResult<Bytes> {
    let len = decode_unsigned_varint_checked(buf)? as usize;
    if len == 0 {
        return Err(ProtocolError::invalid_data(
            "null compact bytes for non-nullable field",
        ));
    }
    if buf.remaining() < len - 1 {
        return Err(ProtocolError::insufficient_data(len - 1, buf.remaining()));
    }
    Ok(buf.copy_to_bytes(len - 1))
}

/// 传统字节数组大小
pub fn bytes_size(data: &[u8]) -> usize {
    4 + data.len()
}

/// Compact 字节数组大小
pub fn compact_bytes_size(data: &[u8]) -> usize {
    varint_len(data.len() as u32 + 1) + data.len()
}

/// 传统可空字节数组编码（INT32 长度，-1 表示 null）
///
/// 与 [`encode_bytes`] 的区别：`None` 编码为 `-1`，而空数组编码为长度 0。
pub fn encode_nullable_bytes(buf: &mut BytesMut, data: &Option<Bytes>) {
    match data {
        Some(data) => encode_bytes(buf, data),
        None => buf.put_i32(-1),
    }
}

/// 传统可空字节数组解码（INT32 长度，负数表示 null）
///
/// 与 Kafka 客户端一致：任何负数长度都解码为 `null`（编码端固定写 -1）。
pub fn decode_nullable_bytes(buf: &mut Bytes) -> ProtocolResult<Option<Bytes>> {
    if buf.remaining() < 4 {
        return Err(ProtocolError::insufficient_data(4, buf.remaining()));
    }
    let len = buf.get_i32();
    if len < 0 {
        return Ok(None);
    }
    if buf.remaining() < len as usize {
        return Err(ProtocolError::insufficient_data(
            len as usize,
            buf.remaining(),
        ));
    }
    Ok(Some(buf.copy_to_bytes(len as usize)))
}

/// Compact 可空字节数组编码（VARINT 长度 + 1，0 表示 null）
pub fn encode_compact_nullable_bytes(buf: &mut BytesMut, data: &Option<Bytes>) {
    match data {
        Some(data) => encode_compact_bytes(buf, data),
        None => encode_unsigned_varint(buf, 0),
    }
}

/// Compact 可空字节数组解码（VARINT 长度 + 1，0 表示 null）
pub fn decode_compact_nullable_bytes(buf: &mut Bytes) -> ProtocolResult<Option<Bytes>> {
    let len = decode_unsigned_varint_checked(buf)? as usize;
    if len == 0 {
        return Ok(None);
    }
    if buf.remaining() < len - 1 {
        return Err(ProtocolError::insufficient_data(len - 1, buf.remaining()));
    }
    Ok(Some(buf.copy_to_bytes(len - 1)))
}

/// 可空字节数组大小（传统格式）：`None` 为 4 字节 null 标记
pub fn nullable_bytes_size(data: &Option<Bytes>) -> usize {
    4 + data.as_ref().map(|d| d.len()).unwrap_or(0)
}

/// Compact 可空字节数组大小：`None` 为 1 字节 varint(0)
pub fn compact_nullable_bytes_size(data: &Option<Bytes>) -> usize {
    match data {
        Some(data) => varint_len(data.len() as u32 + 1) + data.len(),
        None => 1,
    }
}

// ============================================================================
// 数组
// ============================================================================

/// 传统数组编码（长度 INT32 + 元素）
pub fn encode_array<T, F, E>(buf: &mut BytesMut, items: &[T], mut encode_item: F) -> Result<(), E>
where
    F: FnMut(&mut BytesMut, &T) -> Result<(), E>,
{
    buf.put_i32(items.len() as i32);
    for item in items {
        encode_item(buf, item)?;
    }
    Ok(())
}

/// 传统数组解码
pub fn decode_array<T, F>(buf: &mut Bytes, decode_item: F) -> ProtocolResult<Vec<T>>
where
    F: Fn(&mut Bytes) -> ProtocolResult<T>,
{
    if buf.remaining() < 4 {
        return Err(ProtocolError::insufficient_data(4, buf.remaining()));
    }
    let len = buf.get_i32();
    if len < 0 {
        return Ok(Vec::new());
    }
    let count = len as usize;
    // 每元素至少 1 字节，数量不应超过剩余数据
    if count > buf.remaining() {
        return Err(ProtocolError::insufficient_data(count, buf.remaining()));
    }
    let mut items = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        items.push(decode_item(buf)?);
    }
    Ok(items)
}

/// Compact 数组编码（长度 VARINT+1 + 元素）
pub fn encode_compact_array<T, F, E>(
    buf: &mut BytesMut,
    items: &[T],
    mut encode_item: F,
) -> Result<(), E>
where
    F: FnMut(&mut BytesMut, &T) -> Result<(), E>,
{
    encode_unsigned_varint(buf, items.len() as u32 + 1);
    for item in items {
        encode_item(buf, item)?;
    }
    Ok(())
}

/// Compact 数组解码
pub fn decode_compact_array<T, F>(buf: &mut Bytes, decode_item: F) -> ProtocolResult<Vec<T>>
where
    F: Fn(&mut Bytes) -> ProtocolResult<T>,
{
    let len = decode_unsigned_varint_checked(buf)? as usize;
    if len == 0 {
        return Ok(Vec::new());
    }
    let count = len - 1;
    // 每元素至少 1 字节，数量不应超过剩余数据
    if count > buf.remaining() {
        return Err(ProtocolError::insufficient_data(count, buf.remaining()));
    }
    let mut items = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        items.push(decode_item(buf)?);
    }
    Ok(items)
}

/// 传统数组大小
pub fn array_size<T, F>(items: &[T], size_item: F) -> usize
where
    F: Fn(&T) -> usize,
{
    let mut total = 4;
    for item in items {
        total += size_item(item);
    }
    total
}

/// Compact 数组大小
pub fn compact_array_size<T, F>(items: &[T], size_item: F) -> usize
where
    F: Fn(&T) -> usize,
{
    let mut total = varint_len(items.len() as u32 + 1);
    for item in items {
        total += size_item(item);
    }
    total
}

/// 传统可空数组编码（INT32 元素个数，-1 表示 null）
pub fn encode_nullable_array<T, F, E>(
    buf: &mut BytesMut,
    items: &Option<Vec<T>>,
    encode_item: F,
) -> Result<(), E>
where
    F: FnMut(&mut BytesMut, &T) -> Result<(), E>,
{
    match items {
        Some(items) => encode_array(buf, items, encode_item),
        None => {
            buf.put_i32(-1);
            Ok(())
        }
    }
}

/// 传统可空数组解码（INT32 元素个数，负数表示 null）
///
/// 与 Kafka 客户端一致：任何负数长度都解码为 `null`（编码端固定写 -1）。
pub fn decode_nullable_array<T, F>(
    buf: &mut Bytes,
    decode_item: F,
) -> ProtocolResult<Option<Vec<T>>>
where
    F: Fn(&mut Bytes) -> ProtocolResult<T>,
{
    if buf.remaining() < 4 {
        return Err(ProtocolError::insufficient_data(4, buf.remaining()));
    }
    let len = buf.get_i32();
    if len < 0 {
        return Ok(None);
    }
    let count = len as usize;
    if count > buf.remaining() {
        return Err(ProtocolError::insufficient_data(count, buf.remaining()));
    }
    let mut items = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        items.push(decode_item(buf)?);
    }
    Ok(Some(items))
}

/// Compact 可空数组编码（VARINT 元素个数 + 1，0 表示 null）
pub fn encode_compact_nullable_array<T, F, E>(
    buf: &mut BytesMut,
    items: &Option<Vec<T>>,
    encode_item: F,
) -> Result<(), E>
where
    F: FnMut(&mut BytesMut, &T) -> Result<(), E>,
{
    match items {
        Some(items) => encode_compact_array(buf, items, encode_item),
        None => {
            encode_unsigned_varint(buf, 0);
            Ok(())
        }
    }
}

/// Compact 可空数组解码（VARINT 元素个数 + 1，0 表示 null）
pub fn decode_compact_nullable_array<T, F>(
    buf: &mut Bytes,
    decode_item: F,
) -> ProtocolResult<Option<Vec<T>>>
where
    F: Fn(&mut Bytes) -> ProtocolResult<T>,
{
    let len = decode_unsigned_varint_checked(buf)? as usize;
    if len == 0 {
        return Ok(None);
    }
    let count = len - 1;
    if count > buf.remaining() {
        return Err(ProtocolError::insufficient_data(count, buf.remaining()));
    }
    let mut items = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        items.push(decode_item(buf)?);
    }
    Ok(Some(items))
}

/// 可空数组大小（传统格式）：`None` 与空数组均为 4 字节
pub fn nullable_array_size<T, F>(items: &Option<Vec<T>>, size_item: F) -> usize
where
    F: Fn(&T) -> usize,
{
    array_size(items.as_deref().unwrap_or(&[]), size_item)
}

/// Compact 可空数组大小：`None` 与空数组均为 1 字节 varint(1)
pub fn compact_nullable_array_size<T, F>(items: &Option<Vec<T>>, size_item: F) -> usize
where
    F: Fn(&T) -> usize,
{
    compact_array_size(items.as_deref().unwrap_or(&[]), size_item)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_varint_rejects_truncated_input() {
        let mut buf = Bytes::from_static(&[0x80]);
        assert!(decode_unsigned_varint_checked(&mut buf).is_err());
    }

    #[test]
    fn checked_varint_rejects_too_many_bytes() {
        let mut buf = Bytes::from_static(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01]);
        assert!(decode_unsigned_varint_checked(&mut buf).is_err());
    }

    #[test]
    fn checked_varint_roundtrips() {
        for value in [0, 1, 127, 128, 300, u32::MAX] {
            let mut buf = BytesMut::new();
            encode_unsigned_varint(&mut buf, value);
            let mut bytes = buf.freeze();
            assert_eq!(decode_unsigned_varint_checked(&mut bytes).unwrap(), value);
            assert!(bytes.is_empty());
        }
    }

    #[test]
    fn varint_len_usize_matches_encoding_for_wide_values() {
        for value in [0usize, 1, 127, 128, 16_383, 16_384, u32::MAX as usize] {
            let mut buf = BytesMut::new();
            encode_unsigned_varint(&mut buf, value as u32);
            assert_eq!(varint_len_usize(value), buf.len());
        }
        // Values beyond u32 are only used for size estimation; the encoding
        // helper must not truncate or panic.
        let wide = (u32::MAX as usize) + 1;
        assert_eq!(varint_len_usize(wide), 5);
        assert_eq!(
            varint_len_usize(usize::MAX),
            (usize::BITS as usize).div_ceil(7)
        );
    }

    #[test]
    fn non_nullable_negative_lengths_are_errors() {
        let mut string = Bytes::from_static(&[0xFF, 0xFF]);
        assert!(decode_string(&mut string).is_err());

        let mut bytes = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(decode_bytes(&mut bytes).is_err());

        let mut compact = Bytes::from_static(&[0x00]);
        assert!(decode_compact_string(&mut compact).is_err());
    }

    #[test]
    fn nullable_bytes_distinguish_null_and_empty() {
        // Classic: -1 = null, 0 = empty.
        let mut buf = BytesMut::new();
        encode_nullable_bytes(&mut buf, &None);
        assert_eq!(&buf[..], &[0xFF, 0xFF, 0xFF, 0xFF]);
        assert_eq!(nullable_bytes_size(&None), buf.len());
        let mut bytes = buf.freeze();
        assert_eq!(decode_nullable_bytes(&mut bytes).unwrap(), None);
        assert!(bytes.is_empty());

        let mut buf = BytesMut::new();
        encode_nullable_bytes(&mut buf, &Some(Bytes::new()));
        assert_eq!(&buf[..], &[0, 0, 0, 0]);
        assert_eq!(nullable_bytes_size(&Some(Bytes::new())), buf.len());
        let mut bytes = buf.freeze();
        assert_eq!(
            decode_nullable_bytes(&mut bytes).unwrap(),
            Some(Bytes::new())
        );

        // Compact: 0 = null, 1 = empty.
        let mut buf = BytesMut::new();
        encode_compact_nullable_bytes(&mut buf, &None);
        assert_eq!(&buf[..], &[0x00]);
        assert_eq!(compact_nullable_bytes_size(&None), buf.len());
        let mut bytes = buf.freeze();
        assert_eq!(decode_compact_nullable_bytes(&mut bytes).unwrap(), None);

        let mut buf = BytesMut::new();
        encode_compact_nullable_bytes(&mut buf, &Some(Bytes::from_static(b"ab")));
        assert_eq!(&buf[..], &[0x03, b'a', b'b']);
        assert_eq!(
            compact_nullable_bytes_size(&Some(Bytes::from_static(b"ab"))),
            buf.len()
        );
        let mut bytes = buf.freeze();
        assert_eq!(
            decode_compact_nullable_bytes(&mut bytes).unwrap(),
            Some(Bytes::from_static(b"ab"))
        );
    }

    #[test]
    fn nullable_bytes_reject_invalid_lengths() {
        // Kafka decoders treat any negative nullable length as null.
        let mut buf = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFE]);
        assert_eq!(decode_nullable_bytes(&mut buf).unwrap(), None);

        let mut buf = Bytes::from_static(&[0, 0, 0, 4, 1, 2]);
        assert!(decode_nullable_bytes(&mut buf).is_err());

        let mut buf = Bytes::from_static(&[0x05, 1, 2]);
        assert!(decode_compact_nullable_bytes(&mut buf).is_err());
    }

    #[test]
    fn nullable_arrays_distinguish_null_and_empty() {
        let item_decode = |b: &mut Bytes| read_i32(b);

        // Classic: -1 = null, 0 = empty.
        let mut buf = BytesMut::new();
        encode_nullable_array::<i32, _, ProtocolError>(&mut buf, &None, |b, v| {
            b.put_i32(*v);
            Ok(())
        })
        .unwrap();
        assert_eq!(&buf[..], &[0xFF, 0xFF, 0xFF, 0xFF]);
        assert_eq!(nullable_array_size(&None::<Vec<i32>>, |_| 4), buf.len());
        let mut bytes = buf.freeze();
        assert_eq!(
            decode_nullable_array(&mut bytes, item_decode).unwrap(),
            None
        );

        let mut buf = BytesMut::new();
        encode_nullable_array::<i32, _, ProtocolError>(&mut buf, &Some(vec![]), |b, v| {
            b.put_i32(*v);
            Ok(())
        })
        .unwrap();
        assert_eq!(&buf[..], &[0, 0, 0, 0]);
        assert_eq!(
            nullable_array_size(&Some(Vec::<i32>::new()), |_| 4),
            buf.len()
        );
        let mut bytes = buf.freeze();
        assert_eq!(
            decode_nullable_array(&mut bytes, item_decode).unwrap(),
            Some(vec![])
        );

        // Compact: 0 = null, 1 = empty.
        let mut buf = BytesMut::new();
        encode_compact_nullable_array::<i32, _, ProtocolError>(&mut buf, &None, |b, v| {
            b.put_i32(*v);
            Ok(())
        })
        .unwrap();
        assert_eq!(&buf[..], &[0x00]);
        assert_eq!(
            compact_nullable_array_size(&None::<Vec<i32>>, |_| 4),
            buf.len()
        );
        let mut bytes = buf.freeze();
        assert_eq!(
            decode_compact_nullable_array(&mut bytes, item_decode).unwrap(),
            None
        );

        let mut buf = BytesMut::new();
        encode_compact_nullable_array::<i32, _, ProtocolError>(&mut buf, &Some(vec![7]), |b, v| {
            b.put_i32(*v);
            Ok(())
        })
        .unwrap();
        assert_eq!(&buf[..], &[0x02, 0, 0, 0, 7]);
        assert_eq!(
            compact_nullable_array_size(&Some(vec![7i32]), |_| 4),
            buf.len()
        );
        let mut bytes = buf.freeze();
        assert_eq!(
            decode_compact_nullable_array(&mut bytes, item_decode).unwrap(),
            Some(vec![7])
        );
    }

    #[test]
    fn nullable_arrays_reject_invalid_lengths() {
        let item_decode = |b: &mut Bytes| read_i32(b);
        let mut buf = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFE]);
        assert_eq!(decode_nullable_array(&mut buf, item_decode).unwrap(), None);
        let mut buf = Bytes::from_static(&[0, 0, 0, 4, 0, 0, 0, 1]);
        assert!(decode_nullable_array(&mut buf, item_decode).is_err());
        let mut buf = Bytes::from_static(&[0x05, 0, 0, 0, 1]);
        assert!(decode_compact_nullable_array(&mut buf, item_decode).is_err());
    }
}
