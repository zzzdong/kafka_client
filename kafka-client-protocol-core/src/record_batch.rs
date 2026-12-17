// src/record_batch.rs
//! Kafka Record Batch 完整实现
//!
//! 参考: <https://kafka.apache.org/documentation/#recordbatch>

use crate::error::{ProtocolError, ProtocolResult};
use crate::message::Message;
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Kafka Record Batch - 消息批次
///
/// 这是 Kafka 消息格式的核心结构，包含多条 Record
#[derive(Debug, Clone, PartialEq)]
pub struct RecordBatch {
    /// 基础偏移量 (8 bytes)
    pub base_offset: i64,
    /// 批次长度 (4 bytes) - 不包含 base_offset 和 length 本身
    pub batch_length: i32,
    /// 分区 leader epoch (4 bytes)
    pub partition_leader_epoch: i32,
    /// Magic 字节 (1 byte) - 当前版本为 2
    pub magic: i8,
    /// CRC 校验 (4 bytes) - 覆盖从 attributes 到 records 结束的所有数据
    pub crc: u32,
    /// 属性 (2 bytes) - 包含压缩类型等信息
    pub attributes: i16,
    /// 最后一条记录的偏移量增量 (4 bytes)
    pub last_offset_delta: i32,
    /// 第一条记录的时间戳 (8 bytes)
    pub first_timestamp: i64,
    /// 最大时间戳 (8 bytes)
    pub max_timestamp: i64,
    /// 生产者 ID (8 bytes) - 用于幂等性
    pub producer_id: i64,
    /// 生产者 epoch (2 bytes)
    pub producer_epoch: i16,
    /// 基础序列号 (4 bytes)
    pub base_sequence: i32,
    /// 记录数量 (4 bytes)
    pub records_count: i32,
    /// 记录列表
    pub records: Vec<Record>,
}

impl Default for RecordBatch {
    fn default() -> Self {
        Self {
            base_offset: 0,
            batch_length: 0,
            partition_leader_epoch: -1,
            magic: 2,
            crc: 0,
            attributes: 0,
            last_offset_delta: 0,
            first_timestamp: 0,
            max_timestamp: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records_count: 0,
            records: Vec::new(),
        }
    }
}

/// Record batch attribute bits (per the Kafka record batch specification).
pub mod attributes {
    /// Compression codec mask (bits 0-2).
    pub const COMPRESSION_MASK: i16 = 0x07;
    /// Timestamp type bit (bit 3).
    pub const TIMESTAMP_TYPE: i16 = 0x08;
    /// Transactional bit (bit 4) — the batch belongs to a transaction.
    pub const TRANSACTIONAL: i16 = 0x10;
    /// Control batch bit (bit 5) — transaction markers carry no user data.
    pub const CONTROL_BATCH: i16 = 0x20;
}

impl RecordBatch {
    /// Returns `true` if this is a control batch (transaction marker).
    ///
    /// Control batches (abort/commit markers) occupy offsets but carry no
    /// user data; consumers must skip them while still advancing their
    /// fetch position.
    pub fn is_control_batch(&self) -> bool {
        // Attribute bit 5 marks control batches (Kafka record batch spec).
        self.attributes & attributes::CONTROL_BATCH != 0
    }
}

/// Kafka Record - 单条消息
///
/// 使用变长编码，包含消息键、值和头信息
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    /// 消息长度 (varint)
    pub length: i32,
    /// 消息属性 (1 byte)
    pub attributes: i8,
    /// 时间戳增量 (varint)
    pub timestamp_delta: i64,
    /// 偏移量增量 (varint)
    pub offset_delta: i32,
    /// 消息键 (varint bytes, -1 表示 null)
    pub key: Option<Bytes>,
    /// 消息值 (varint bytes, -1 表示 null)
    pub value: Option<Bytes>,
    /// 消息头数量 (varint)
    pub headers_count: i32,
    /// 消息头列表
    pub headers: Vec<Header>,
}

/// 消息头 - 键值对
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Header {
    /// 头键 (varint string)
    pub key: String,
    /// 头值 (varint bytes, -1 表示 null)
    pub value: Option<Bytes>,
}

/// 压缩类型
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(i16)]
pub enum CompressionType {
    /// 无压缩（attributes 低 3 位 = 0）
    #[default]
    None = 0,
    /// GZIP（标准 gzip 流；attributes 低 3 位 = 1）
    Gzip = 1,
    /// Snappy（Kafka 使用 Xerial framing：magic `\x82SNAPPY\x00` + version +
    /// compat + 分块 length-prefixed raw snappy；attributes 低 3 位 = 2）
    Snappy = 2,
    /// LZ4（标准 LZ4 frame 格式；attributes 低 3 位 = 3）
    Lz4 = 3,
    /// Zstandard（标准 zstd frame；attributes 低 3 位 = 4）
    Zstd = 4,
}

impl CompressionType {
    /// 从 attributes 提取压缩类型
    pub fn from_attributes(attrs: i16) -> Self {
        match attrs & 0x07 {
            0 => CompressionType::None,
            1 => CompressionType::Gzip,
            2 => CompressionType::Snappy,
            3 => CompressionType::Lz4,
            4 => CompressionType::Zstd,
            _ => CompressionType::None,
        }
    }

    /// 转换为 attributes 中的压缩类型位
    pub fn to_bits(self) -> i16 {
        self as i16
    }
}

// ============================================================================
// RecordBatch 实现
// ============================================================================

impl RecordBatch {
    /// 创建新的 RecordBatch
    pub fn new(base_offset: i64) -> Self {
        Self {
            base_offset,
            magic: 2,
            ..Default::default()
        }
    }

    /// 添加记录
    pub fn add_record(&mut self, record: Record) {
        self.records.push(record);
        self.records_count = self.records.len() as i32;
        self.last_offset_delta = self.records_count - 1;
    }

    /// 设置压缩类型。
    ///
    /// 该类型写入 `attributes` 的低 3 位，并在 [`Message::encode`] 时真正压缩
    /// records 部分（gzip / Kafka-xerial-snappy / LZ4 frame / zstd）。其它
    /// attribute 位（timestamp type、transactional、control）保持不变。
    pub fn with_compression(mut self, compression: CompressionType) -> Self {
        self.attributes = (self.attributes & !0x07) | compression.to_bits();
        self
    }

    /// 获取压缩类型
    pub fn compression_type(&self) -> CompressionType {
        CompressionType::from_attributes(self.attributes)
    }

    /// 计算 CRC32C（Castagnoli）校验值
    fn calculate_crc(data: &[u8]) -> u32 {
        crc32c::crc32c(data)
    }

    /// 编码为字节数组（从 `partition_leader_epoch` 到 records 末尾，不含
    /// `base_offset` 和 `batch_length`）。
    ///
    /// 压缩批次的线格式（Kafka record batch v2）：
    /// - `attributes` 的低 3 位记录压缩类型；
    /// - `records_count` 始终是**逻辑**记录数，不是压缩后的字节数；
    /// - records 部分是“按属性压缩后的整块 records 字节”；
    /// - `batch_length` 是从 `partition_leader_epoch` 到压缩后 records 末尾
    ///   的实际字节数；
    /// - CRC32C 覆盖从 `attributes` 到压缩后 records 末尾的全部字节（含压缩
    ///   数据，故解码端可以先验 CRC 再解压）。
    ///
    /// `records_count` 的线值由 `self.records.len()` 推导，保证不会与 payload
    /// 中的实际记录数不一致（结构体字段仅作为解码结果/兼容缓存）。
    fn encode_to_bytes(&self) -> ProtocolResult<BytesMut> {
        if self.magic != 2 {
            return Err(ProtocolError::invalid_data(format!(
                "Unsupported RecordBatch magic for encoding: {}, expected 2",
                self.magic
            )));
        }
        // Reject unknown compression codec bits instead of silently writing an
        // uncompressed body under a reserved codec id.
        let codec_bits = self.attributes & attributes::COMPRESSION_MASK;
        if codec_bits > CompressionType::Zstd.to_bits() {
            return Err(ProtocolError::invalid_data(format!(
                "Unsupported RecordBatch compression codec bits for encoding: {codec_bits}"
            )));
        }
        let compression = CompressionType::from_attributes(self.attributes);

        // 先按未压缩格式编码所有记录，再按 attributes 压缩整块 records。
        let mut raw_records = BytesMut::new();
        for record in &self.records {
            record.encode(&mut raw_records)?;
        }
        ensure_encodable_records_size(raw_records.len())?;

        let records_bytes = compress_records(&raw_records, compression)?;
        // 逻辑记录数，与压缩无关。
        let records_count = self.records.len() as i32;

        let mut buf = BytesMut::new();
        // 写入 batch 头部（不包含 base_offset 和 batch_length）
        buf.put_i32(self.partition_leader_epoch);
        buf.put_i8(self.magic);
        // CRC 占位，稍后填充
        let crc_position = buf.len();
        buf.put_u32(0);
        buf.put_i16(self.attributes);
        buf.put_i32(self.last_offset_delta);
        buf.put_i64(self.first_timestamp);
        buf.put_i64(self.max_timestamp);
        buf.put_i64(self.producer_id);
        buf.put_i16(self.producer_epoch);
        buf.put_i32(self.base_sequence);
        buf.put_i32(records_count);
        buf.extend_from_slice(&records_bytes);

        // 计算 CRC：从 attributes 开始（跳过 partition_leader_epoch、magic 和 CRC 本身）
        let crc_data = &buf[9..];
        let crc = Self::calculate_crc(crc_data);

        // 回填 CRC
        let crc_bytes = crc.to_be_bytes();
        buf[crc_position..crc_position + 4].copy_from_slice(&crc_bytes);

        Ok(buf)
    }

    /// 从字节数组解码 RecordBatch（不包含 base_offset 和 batch_length）
    fn decode_from_bytes(buf: &mut Bytes) -> ProtocolResult<Self> {
        if buf.remaining() < 4 {
            return Err(ProtocolError::insufficient_data(4, buf.remaining()));
        }
        let partition_leader_epoch = buf.get_i32();

        if buf.remaining() < 1 {
            return Err(ProtocolError::insufficient_data(1, buf.remaining()));
        }
        let magic = buf.get_i8();

        if magic != 2 {
            return Err(ProtocolError::invalid_data(format!(
                "Unsupported RecordBatch magic: {}, expected 2",
                magic
            )));
        }

        if buf.remaining() < 4 {
            return Err(ProtocolError::insufficient_data(4, buf.remaining()));
        }
        // 保存 CRC 校验区域快照（attributes 到 records 结束）
        let crc_snapshot = buf.slice(..);
        let crc = buf.get_u32();

        // Validate the checksum before parsing (and before any decompression):
        // malformed data must not be able to drive allocations or CPU work.
        // CRC covers everything from `attributes` through the end of the batch.
        let calculated_crc = Self::calculate_crc(&crc_snapshot[4..]);
        if calculated_crc != crc {
            return Err(ProtocolError::CrcMismatch {
                expected: crc,
                actual: calculated_crc,
            });
        }

        if buf.remaining() < 2 {
            return Err(ProtocolError::insufficient_data(2, buf.remaining()));
        }
        let attributes = buf.get_i16();

        // Reject unknown compression codec bits instead of mis-parsing the
        // records section as uncompressed data.
        let codec_bits = attributes & attributes::COMPRESSION_MASK;
        if codec_bits > CompressionType::Zstd.to_bits() {
            return Err(ProtocolError::invalid_data(format!(
                "Unsupported RecordBatch compression codec bits: {codec_bits}"
            )));
        }

        if buf.remaining() < 4 {
            return Err(ProtocolError::insufficient_data(4, buf.remaining()));
        }
        let last_offset_delta = buf.get_i32();

        if buf.remaining() < 8 {
            return Err(ProtocolError::insufficient_data(8, buf.remaining()));
        }
        let first_timestamp = buf.get_i64();

        if buf.remaining() < 8 {
            return Err(ProtocolError::insufficient_data(8, buf.remaining()));
        }
        let max_timestamp = buf.get_i64();

        if buf.remaining() < 8 {
            return Err(ProtocolError::insufficient_data(8, buf.remaining()));
        }
        let producer_id = buf.get_i64();

        if buf.remaining() < 2 {
            return Err(ProtocolError::insufficient_data(2, buf.remaining()));
        }
        let producer_epoch = buf.get_i16();

        if buf.remaining() < 4 {
            return Err(ProtocolError::insufficient_data(4, buf.remaining()));
        }
        let base_sequence = buf.get_i32();

        if buf.remaining() < 4 {
            return Err(ProtocolError::insufficient_data(4, buf.remaining()));
        }
        let records_count = buf.get_i32();

        // 解码 records（处理压缩）
        if records_count < 0 {
            return Err(ProtocolError::invalid_data("Invalid records count"));
        }
        let compression_type = CompressionType::from_attributes(attributes);
        let records_data = if compression_type != CompressionType::None {
            // 压缩：records 字段中包含压缩后的整块数据
            let compressed = buf.copy_to_bytes(buf.remaining());
            let decompressed = decompress_records(&compressed, compression_type)?;
            if records_count as usize > decompressed.len() {
                return Err(ProtocolError::invalid_data(
                    "records count exceeds decompressed batch size",
                ));
            }
            Bytes::from(decompressed)
        } else {
            if records_count as usize > buf.remaining() {
                return Err(ProtocolError::invalid_data("Invalid records count"));
            }
            buf.copy_to_bytes(buf.remaining())
        };
        let mut records_buf = records_data;
        // Do not trust the wire count for the initial allocation; grow as
        // records are actually decoded.
        let mut records = Vec::with_capacity((records_count as usize).min(4096));
        for _ in 0..records_count {
            records.push(Record::decode(&mut records_buf)?);
        }
        // The records section must contain exactly `records_count` records; any
        // trailing bytes mean the header/counter and the payload disagree.
        if records_buf.has_remaining() {
            return Err(ProtocolError::invalid_data(format!(
                "RecordBatch records section has {} trailing bytes after {} records",
                records_buf.remaining(),
                records_count
            )));
        }

        Ok(RecordBatch {
            base_offset: 0,  // 由外层设置
            batch_length: 0, // 由外层计算
            partition_leader_epoch,
            magic,
            crc,
            attributes,
            last_offset_delta,
            first_timestamp,
            max_timestamp,
            producer_id,
            producer_epoch,
            base_sequence,
            records_count,
            records,
        })
    }
}

// ============================================================================
// Record 实现
// ============================================================================

impl Record {
    /// 创建新的 Record
    pub fn new(offset_delta: i32, timestamp_delta: i64) -> Self {
        Self {
            offset_delta,
            timestamp_delta,
            ..Default::default()
        }
    }

    /// 设置消息键
    pub fn with_key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// 设置消息值
    pub fn with_value(mut self, value: impl Into<Bytes>) -> Self {
        self.value = Some(value.into());
        self
    }

    /// 添加消息头
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.headers.push(Header {
            key: key.into(),
            value: Some(value.into()),
        });
        self.headers_count = self.headers.len() as i32;
        self
    }

    /// 编码 Record
    fn encode(&self, buf: &mut BytesMut) -> ProtocolResult<()> {
        let mut record_buf = BytesMut::new();

        // 属性
        record_buf.put_i8(self.attributes);

        // 时间戳增量 (varint)
        encode_varint(&mut record_buf, self.timestamp_delta);

        // 偏移量增量 (varint)
        encode_varint(&mut record_buf, self.offset_delta as i64);

        // 键 (varint bytes)
        match &self.key {
            Some(key) => {
                encode_varint(&mut record_buf, key.len() as i64);
                record_buf.extend_from_slice(key);
            }
            None => {
                encode_varint(&mut record_buf, -1);
            }
        }

        // 值 (varint bytes)
        match &self.value {
            Some(value) => {
                encode_varint(&mut record_buf, value.len() as i64);
                record_buf.extend_from_slice(value);
            }
            None => {
                encode_varint(&mut record_buf, -1);
            }
        }

        // 头数量 (varint)
        encode_varint(&mut record_buf, self.headers.len() as i64);

        // 头
        for header in &self.headers {
            header.encode(&mut record_buf)?;
        }

        // 写入长度 + 内容
        encode_varint(buf, record_buf.len() as i64);
        buf.extend_from_slice(&record_buf);

        Ok(())
    }

    /// 解码 Record
    fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        let length_raw = decode_varint(buf)?;
        let length = usize::try_from(length_raw).map_err(|_| {
            ProtocolError::invalid_data(format!("Record length is negative: {length_raw}"))
        })?;
        let length_i32 = i32::try_from(length).map_err(|_| {
            ProtocolError::invalid_data(format!("Record length exceeds i32: {length}"))
        })?;

        if buf.remaining() < length {
            return Err(ProtocolError::insufficient_data(length, buf.remaining()));
        }
        // Bound every field read to the declared record length: a malformed
        // record must not consume bytes that belong to the next record.
        let mut record = buf.split_to(length);

        if record.remaining() < 1 {
            return Err(ProtocolError::insufficient_data(1, record.remaining()));
        }
        let attributes = record.get_i8();
        let timestamp_delta = decode_varint(&mut record)?;
        let offset_delta = decode_varint(&mut record)? as i32;

        // 键
        let key_len = decode_varint(&mut record)?;
        let key = if key_len >= 0 {
            let len = key_len as usize;
            if record.remaining() < len {
                return Err(ProtocolError::insufficient_data(len, record.remaining()));
            }
            Some(record.copy_to_bytes(len))
        } else {
            None
        };

        // 值
        let value_len = decode_varint(&mut record)?;
        let value = if value_len >= 0 {
            let len = value_len as usize;
            if record.remaining() < len {
                return Err(ProtocolError::insufficient_data(len, record.remaining()));
            }
            Some(record.copy_to_bytes(len))
        } else {
            None
        };

        // 头
        let headers_count_raw = decode_varint(&mut record)?;
        if headers_count_raw < 0 || headers_count_raw as usize > record.remaining() {
            return Err(ProtocolError::invalid_data("Invalid headers count"));
        }
        let headers_count = headers_count_raw as i32;
        let mut headers = Vec::with_capacity(headers_count as usize);
        for _ in 0..headers_count {
            headers.push(Header::decode(&mut record)?);
        }

        if record.remaining() != 0 {
            return Err(ProtocolError::invalid_data(format!(
                "Record has {} trailing byte(s) after declared length {length}",
                record.remaining()
            )));
        }

        Ok(Record {
            length: length_i32,
            attributes,
            timestamp_delta,
            offset_delta,
            key,
            value,
            headers_count,
            headers,
        })
    }
}

// ============================================================================
// Header 实现
// ============================================================================

impl Header {
    /// 编码 Header
    fn encode(&self, buf: &mut BytesMut) -> ProtocolResult<()> {
        // 键 (varint string)
        encode_varint(buf, self.key.len() as i64);
        buf.extend_from_slice(self.key.as_bytes());

        // 值 (varint bytes)
        match &self.value {
            Some(value) => {
                encode_varint(buf, value.len() as i64);
                buf.extend_from_slice(value);
            }
            None => {
                encode_varint(buf, -1);
            }
        }

        Ok(())
    }

    /// 解码 Header
    fn decode(buf: &mut Bytes) -> ProtocolResult<Self> {
        // 键
        let key_len = decode_varint(buf)?;
        if key_len < 0 {
            return Err(ProtocolError::invalid_data("Header key cannot be null"));
        }
        let key_len = key_len as usize;
        if buf.remaining() < key_len {
            return Err(ProtocolError::insufficient_data(key_len, buf.remaining()));
        }
        let key = String::from_utf8_lossy(&buf.copy_to_bytes(key_len)).to_string();

        // 值
        let value_len = decode_varint(buf)?;
        let value = if value_len >= 0 {
            let len = value_len as usize;
            if buf.remaining() < len {
                return Err(ProtocolError::insufficient_data(len, buf.remaining()));
            }
            Some(buf.copy_to_bytes(len))
        } else {
            None
        };

        Ok(Header { key, value })
    }
}

// ============================================================================
// Message trait 实现
// ============================================================================

impl RecordBatch {
    /// Decode every record batch contained in a Kafka `records` byte buffer.
    ///
    /// A Kafka `records` field is a sequence of record batches (a fetch
    /// response may pack several batches for one partition). The
    /// [`Message::decode`] implementation consumes exactly one batch; this
    /// helper iterates until the buffer is empty, so callers that need all
    /// records in a response can decode the whole record set.
    ///
    /// Returns an error for truncated batches or trailing bytes that do not
    /// form a complete batch.
    pub fn decode_all(buf: &mut Bytes) -> ProtocolResult<Vec<Self>> {
        let mut batches = Vec::new();
        while !buf.is_empty() {
            batches.push(<Self as Message>::decode(buf, 0)?);
        }
        Ok(batches)
    }
}

impl Message for RecordBatch {
    fn type_name() -> &'static str {
        "RecordBatch"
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
        // 先编码 batch 内容：失败时不向 buf 写入任何部分帧。
        let batch_bytes = self.encode_to_bytes()?;

        // 写入 base_offset
        buf.put_i64(self.base_offset);

        // 写入 batch_length
        buf.put_i32(batch_bytes.len() as i32);

        // 写入 batch 内容
        buf.extend_from_slice(&batch_bytes);

        Ok(())
    }

    fn flexible_encode(&self, buf: &mut BytesMut, _version: i16) -> ProtocolResult<()> {
        // RecordBatch 不支持 flexible 格式，与 encode 相同
        self.encode(buf, _version)
    }

    fn decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        let total_bytes = buf.remaining();

        if buf.remaining() < 8 {
            return Err(ProtocolError::insufficient_data(8, buf.remaining()));
        }
        let base_offset = buf.get_i64();

        if buf.remaining() < 4 {
            return Err(ProtocolError::insufficient_data(4, buf.remaining()));
        }
        let batch_length = buf.get_i32();

        if batch_length < 0 {
            return Err(ProtocolError::invalid_data(format!(
                "RecordBatch header: total_buf={}, base_offset={}, batch_length={} (negative!)",
                total_bytes, base_offset, batch_length,
            )));
        }

        if buf.remaining() < batch_length as usize {
            return Err(ProtocolError::insufficient_data(
                batch_length as usize,
                buf.remaining(),
            ));
        }

        let mut batch_data = buf.copy_to_bytes(batch_length as usize);
        let mut batch = Self::decode_from_bytes(&mut batch_data)?;
        batch.base_offset = base_offset;
        batch.batch_length = batch_length;

        Ok(batch)
    }

    fn flexible_decode(buf: &mut Bytes, _version: i16) -> ProtocolResult<Self> {
        // RecordBatch 不支持 flexible 格式，与 decode 相同
        Self::decode(buf, _version)
    }

    fn size(&self, _version: i16) -> usize {
        let batch_bytes = self.encode_to_bytes();
        match batch_bytes {
            Ok(b) => 8 + 4 + b.len(),
            Err(_) => 0,
        }
    }

    fn flexible_size(&self, _version: i16) -> usize {
        self.size(_version)
    }
}

// ============================================================================
// 辅助函数
// ============================================================================

/// ZigZag 编码 - 将有符号整数映射到无符号整数
fn zigzag_encode(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

/// ZigZag 解码
fn zigzag_decode(n: u64) -> i64 {
    ((n >> 1) as i64) ^ (-((n & 1) as i64))
}

/// 编码变长整数
fn encode_varint(buf: &mut BytesMut, value: i64) {
    let mut n = zigzag_encode(value);
    while n >= 0x80 {
        buf.put_u8(((n & 0x7f) as u8) | 0x80);
        n >>= 7;
    }
    buf.put_u8(n as u8);
}

/// 解码变长整数
fn decode_varint(buf: &mut Bytes) -> ProtocolResult<i64> {
    let mut result: u64 = 0;
    let mut shift = 0;

    loop {
        if !buf.has_remaining() {
            return Err(ProtocolError::insufficient_data(1, 0));
        }

        let byte = buf.get_u8();
        result |= ((byte & 0x7f) as u64) << shift;

        if (byte & 0x80) == 0 {
            break;
        }

        shift += 7;
        if shift >= 64 {
            return Err(ProtocolError::invalid_data("Varint too long"));
        }
    }

    Ok(zigzag_decode(result))
}

// ============================================================================
// 压缩/解压辅助函数
// ============================================================================

/// Hard cap for a single decompressed record batch. Compressed input is
/// already bounded by the frame limit; this prevents a small "zip bomb" batch
/// from expanding without bound during decode.
const MAX_DECOMPRESSED_BATCH_BYTES: usize = 128 * 1024 * 1024;

/// 编码侧上限：未压缩 records 超过该值时拒绝编码，保证编码产物一定能被本
/// 解码器（以及 broker 的默认上限）接受，避免在压缩前先分配无界内存。
const MAX_ENCODE_RECORDS_BYTES: usize = MAX_DECOMPRESSED_BATCH_BYTES;

/// zstd 压缩级别（与 Kafka 客户端默认级别一致）。
const ZSTD_COMPRESSION_LEVEL: i32 = 3;

/// Xerial Snappy framing（Kafka 对 record batch 的 Snappy 约定）的 magic。
///
/// 线格式：`\x82SNAPPY\x00` + 版本(i32 BE, 1) + 兼容版本(i32 BE, 1) 后跟若干
/// 数据块，每块为 `压缩长度(i32 BE)` + 原始 Snappy 块（非 framing 的 raw
/// snappy）。Kafka Java 客户端用 `SnappyOutputStream`/`SnappyInputStream`
/// 读写该格式；裸 `snap::raw` 块与之不兼容。
const SNAPPY_XERIAL_MAGIC: [u8; 8] = [0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0x00];
const SNAPPY_XERIAL_VERSION: i32 = 1;
const SNAPPY_XERIAL_COMPAT_VERSION: i32 = 1;
const SNAPPY_XERIAL_HEADER_LEN: usize = 16;
/// Xerial 块大小：每块最多 32 KiB 未压缩数据（Kafka/Java 实现约定）。
const SNAPPY_BLOCK_SIZE: usize = 32 * 1024;

/// 校验待编码的未压缩 records 大小不超过上限。
fn ensure_encodable_records_size(raw_len: usize) -> ProtocolResult<()> {
    if raw_len > MAX_ENCODE_RECORDS_BYTES {
        return Err(ProtocolError::invalid_data(format!(
            "RecordBatch records ({} bytes) exceed the {} byte encode limit",
            raw_len, MAX_ENCODE_RECORDS_BYTES
        )));
    }
    Ok(())
}

/// 按压缩类型压缩 records 字节。
fn compress_records(raw: &[u8], compression: CompressionType) -> ProtocolResult<BytesMut> {
    use std::io::Write;

    match compression {
        CompressionType::None => Ok(BytesMut::from(raw)),
        CompressionType::Gzip => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder
                .write_all(raw)
                .map_err(|e| ProtocolError::invalid_data(format!("Gzip compress error: {e}")))?;
            let compressed = encoder
                .finish()
                .map_err(|e| ProtocolError::invalid_data(format!("Gzip compress error: {e}")))?;
            Ok(BytesMut::from(compressed.as_slice()))
        }
        CompressionType::Snappy => {
            let compressed = compress_snappy_xerial(raw)?;
            Ok(BytesMut::from(compressed.as_slice()))
        }
        CompressionType::Lz4 => {
            // Kafka 的 LZ4 是标准 LZ4 frame 格式（带帧头/块长度/结束标记）。
            let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
            encoder
                .write_all(raw)
                .map_err(|e| ProtocolError::invalid_data(format!("LZ4 compress error: {e}")))?;
            let compressed = encoder
                .finish()
                .map_err(|e| ProtocolError::invalid_data(format!("LZ4 compress error: {e}")))?;
            Ok(BytesMut::from(compressed.as_slice()))
        }
        CompressionType::Zstd => {
            let compressed = zstd::encode_all(raw, ZSTD_COMPRESSION_LEVEL)
                .map_err(|e| ProtocolError::invalid_data(format!("Zstd compress error: {e}")))?;
            Ok(BytesMut::from(compressed.as_slice()))
        }
    }
}

/// 以 Xerial framing 压缩 Snappy（Kafka 兼容编码）。
///
/// 输入按 32 KiB 分块，每块独立做 raw snappy 压缩后写成 `len(i32 BE) + block`。
/// 空输入产生仅含 16 字节头的合法流。
fn compress_snappy_xerial(raw: &[u8]) -> ProtocolResult<Vec<u8>> {
    let mut out = Vec::with_capacity(raw.len() / 2 + SNAPPY_XERIAL_HEADER_LEN + 16);
    out.extend_from_slice(&SNAPPY_XERIAL_MAGIC);
    out.extend_from_slice(&SNAPPY_XERIAL_VERSION.to_be_bytes());
    out.extend_from_slice(&SNAPPY_XERIAL_COMPAT_VERSION.to_be_bytes());

    let mut encoder = snap::raw::Encoder::new();
    for block in raw.chunks(SNAPPY_BLOCK_SIZE) {
        let max_len = snap::raw::max_compress_len(block.len());
        if max_len == 0 {
            return Err(ProtocolError::invalid_data(format!(
                "Snappy block too large to encode: {} bytes",
                block.len()
            )));
        }
        let mut block_buf = vec![0u8; max_len];
        let compressed_len = encoder
            .compress(block, &mut block_buf)
            .map_err(|e| ProtocolError::invalid_data(format!("Snappy compress error: {e}")))?;
        if compressed_len > i32::MAX as usize {
            return Err(ProtocolError::invalid_data(
                "Snappy block exceeds i32::MAX bytes",
            ));
        }
        out.extend_from_slice(&(compressed_len as i32).to_be_bytes());
        out.extend_from_slice(&block_buf[..compressed_len]);
    }
    Ok(out)
}

/// 解压 Snappy records：优先按 Xerial framing 解析，不匹配时回退到裸
/// raw-snappy 块（兼容旧数据/非 Kafka 生产者）。
fn decompress_snappy(compressed: &[u8]) -> ProtocolResult<Vec<u8>> {
    if compressed.len() >= SNAPPY_XERIAL_HEADER_LEN
        && compressed[..SNAPPY_XERIAL_MAGIC.len()] == SNAPPY_XERIAL_MAGIC
    {
        return decompress_snappy_xerial(compressed);
    }

    // Raw snappy fallback.
    let len = snap::raw::decompress_len(compressed)
        .map_err(|e| ProtocolError::invalid_data(format!("Snappy decompress error: {e}")))?;
    if len > MAX_DECOMPRESSED_BATCH_BYTES {
        return Err(ProtocolError::invalid_data(format!(
            "Snappy decompressed batch exceeds {} bytes",
            MAX_DECOMPRESSED_BATCH_BYTES
        )));
    }
    let mut output = vec![0u8; len];
    snap::raw::Decoder::new()
        .decompress(compressed, &mut output)
        .map_err(|e| ProtocolError::invalid_data(format!("Snappy decompress error: {e}")))?;
    Ok(output)
}

/// 解压 Xerial framing 的 Snappy 流。
fn decompress_snappy_xerial(data: &[u8]) -> ProtocolResult<Vec<u8>> {
    let version = i32::from_be_bytes([data[8], data[9], data[10], data[11]]);
    let compat = i32::from_be_bytes([data[12], data[13], data[14], data[15]]);
    if version != SNAPPY_XERIAL_VERSION {
        return Err(ProtocolError::invalid_data(format!(
            "Unsupported xerial snappy version: {version} (expected {SNAPPY_XERIAL_VERSION})"
        )));
    }
    if compat != SNAPPY_XERIAL_COMPAT_VERSION {
        return Err(ProtocolError::invalid_data(format!(
            "Unsupported xerial snappy compat version: {compat} (expected {SNAPPY_XERIAL_COMPAT_VERSION})"
        )));
    }

    let mut output = Vec::new();
    let mut decoder = snap::raw::Decoder::new();
    let mut pos = SNAPPY_XERIAL_HEADER_LEN;
    while pos < data.len() {
        if data.len() - pos < 4 {
            return Err(ProtocolError::invalid_data(
                "Truncated xerial snappy block length",
            ));
        }
        let block_len =
            i32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
        pos += 4;
        if block_len < 0 {
            return Err(ProtocolError::invalid_data(format!(
                "Negative xerial snappy block length: {block_len}"
            )));
        }
        let block_len = block_len as usize;
        if data.len() - pos < block_len {
            return Err(ProtocolError::invalid_data(
                "Xerial snappy block exceeds input length",
            ));
        }
        let block = &data[pos..pos + block_len];
        pos += block_len;

        let decompressed_len = snap::raw::decompress_len(block)
            .map_err(|e| ProtocolError::invalid_data(format!("Snappy decompress error: {e}")))?;
        if output.len() + decompressed_len > MAX_DECOMPRESSED_BATCH_BYTES {
            return Err(ProtocolError::invalid_data(format!(
                "Snappy decompressed batch exceeds {} bytes",
                MAX_DECOMPRESSED_BATCH_BYTES
            )));
        }
        let start = output.len();
        output.resize(start + decompressed_len, 0);
        decoder
            .decompress(block, &mut output[start..])
            .map_err(|e| ProtocolError::invalid_data(format!("Snappy decompress error: {e}")))?;
    }
    Ok(output)
}

fn read_batch_limited<R: std::io::Read>(reader: R, compression: &str) -> ProtocolResult<Vec<u8>> {
    use std::io::Read;
    let mut decompressed = Vec::new();
    reader
        .take(MAX_DECOMPRESSED_BATCH_BYTES as u64 + 1)
        .read_to_end(&mut decompressed)
        .map_err(|e| {
            ProtocolError::invalid_data(format!("{} decompress error: {}", compression, e))
        })?;
    if decompressed.len() > MAX_DECOMPRESSED_BATCH_BYTES {
        return Err(ProtocolError::invalid_data(format!(
            "{} decompressed batch exceeds {} bytes",
            compression, MAX_DECOMPRESSED_BATCH_BYTES
        )));
    }
    Ok(decompressed)
}

/// 解压 records 数据
fn decompress_records(compressed: &[u8], compression: CompressionType) -> ProtocolResult<Vec<u8>> {
    match compression {
        CompressionType::None => Ok(compressed.to_vec()),
        CompressionType::Gzip => {
            read_batch_limited(flate2::read::GzDecoder::new(compressed), "Gzip")
        }
        CompressionType::Snappy => decompress_snappy(compressed),
        CompressionType::Lz4 => {
            read_batch_limited(lz4_flex::frame::FrameDecoder::new(compressed), "LZ4")
        }
        CompressionType::Zstd => {
            let decoder = zstd::Decoder::new(compressed)
                .map_err(|e| ProtocolError::invalid_data(format!("Zstd init error: {}", e)))?;
            read_batch_limited(decoder, "Zstd")
        }
    }
}

// ============================================================================
// 测试
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_record_batch_encode_decode() {
        let mut batch = RecordBatch::new(1000);
        batch.first_timestamp = 1234567890;
        batch.max_timestamp = 1234567890;
        batch.producer_id = 100;
        batch.producer_epoch = 0;
        batch.base_sequence = 0;

        let record = Record::new(0, 0)
            .with_key(b"key1".as_slice())
            .with_value(b"value1".as_slice())
            .with_header("header-key", b"header-value".as_slice());

        batch.add_record(record);

        let mut buf = BytesMut::new();
        batch.encode(&mut buf, 0).unwrap();

        let decoded = RecordBatch::decode(&mut buf.freeze(), 0).unwrap();

        assert_eq!(decoded.base_offset, 1000);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.records[0].key.as_ref().unwrap().as_ref(), b"key1");
        assert_eq!(
            decoded.records[0].value.as_ref().unwrap().as_ref(),
            b"value1"
        );
    }

    #[test]
    fn test_varint() {
        let mut buf = BytesMut::new();
        encode_varint(&mut buf, 0);
        encode_varint(&mut buf, -1);
        encode_varint(&mut buf, 1);
        encode_varint(&mut buf, i64::MAX);
        encode_varint(&mut buf, i64::MIN);

        let mut bytes = buf.freeze();
        assert_eq!(decode_varint(&mut bytes).unwrap(), 0);
        assert_eq!(decode_varint(&mut bytes).unwrap(), -1);
        assert_eq!(decode_varint(&mut bytes).unwrap(), 1);
        assert_eq!(decode_varint(&mut bytes).unwrap(), i64::MAX);
        assert_eq!(decode_varint(&mut bytes).unwrap(), i64::MIN);
    }

    #[test]
    fn corrupt_crc_is_rejected() {
        let mut batch = RecordBatch::new(0);
        batch.add_record(Record::new(0, 0).with_value(b"payload".as_slice()));

        let mut buf = BytesMut::new();
        batch.encode(&mut buf, 0).unwrap();
        let last = buf.len() - 1;
        buf[last] ^= 0xFF;

        let err = RecordBatch::decode(&mut buf.freeze(), 0).unwrap_err();
        assert!(matches!(err, ProtocolError::CrcMismatch { .. }));
    }

    // ========================================================================
    // P-05: 压缩编码
    // ========================================================================

    const COMPRESSIONS: [CompressionType; 5] = [
        CompressionType::None,
        CompressionType::Gzip,
        CompressionType::Snappy,
        CompressionType::Lz4,
        CompressionType::Zstd,
    ];

    // RecordBatch 线格式的固定偏移（测试用）。
    const BATCH_LENGTH_OFFSET: usize = 8;
    const MAGIC_OFFSET: usize = 16;
    const CRC_OFFSET: usize = 17;
    const ATTRIBUTES_OFFSET: usize = 21;
    const RECORDS_COUNT_OFFSET: usize = 57;
    const RECORDS_OFFSET: usize = 61;

    fn encode_batch(batch: &RecordBatch) -> BytesMut {
        let mut buf = BytesMut::new();
        batch.encode(&mut buf, 0).unwrap();
        buf
    }

    fn raw_records_bytes(records: &[Record]) -> Vec<u8> {
        let mut buf = BytesMut::new();
        for record in records {
            record.encode(&mut buf).unwrap();
        }
        buf.to_vec()
    }

    /// 手写 batch 帧（含 CRC），用于构造解码端异常输入。
    fn manual_batch_frame(
        base_offset: i64,
        attributes: i16,
        records_count: i32,
        records_bytes: &[u8],
    ) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.put_i32(-1); // partition_leader_epoch
        body.put_i8(2); // magic
        body.put_u32(0); // crc placeholder
        body.put_i16(attributes);
        body.put_i32(records_count.saturating_sub(1)); // last_offset_delta
        body.put_i64(0); // first_timestamp
        body.put_i64(0); // max_timestamp
        body.put_i64(-1); // producer_id
        body.put_i16(-1); // producer_epoch
        body.put_i32(-1); // base_sequence
        body.put_i32(records_count);
        body.extend_from_slice(records_bytes);
        let crc = crc32c::crc32c(&body[9..]);
        body[5..9].copy_from_slice(&crc.to_be_bytes());

        let mut frame = BytesMut::new();
        frame.put_i64(base_offset);
        frame.put_i32(body.len() as i32);
        frame.extend_from_slice(&body);
        frame.to_vec()
    }

    /// 高可压缩、> 32 KiB 的批次（Snappy 会拆成多个 xerial 块）。
    fn compressible_batch(compression: CompressionType) -> RecordBatch {
        let mut batch = RecordBatch::new(42).with_compression(compression);
        batch.first_timestamp = 1_000;
        batch.max_timestamp = 1_000;
        batch.producer_id = 7;
        batch.producer_epoch = 0;
        batch.base_sequence = 0;
        for i in 0..8 {
            let value = format!("record-{i}-").repeat(512);
            batch.add_record(
                Record::new(i, 0)
                    .with_key(format!("key-{i}").into_bytes())
                    .with_value(value.into_bytes()),
            );
        }
        batch
    }

    #[test]
    fn every_compression_roundtrips_with_consistent_metadata() {
        let uncompressed_len = encode_batch(&compressible_batch(CompressionType::None)).len();

        for compression in COMPRESSIONS {
            let batch = compressible_batch(compression);
            let encoded = encode_batch(&batch);
            let total_len = encoded.len();
            let records_count = batch.records.len() as i32;

            // batch_length / attributes / CRC / records_count 全部一致。
            let batch_length = i32::from_be_bytes(
                encoded[BATCH_LENGTH_OFFSET..BATCH_LENGTH_OFFSET + 4]
                    .try_into()
                    .unwrap(),
            );
            assert_eq!(
                batch_length as usize,
                encoded.len() - BATCH_LENGTH_OFFSET - 4,
                "{compression:?}: batch_length must cover the whole batch body"
            );
            assert_eq!(encoded[MAGIC_OFFSET], 2);
            let attrs = i16::from_be_bytes(
                encoded[ATTRIBUTES_OFFSET..ATTRIBUTES_OFFSET + 2]
                    .try_into()
                    .unwrap(),
            );
            assert_eq!(
                attrs & attributes::COMPRESSION_MASK,
                compression.to_bits(),
                "{compression:?}: compression bits"
            );
            assert_eq!(
                i32::from_be_bytes(
                    encoded[RECORDS_COUNT_OFFSET..RECORDS_COUNT_OFFSET + 4]
                        .try_into()
                        .unwrap()
                ),
                records_count,
                "{compression:?}: records_count stays the logical count"
            );
            let stored_crc =
                u32::from_be_bytes(encoded[CRC_OFFSET..CRC_OFFSET + 4].try_into().unwrap());
            assert_eq!(
                stored_crc,
                crc32c::crc32c(&encoded[ATTRIBUTES_OFFSET..]),
                "{compression:?}: CRC covers attributes..records end (compressed bytes)"
            );
            assert_eq!(
                batch.size(0),
                encoded.len(),
                "{compression:?}: size() must equal the encoded length"
            );

            let decoded = RecordBatch::decode(&mut encoded.clone().freeze(), 0).unwrap();
            assert_eq!(decoded.base_offset, 42);
            assert_eq!(decoded.magic, 2);
            assert_eq!(decoded.compression_type(), compression);
            assert_eq!(decoded.records_count, records_count);
            assert_eq!(decoded.crc, stored_crc);
            assert_eq!(
                decoded.batch_length as usize,
                total_len - BATCH_LENGTH_OFFSET - 4,
                "{compression:?}: decoded batch_length"
            );
            assert_eq!(decoded.records.len(), batch.records.len());
            for (decoded_record, original) in decoded.records.iter().zip(&batch.records) {
                assert_eq!(decoded_record.key, original.key);
                assert_eq!(decoded_record.value, original.value);
                assert_eq!(decoded_record.offset_delta, original.offset_delta);
                assert_eq!(decoded_record.timestamp_delta, original.timestamp_delta);
            }
            // 解码值的 size() 与原始编码长度一致（base_offset 不参与 size）。
            assert_eq!(decoded.size(0), total_len);

            if compression == CompressionType::None {
                assert_eq!(encoded.len(), uncompressed_len);
            } else {
                assert!(
                    encoded.len() < uncompressed_len,
                    "{compression:?}: compressed batch ({} bytes) must be smaller than uncompressed ({} bytes)",
                    encoded.len(),
                    uncompressed_len
                );
            }
        }
    }

    #[test]
    fn empty_batch_roundtrips_for_every_compression() {
        for compression in COMPRESSIONS {
            let batch = RecordBatch::new(0).with_compression(compression);
            let encoded = encode_batch(&batch);
            let expected_len = encoded.len();
            let decoded = RecordBatch::decode(&mut encoded.freeze(), 0).unwrap();
            assert_eq!(decoded.records_count, 0, "{compression:?}");
            assert!(decoded.records.is_empty(), "{compression:?}");
            assert_eq!(decoded.compression_type(), compression);
            assert_eq!(
                decoded.attributes & attributes::COMPRESSION_MASK,
                compression.to_bits()
            );
            assert_eq!(decoded.size(0), expected_len, "{compression:?}");
        }
    }

    #[test]
    fn with_compression_preserves_other_attribute_bits() {
        let mut batch = RecordBatch::new(0);
        batch.attributes = attributes::TIMESTAMP_TYPE | attributes::TRANSACTIONAL;
        batch.add_record(Record::new(0, 0).with_value(b"v".as_slice()));
        let batch = batch.with_compression(CompressionType::Gzip);
        assert_eq!(
            batch.attributes,
            attributes::TIMESTAMP_TYPE
                | attributes::TRANSACTIONAL
                | CompressionType::Gzip.to_bits()
        );
        let decoded = RecordBatch::decode(&mut encode_batch(&batch).freeze(), 0).unwrap();
        assert_eq!(decoded.attributes, batch.attributes);
        assert_eq!(decoded.compression_type(), CompressionType::Gzip);
    }

    #[test]
    fn snappy_encoding_uses_xerial_framing() {
        let batch = compressible_batch(CompressionType::Snappy);
        let encoded = encode_batch(&batch);
        let records = &encoded[RECORDS_OFFSET..];

        assert_eq!(
            &records[..SNAPPY_XERIAL_MAGIC.len()],
            &SNAPPY_XERIAL_MAGIC,
            "Kafka/xerial magic \\x82SNAPPY\\x00"
        );
        assert_eq!(
            &records[8..12],
            &SNAPPY_XERIAL_VERSION.to_be_bytes(),
            "xerial version"
        );
        assert_eq!(
            &records[12..16],
            &SNAPPY_XERIAL_COMPAT_VERSION.to_be_bytes(),
            "xerial compat version"
        );

        // 自行解析 xerial 块并用 raw snappy 解压，验证块结构与原始 records 一致。
        let raw_records = raw_records_bytes(&batch.records);
        assert!(raw_records.len() > SNAPPY_BLOCK_SIZE);
        let mut pos = SNAPPY_XERIAL_HEADER_LEN;
        let mut reassembled = Vec::new();
        let mut block_count = 0;
        while pos < records.len() {
            let block_len = i32::from_be_bytes(records[pos..pos + 4].try_into().unwrap());
            pos += 4;
            assert!(block_len > 0, "xerial block length must be positive");
            let block = &records[pos..pos + block_len as usize];
            pos += block_len as usize;
            let decompressed_len = snap::raw::decompress_len(block).unwrap();
            assert!(
                decompressed_len <= SNAPPY_BLOCK_SIZE,
                "each xerial block must hold at most 32 KiB of raw data"
            );
            let mut out = vec![0u8; decompressed_len];
            snap::raw::Decoder::new()
                .decompress(block, &mut out)
                .unwrap();
            reassembled.extend_from_slice(&out);
            block_count += 1;
        }
        assert_eq!(pos, records.len(), "no trailing bytes in xerial stream");
        assert!(
            block_count > 1,
            "a > 32 KiB batch must be split into multiple xerial blocks, got {block_count}"
        );
        assert_eq!(reassembled, raw_records);
    }

    #[test]
    fn snappy_decode_accepts_raw_snappy_fallback() {
        let batch = compressible_batch(CompressionType::None);
        let raw_records = raw_records_bytes(&batch.records);
        let compressed = snap::raw::Encoder::new()
            .compress_vec(&raw_records)
            .unwrap();
        let frame = manual_batch_frame(
            42,
            CompressionType::Snappy.to_bits(),
            batch.records.len() as i32,
            &compressed,
        );
        let decoded = RecordBatch::decode(&mut Bytes::from(frame), 0).unwrap();
        assert_eq!(decoded.records.len(), batch.records.len());
        assert_eq!(decoded.records[0].value, batch.records[0].value);
        assert_eq!(decoded.compression_type(), CompressionType::Snappy);
    }

    #[test]
    fn snappy_decode_accepts_xerial_stream_with_arbitrary_blocks() {
        let batch = compressible_batch(CompressionType::None);
        let raw_records = raw_records_bytes(&batch.records);

        // Build an xerial stream independently of the encoder under test, with
        // block boundaries that do not match the 32 KiB encoder chunking.
        let mut xerial = Vec::new();
        xerial.extend_from_slice(&SNAPPY_XERIAL_MAGIC);
        xerial.extend_from_slice(&SNAPPY_XERIAL_VERSION.to_be_bytes());
        xerial.extend_from_slice(&SNAPPY_XERIAL_COMPAT_VERSION.to_be_bytes());
        for chunk in raw_records.chunks(1_000) {
            let compressed = snap::raw::Encoder::new().compress_vec(chunk).unwrap();
            xerial.extend_from_slice(&(compressed.len() as i32).to_be_bytes());
            xerial.extend_from_slice(&compressed);
        }
        let frame = manual_batch_frame(
            0,
            CompressionType::Snappy.to_bits(),
            batch.records.len() as i32,
            &xerial,
        );
        let decoded = RecordBatch::decode(&mut Bytes::from(frame), 0).unwrap();
        assert_eq!(decoded.records.len(), batch.records.len());
        assert_eq!(
            decoded.records[3].value, batch.records[3].value,
            "xerial block reassembly must preserve record bytes"
        );
    }

    #[test]
    fn compressed_crc_is_validated_before_decompression() {
        for compression in [
            CompressionType::Gzip,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let batch = compressible_batch(compression);
            let mut encoded = encode_batch(&batch);
            // Flip a byte in the compressed records payload.
            let last = encoded.len() - 1;
            encoded[last] ^= 0xFF;
            let err = RecordBatch::decode(&mut encoded.freeze(), 0).unwrap_err();
            assert!(
                matches!(err, ProtocolError::CrcMismatch { .. }),
                "{compression:?}: corrupt compressed payload must fail CRC first, got {err:?}"
            );
        }
    }

    #[test]
    fn malformed_compressed_payload_is_an_error_not_a_panic() {
        // Valid CRC but garbage for the declared codec: decompression must fail
        // with an error, after the CRC check.
        for compression in [
            CompressionType::Gzip,
            CompressionType::Snappy,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let frame =
                manual_batch_frame(0, compression.to_bits(), 1, b"not-valid-compressed-data");
            let mut bytes = Bytes::from(frame);
            assert!(
                RecordBatch::decode(&mut bytes, 0).is_err(),
                "{compression:?}: malformed payload must be rejected"
            );
        }
    }

    #[test]
    fn compressed_records_count_is_bounded_by_payload() {
        // A compressed batch claiming a huge records_count must be rejected
        // before allocating per-record storage (R-02 regression guard).
        let batch = RecordBatch::new(0);
        let raw = raw_records_bytes(&batch.records);
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut encoder, &raw).unwrap();
        let compressed = encoder.finish().unwrap();
        let frame = manual_batch_frame(0, CompressionType::Gzip.to_bits(), 1_000_000, &compressed);
        let err = RecordBatch::decode(&mut Bytes::from(frame), 0).unwrap_err();
        assert!(
            matches!(err, ProtocolError::InvalidData { .. }),
            "expected InvalidData, got {err:?}"
        );
    }

    #[test]
    fn encode_size_limit_is_enforced() {
        assert!(ensure_encodable_records_size(MAX_ENCODE_RECORDS_BYTES).is_ok());
        assert!(ensure_encodable_records_size(MAX_ENCODE_RECORDS_BYTES + 1).is_err());
    }

    #[test]
    fn unsupported_compression_bits_are_rejected() {
        for codec_bits in [5i16, 6, 7] {
            let frame = manual_batch_frame(0, codec_bits, 0, &[]);
            let mut bytes = Bytes::from(frame);
            let err = RecordBatch::decode(&mut bytes, 0).unwrap_err();
            assert!(
                matches!(err, ProtocolError::InvalidData(_)),
                "codec bits {codec_bits} must be rejected, got {err:?}"
            );
        }
    }

    #[test]
    fn unsupported_compression_bits_are_rejected_on_encode() {
        for codec_bits in [5i16, 6, 7] {
            let mut batch = RecordBatch::new(0);
            batch.attributes = (batch.attributes & !attributes::COMPRESSION_MASK) | codec_bits;
            batch.add_record(Record::new(0, 0).with_value(b"x".as_slice()));
            let mut buf = BytesMut::new();
            let err = batch.encode(&mut buf, 0).unwrap_err();
            assert!(
                matches!(err, ProtocolError::InvalidData(_)),
                "codec bits {codec_bits} must be rejected on encode, got {err:?}"
            );
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn trailing_records_bytes_are_rejected() {
        // records_count says 0 but the records section is not empty.
        let frame = manual_batch_frame(0, 0, 0, b"garbage");
        let mut bytes = Bytes::from(frame);
        let err = RecordBatch::decode(&mut bytes, 0).unwrap_err();
        assert!(
            matches!(err, ProtocolError::InvalidData(_)),
            "trailing records bytes must be rejected, got {err:?}"
        );
    }

    /// Golden record batches produced by Apache Kafka 4.4.0
    /// (`MemoryRecords.withRecords(0L, compression, records)`), one per codec.
    ///
    /// Two records with keys `k0`/`k1`, timestamps 1000/1001 and values
    /// `"hello-kafka-" * 4`. These fixtures lock our wire format to a real
    /// Kafka implementation (snappy framing, gzip/lz4/zstd codecs included).
    const KAFKA_44_GOLDEN_BATCHES: [(&str, CompressionType, &str); 5] = [
        (
            "none",
            CompressionType::None,
            concat!(
                "0000000000000000000000a3ffffffff028a384e5300000000000100000000000003e800000000000003e9ff",
                "ffffffffffffffffffffffffff0000000270000000046b306068656c6c6f2d6b61666b612d68656c6c6f2d6b",
                "61666b612d68656c6c6f2d6b61666b612d68656c6c6f2d6b61666b612d0070000202046b316068656c6c6f2d",
                "6b61666b612d68656c6c6f2d6b61666b612d68656c6c6f2d6b61666b612d68656c6c6f2d6b61666b612d00",
            ),
        ),
        (
            "gzip",
            CompressionType::Gzip,
            concat!(
                "000000000000000000000065ffffffff020cb26dda00010000000100000000000003e800000000000003e9ff",
                "ffffffffffffffffffffffffff000000021f8b08000000000000ff2b60606060c93648c848cdc9c9d7cd4e4c",
                "cb4ed42586cd50c0c0c4c4926d48ba46003ac9451a72000000",
            ),
        ),
        (
            "snappy",
            CompressionType::Snappy,
            concat!(
                "00000000000000000000006affffffff024b36a36700020000000100000000000003e800000000000003e9ff",
                "ffffffffffffffffffffffffff0000000282534e4150505900000000010000000100000025724c7000000004",
                "6b306068656c6c6f2d6b61666b612d8e0c001c0070000202046b31c63900",
            ),
        ),
        (
            "lz4",
            CompressionType::Lz4,
            concat!(
                "00000000000000000000006bffffffff02ef184e5a00030000000100000000000003e800000000000003e9ff",
                "ffffffffffffffffffffffffff0000000204224d186040822b000000ff0570000000046b306068656c6c6f2d",
                "6b61666b612d0c00118f0070000202046b3139001a50666b612d0000000000",
            ),
        ),
        (
            "zstd",
            CompressionType::Zstd,
            concat!(
                "000000000000000000000062ffffffff02ca7f792400040000000100000000000003e800000000000003e9ff",
                "ffffffffffffffffffffffffff0000000228b52ffd00582c0100e070000000046b306068656c6c6f2d6b6166",
                "6b612d0070000202046b3102007315714f1626010000",
            ),
        ),
    ];

    fn hex_to_bytes(hex: &str) -> Vec<u8> {
        assert!(hex.len() % 2 == 0, "odd-length hex fixture");
        (0..hex.len())
            .step_by(2)
            .map(|offset| u8::from_str_radix(&hex[offset..offset + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn kafka_44_golden_batches_decode() {
        for (name, compression, hex) in KAFKA_44_GOLDEN_BATCHES {
            let golden = hex_to_bytes(hex);
            let golden_len = golden.len();
            let mut bytes = Bytes::from(golden.clone());
            let decoded = RecordBatch::decode(&mut bytes, 0)
                .unwrap_or_else(|e| panic!("{name}: Kafka golden batch must decode: {e:?}"));
            assert!(bytes.is_empty(), "{name}: no trailing bytes");
            assert_eq!(decoded.compression_type(), compression, "{name}: codec");
            assert_eq!(
                decoded.attributes & attributes::COMPRESSION_MASK,
                compression.to_bits()
            );
            assert_eq!(decoded.records_count, 2, "{name}: logical count");
            assert_eq!(decoded.records.len(), 2, "{name}: decoded records");
            assert_eq!(decoded.base_offset, 0);
            assert_eq!(decoded.magic, 2);
            assert_eq!(decoded.first_timestamp, 1000, "{name}: first ts");
            assert_eq!(decoded.max_timestamp, 1001, "{name}: max ts");
            assert_eq!(decoded.last_offset_delta, 1, "{name}: last offset delta");
            assert_eq!(
                decoded.batch_length as usize,
                golden_len - 12,
                "{name}: batch_length covers the golden body"
            );
            let expected_value = "hello-kafka-".repeat(4);
            for (i, record) in decoded.records.iter().enumerate() {
                assert_eq!(
                    record.key.as_deref(),
                    Some(format!("k{i}").as_bytes()),
                    "{name}: key {i}"
                );
                assert_eq!(
                    record.value.as_deref(),
                    Some(expected_value.as_bytes()),
                    "{name}: value {i}"
                );
                assert_eq!(record.offset_delta, i as i32, "{name}: offset delta");
                assert_eq!(record.timestamp_delta, i as i64, "{name}: ts delta");
            }
            // Uncompressed encoding is byte-identical, and so is Snappy with
            // Kafka's xerial framing; re-encoding must reproduce the golden
            // bytes exactly (CRC/batch_length/attributes included).
            if matches!(compression, CompressionType::None | CompressionType::Snappy) {
                let mut reencoded = BytesMut::new();
                decoded.encode(&mut reencoded, 0).unwrap();
                assert_eq!(
                    &reencoded[..],
                    &golden[..],
                    "{name}: re-encoded batch must be byte-identical to Kafka 4.4"
                );
            }
        }
    }

    #[test]
    fn decode_all_decodes_multiple_batches_and_rejects_trailing_bytes() {
        let mut first = RecordBatch::new(0);
        first.add_record(Record::new(0, 0).with_value(b"first".as_slice()));
        let mut second = RecordBatch::new(10);
        second.add_record(Record::new(0, 0).with_value(b"second".as_slice()));

        let mut encoded = BytesMut::new();
        first.encode(&mut encoded, 0).unwrap();
        second.encode(&mut encoded, 0).unwrap();

        let mut bytes = encoded.clone().freeze();
        let batches = RecordBatch::decode_all(&mut bytes).unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].base_offset, 0);
        assert_eq!(
            batches[0].records[0].value.as_deref(),
            Some(b"first".as_slice())
        );
        assert_eq!(batches[1].base_offset, 10);
        assert_eq!(
            batches[1].records[0].value.as_deref(),
            Some(b"second".as_slice())
        );
        assert!(bytes.is_empty());

        // Truncated trailing batch is an error rather than silently ignored.
        let mut truncated = encoded.clone();
        truncated.truncate(truncated.len() - 3);
        let mut bytes = truncated.freeze();
        assert!(RecordBatch::decode_all(&mut bytes).is_err());
    }

    #[test]
    fn record_decode_rejects_bytes_beyond_declared_length() {
        let record = Record::new(0, 0).with_value(b"payload".as_slice());
        let mut buf = BytesMut::new();
        record.encode(&mut buf).unwrap();

        // Grow the declared length by one and append one trailing byte inside
        // the record: the decoder must reject the unconsumed record payload.
        let body_len = buf.len() - 1;
        let mut malformed = BytesMut::new();
        encode_varint(&mut malformed, (body_len + 1) as i64);
        malformed.extend_from_slice(&buf[1..]);
        malformed.put_u8(0xFF);
        let mut bytes = malformed.freeze();
        let err = Record::decode(&mut bytes).unwrap_err();
        assert!(
            err.to_string().contains("trailing"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn record_decode_does_not_read_past_declared_length() {
        let first_record = Record::new(0, 0).with_value(b"first-record".as_slice());
        let second_record = Record::new(0, 0).with_value(b"second-record".as_slice());
        let mut first_buf = BytesMut::new();
        first_record.encode(&mut first_buf).unwrap();
        let mut second_buf = BytesMut::new();
        second_record.encode(&mut second_buf).unwrap();

        // The first record's varint length is a single byte for this size.
        assert!(first_buf.len() < 128);
        let first_body_len = first_buf.len() - 1;
        let mut malformed = BytesMut::new();
        malformed.put_u8((first_body_len - 2) as u8);
        malformed.extend_from_slice(&first_buf[1..]);
        malformed.extend_from_slice(&second_buf);

        let mut bytes = malformed.freeze();
        assert!(
            Record::decode(&mut bytes).is_err(),
            "truncated first record must not borrow bytes from the second record"
        );
    }
}
