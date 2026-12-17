//! Kafka 协议基础设施
//!
//! 提供与具体协议无关的通用工具箱，可被其他项目复用

// `#[derive(KafkaMessage)]` 生成的代码使用以 crate 名为根的绝对路径
// (`::kafka_client_protocol_core::...`)。别名让该 derive 也能用于本 crate
// 自身定义的类型（例如 `Option<T>` 编解码对称性的内联测试）。
extern crate self as kafka_client_protocol_core;

pub mod codec;
pub mod error;
pub mod frame;
pub mod header;
pub mod message;
pub mod message_impls;
pub mod record_batch;

// 重新导出核心类型
pub use bytes;
pub use codec::*;
pub use error::{KafkaErrorCode, ProtocolError, ProtocolResult};
pub use kafka_client_protocol_derive::KafkaMessage;
pub use message::{Message, Request, Response};
pub use record_batch::{CompressionType, Header, Record, RecordBatch};
pub use uuid::Uuid;
