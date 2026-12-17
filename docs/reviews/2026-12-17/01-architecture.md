# 架构评价

## 分层与模块边界

代码按四层组织，且实际落地而非仅停留在文档：

```text
L4  Client / Producer / Consumer / AdminClient     语义 API
L3  connection::{ConnectionHandle, Builder}        请求/响应、多路复用
L2  wire::{KafkaCodec, KafkaFramed}                长度前缀帧
L1  transport::{NetworkStream, TcpNetworkStream,
                TlsNetworkStream}                  原始字节流
```

- `transport` 用 `NetworkStream: AsyncRead + AsyncWrite` 统一 TCP/TLS，上层
  不需要分支处理加密与否。
- `wire` 只关心 4 字节长度前缀，不解释 payload；这让
  `Builder::build_framed()` 可以做 1:1 帧转发（代理/网关场景）。见
  [src/wire/mod.rs](../../../src/wire/mod.rs#L37)。
- `connection` 用单一后台 reactor 驱动 socket，`pending: HashMap<i32, oneshot>`
  按 correlation id 分发响应，多个 `ConnectionHandle` 可并发流水线。见
  [src/connection/mod.rs](../../../src/connection/mod.rs#L313)。
- 握手管线只写一次：`Builder::establish()` 统一执行
  TCP → TLS → ApiVersions → SASL，`build()` / `build_sequential()` /
  `build_framed()` 共享。见
  [src/connection/mod.rs](../../../src/connection/mod.rs#L631)。

## 做得好的地方

1. **Escape hatch 完整**：从高层 `send_request` 到
   `send_raw_frame`、`build_sequential`、`build_framed`，控制粒度逐级下放，
   且公开文档明确标注 experimental 与 correlation-id 责任边界。
2. **元数据缓存**：分区 leader 预先建成
   `(topic, partition) -> SocketAddr` 索引；DNS 解析放在写锁之外
   （[metadata.rs:182](../../../src/cluster/metadata.rs#L182)）。
3. **连接热替换**：`BrokerEntry.conn` 用 `ArcSwap`，已持有旧句柄的调用方
   不会因重连而中断（[broker.rs:27](../../../src/cluster/broker.rs#L27)）。
4. **协议代码生成**：协议结构、版本范围、API key 由 Kafka JSON 定义生成，
   覆盖面和一致性远好于手写。
5. **无 `unsafe`**：业务代码零 `unsafe`（唯一两处在 krb5-gss 的
   `#[cfg(test)]` mock 的 `block_on`）。
6. **工程基线**：workspace 拆分、edition 2024、MSRV 明确、
   fmt/clippy/check 全绿。

## 架构层问题

### A-01 生产者没有 accumulator，actor 被网络 I/O 阻塞

`Producer` 只有一个 unbounded 命令通道 + 单 actor；`flush_buffer` 在 actor
内联执行全部网络请求。慢 broker 会阻塞后续所有 `send`/`flush`/事务命令，
最长可达 `delivery_timeout`（默认 120s）。

- 证据：[producer/mod.rs:1823](../../../src/producer/mod.rs#L1823)、
  [producer/mod.rs:1924](../../../src/producer/mod.rs#L1924)
- 影响：尾延迟放大、无背压、内存无上限。

### A-02 消费者为"能跑"设计，缺少失败驱动

事件循环没有周期性的 fetch 重试/元数据刷新定时器；只有命令、fetch 结果、
group 事件、commit tick 四类输入。分区暂不可用时没有后续驱动源
（详见 C-08）。

### A-03 连接层重连无 single-flight

`get_connection` 对不健康 broker 会内联重连；并发请求会各自建立连接，
形成重连惊群。见
[broker.rs:228](../../../src/cluster/broker.rs#L228)。

### A-04 同步 DNS 阻塞 tokio worker

`MetadataCache::resolve_brokers`、`BrokerManager::resolve_broker_address`、
`find_coordinator_raw` 都使用 `std::net::ToSocketAddrs`，运行在 async
上下文中；而 `Client::connect` 已正确使用 `tokio::net::lookup_host`。

### A-05 跨层重复

- coordinator 查找有三份实现：
  [admin.rs:1114](../../../src/admin.rs#L1114)、
  [consumer/util.rs:15](../../../src/consumer/util.rs#L15)、
  [producer/mod.rs:2143](../../../src/producer/mod.rs#L2143)。
- DNS 解析四份，行为不一致（同步/异步混杂）。
- 心跳发送有两套实现（orchestrator 与 GroupCoordinator）。

### A-06 错误模型过平

`KafkaError` 以字符串为主（`Io(String)`、`Protocol(String)`），丢失
`io::ErrorKind`、source 链和"可重试"信息；可重试分类散落在各调用点，
已经导致生产者网络错误不重试（C-05）。见
[error.rs:38](../../../src/error.rs#L38)。

## 架构结论

分层设计是**正确且值得保留**的；当前问题主要不在架构图，而在高层组件
（producer/consumer）把 Kafka 语义实现得过于简化、以及缺少背压与失败恢复
的系统性设计。建议以"保留四层 + 重写 producer accumulator / consumer
fetcher 状态机"作为中期方向，而不是推翻重来。

