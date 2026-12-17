# 设计差距与干净度

> **状态（2026-12-18，0.11.0 `5be7c5b`）**：D-01~D-07 均已关闭——
> D-02 完成 tombstone `Option<Bytes>` 与 stale topic-id 恢复；D-03 完成标准
> subscription/assignment 并以移除 `CooperativeSticky` 收口（KIP-429 未实现，
> 文档明确）；D-05 分层错误模型完成；D-06 coordinator 查找与 DNS 收敛完成
> （控制面 RPC 仍内联为已知遗留）；D-07 API 一致性完成。Q-01（admin/connection
> 等拆分）、Q-02、Q-04、Q-05、Q-06、Q-07 完成；Q-03 部分修复（GSSAPI/SASL 探测
> 错误保留 source 列入后续）。详见
> [README.md](README.md#0110-架构改造记录commit-5be7c5b)。

## 设计 / 语义（D）

### D-01 生产者缺少 accumulator 语义

- 无 per-broker 合并：每个分区单独一个 ProduceRequest，
  `send_to_broker_batch` 的 `_broker` 参数未使用
  （[producer/mod.rs:1107](../../../src/producer/mod.rs#L1107)）。
- 无压缩、无 `max.in.flight`、无 buffer 内存上限；命令通道是
  unbounded（[producer/mod.rs:1823](../../../src/producer/mod.rs#L1823)）。
- 所有网络 I/O 内联在 actor，慢 broker 阻塞全部 send/flush。
- `send_direct` 文档称"no batching, no retries"，实现里两者都有
  （默认幂等时退化为缓冲发送，且带重试循环）。

### D-02 消费者语义差距

- 无增量 fetch session：`session_id = 0`、`session_epoch = -1`
  （[reactor.rs:830](../../../src/consumer/reactor.rs#L830)）。
- `isolation_level = 0` 写死（read_uncommitted），与生产端事务能力矛盾；
  aborted transaction 不会过滤。
- null value（tombstone）被转成空 `Bytes`
  （[types.rs:154](../../../src/consumer/types.rs#L154)），压缩主题无法区分
  "删除"与"空值"。
- 单次 `poll()` 会合并最多 64 个排队批次（`mpsc::channel(64)`），
  可返回 64 × `max_poll_records` 条，超过参数直觉。
- `poll()` 无超时；`seek` 无 ack，且不清已排队批次；close 不等待后台
  task、也无最终 commit。
- 未实现 `max.poll.interval.ms`、fetch 退避调度、请求 epoch。

### D-03 group 协议非标准，cooperative-sticky 名不符实

- 把 previous assignment 放进订阅 `user_data` 自定义编码
  （[consumer/util.rs:50](../../../src/consumer/util.rs#L50)），
  与 Java 客户端的标准 ConsumerProtocolSubscription 不兼容，混组会
  互相解析失败或分配不一致。
- 声明 `cooperative-sticky`，实现仍是 eager rebalance
  （[config.rs:243](../../../src/consumer/config.rs#L243)）。

### D-04 管理端部分吞错与重复发送

- `send_to_controller` 吞掉第一次错误并回退到任意 broker
  （[admin.rs:1175](../../../src/admin.rs#L1175)），非幂等操作可能重复执行。
- `fetch_group_offsets` 静默跳过分区错误，并用 `unknown-<uuid>` 伪造
  topic 名（[admin.rs:1049](../../../src/admin.rs#L1049)）。
- 同一文件 API 风格不统一：有的返回 `Result`，有的把错误码放进返回值。

### D-05 错误模型 stringly-typed

`Io(String)` / `Protocol(String)` 丢失 kind 与 source；可重试性靠各调用点
自行判断，已经造成 C-05。建议按 transport / broker / protocol / retryable
分层，并保留 source 链。

### D-06 重连与地址解析

- 不健康 broker 的并发重连无 single-flight（[broker.rs:228](../../../src/cluster/broker.rs#L228)）。
- 3 处 coordinator 查找、4 处 DNS 解析，行为不一致（部分同步阻塞）。

### D-07 API 一致性

- `Client::close(&self)` 不消费 self，关闭后仍可调用其他方法。
- `producer()` / `producer_default()` 返回裸 `Producer`，无法在构造期
  暴露配置/连接错误。
- `OffsetHandle::get/assignment/generation/member_id` 失败时返回默认值，
  调用方无法区分"真值"和"出错"。

## 干净度 / 工程质量（Q）

### Q-01 大文件

| 文件 | 行数 |
|---|---|
| `krb5-gss/src/gss.rs` | 2281 |
| `src/producer/mod.rs` | 2280 |
| `src/admin.rs` | 1651 |
| `krb5-gss/src/kerberos/crypto.rs` | 1407 |
| `src/consumer/reactor.rs` | 1323 |
| `src/connection/mod.rs` | 1185 |

建议拆分：producer → buffer / retry / txn / wire；consumer reactor →
fetcher / offsets / group glue；gss → token / wrap / context。

### Q-02 死代码与未使用参数

- `BrokerManager::spawn_health_check` 从未调用
  （[broker.rs:445](../../../src/cluster/broker.rs#L445)）。
- `fetch_metadata_for_topics`、`any_broker_address`、`last_send`、
  `estimated_bytes`（只写不读）、`skip_tagged_fields`、`_batch_length`、
  `_broker` 参数。
- `#[allow(dead_code)]` 多处。

### Q-03 吞错

- 大量 `let _ = tx.send(...)`。
- `fetch_committed_offsets_raw(...).unwrap_or_default()` 把失败当作
  "无位点"，随后按 `auto_offset_reset` 处理，可能跳过数据。
- derive/codegen 多处 `.ok()` 把编译期错误变成静默偏差（P-02）。

### Q-04 unwrap / panic

- producer 7 处 `std::sync::Mutex::unwrap`（中毒即 panic）。
- consumer 多处 `group_id.as_deref().unwrap()`（有前置判断，但可收敛为
  一次 `expect` 或类型状态）。
- SCRAM 状态机 `unreachable!`。
- 协议/认证层 panic 面见 R-01/R-04。

### Q-05 文档漂移

- README 版本（0.5 vs 0.8.0）、MSRV（1.92 vs 1.100）、示例 API 不匹配。
- `RUSTDOCFLAGS="-D warnings" cargo doc` 失败：
  [record_batch.rs:4](../../../kafka-client-protocol-core/src/record_batch.rs#L4)
  URL 未加链接、`gss.rs:783`、`asn1.rs:725` 的 `[0]`/`[1]` 被当作
  intra-doc link。CI 未检查文档。
- lib.rs 的架构注释与 README 架构图（ConnectionPool 等旧名词）不一致。

### Q-06 注释语言混杂

同一仓库内英文文档与中文注释混排，部分关键安全逻辑仅中文注释。
建议公共 API 文档统一英文，内部说明可用中文，但安全相关必须双语或
统一英文。

### Q-07 测试覆盖

- 单测 68（kafka_client）+ 95（krb5-gss）全绿；fmt/clippy 全绿。
- 集成测试全部 feature-gated，默认 `cargo test` 跑 0 个集成用例。
- 事务路径缺 EOS 集成测试：没有"abort 后读不到""commit 后缓冲不再写入"
  "TxnOffsetCommit 成功"这类验收。
- 缺网络故障注入（超时/断连/半包）与协议 fuzz/golden 测试。

### Q-08 正向评价

- `cargo check` / `clippy -D warnings` / `fmt` 全绿，无 `unsafe`
  （业务代码），依赖与 MSRV 已更新。
- wire/connection 层文档质量高，边界与责任写得清楚，是仓库里
  最"干净"的部分。
