# 正确性缺陷（P0 / P1）

以下问题均在基线提交 `a9d69db` 上复核。行号以该提交为准。

> **状态（2026-12-17，0.9.0 `70d544f`）**：C-01 ~ C-12 已全部修复并在本地
> Kafka 4.4 实测；C-11 在 0.9.0 由逐记录 `RecordDelivery` 句柄完成失败可观测性；
> 详见 [README.md](README.md#090-修复记录commit-70d544f)。
>
> **2026-12-18，0.11.0 `5be7c5b`**：补充 tombstone `Option<Bytes>`、多 batch
> FetchResponse 全量解码/交付、topic 删除重建后的 OffsetFetch/fetch session/
> OffsetCommit/producer 重试恢复，以及 consumer group 协调者迁移与 Join/Sync
> 瞬时错误的状态保留；详见
> [README.md](README.md#0110-架构改造记录commit-5be7c5b)。

## C-01 commit/abort 前不 flush 缓冲

**严重级别**：P0　**置信度**：已确认

`end_transaction` 直接发送 EndTxn，不检查/冲刷 `buffer`。缓冲中的记录会在
commit 之后由 linger 定时器发出；此时 `txn_state` 已回到 `Ready`，
`build_request` 会把 `transactional_id` 置为 `None`，于是：

- commit 之后仍能继续写入；
- abort 之后缓冲记录照样写入，且不受事务回滚影响。

`send_batch` 路径必现（它只入缓冲，不触发 flush）。

- 证据：[producer/mod.rs:593](../../../src/producer/mod.rs#L593)、
  [producer/mod.rs:1836](../../../src/producer/mod.rs#L1836)、
  [producer/mod.rs:1518](../../../src/producer/mod.rs#L1518)
- 修复：commit 前强制 `flush_buffer()`；abort 前丢弃 buffer；并明确
  "事务期间不允许有未归属批次的 linger 发送"。

## C-02 事务批次未设置 TRANSACTIONAL 属性位

**严重级别**：P0　**置信度**：已确认

`build_record_batch` 只填 `producer_id` / `producer_epoch` /
`base_sequence`，`attributes` 保持 0。Kafka 通过 batch attributes 的
`0x10` 位识别事务批次；`TRANSACTIONAL` 常量在协议 core 中定义后**全仓零使用**。

- 证据：[producer/mod.rs:1544](../../../src/producer/mod.rs#L1544)、
  [record_batch.rs:73](../../../kafka-client-protocol-core/src/record_batch.rs#L73)
- 影响：broker 不把数据纳入事务索引，abort 不生效，`read_committed`
  消费者可见未提交数据。
- 修复：事务 producer 构建 batch 时 `attributes |= TRANSACTIONAL`，
  并补 EOS 集成测试（abort 后读不到）。

## C-03 TxnOffsetCommit 前缺 AddOffsetsToTxn

**严重级别**：P0　**置信度**：已确认

`send_offsets_to_transaction` 直接向 group coordinator 发送
TxnOffsetCommit；Kafka 协议要求先发送 AddOffsetsToTxn（API key 25）。
生成代码中存在 `AddOffsetsToTxnRequest/Response`，但全仓从未调用。

- 证据：[producer/mod.rs:867](../../../src/producer/mod.rs#L867)
- 影响：consume-process-produce 的 EOS 桥接不可用，broker 会以
  `INVALID_TXN_STATE` 一类错误拒绝。

## C-04 `acks=0` 暴露但不可用

**严重级别**：P0　**置信度**：已确认

`ProducerConfig` 允许 `with_acks(0)`（文档也明确提到），但连接层
`send_request` 始终等待响应帧；acks=0 时 broker 不回包，于是每次 send
等满 `request_timeout`（默认 60s）后报 `RequestTimeout`。

- 证据：[producer/mod.rs:1527](../../../src/producer/mod.rs#L1527)、
  [connection/mod.rs:126](../../../src/connection/mod.rs#L126)、
  [tests/producer_acks.rs:22](../../../tests/producer_acks.rs#L22)
  （测试用 timeout 兜底并容忍超时，等于承认路径不可用）
- 修复：acks=0 走 fire-and-forget（发送并 flush 后立即返回，不注册
  pending），或直接拒绝该配置；不能两者都留。

## C-05 生产者不重试网络类错误

**严重级别**：P0　**置信度**：已确认

`send_records_to_partition` 与 `send_direct_to_partition` 的可重试判定只覆盖
`ProduceError(code).is_retriable()`、`TopicNotFound`、`PartitionNotFound`；
`Io` / `ConnectionClosed` / `RequestTimeout` 落入 `_ => false` 直接
`break`。

- 证据：[producer/mod.rs:1442](../../../src/producer/mod.rs#L1442)、
  [producer/mod.rs:1715](../../../src/producer/mod.rs#L1715)
- 影响：`retries = i32::MAX` 实际只在 broker 返回可重试错误码时生效，
  一次网络抖动即失败。
- 修复：把传输错误纳入可重试集合，并在统一位置做分类（见 D-05）。

## C-06 消费者提交位点领先于交付，close 不提交

**严重级别**：P0　**置信度**：已确认

Group 模式默认 `enable_at_least_once = false`（[config.rs:83](../../../src/consumer/config.rs#L83)），
自动提交使用 `self.offsets`；而该 map 在 **fetch 响应到达时**就推进到
批次末尾。已到达但尚未被 `poll()` 返回、甚至还在 `record_tx`（容量 64）
或 cursor 里的记录，都会被记为已消费。

`enable_at_least_once = true` 时，`consumed_offsets` 也在
`record_tx.send(records).await` **之前**更新（[reactor.rs:1087](../../../src/consumer/reactor.rs#L1087)），
与字段文档"delivered to poll()"不符；channel 里最多 64 个批次仍可能丢失。

正常关闭路径只 leave group、**不做最终 commit**
（[reactor.rs:321](../../../src/consumer/reactor.rs#L321)），最后
`auto_commit_interval`（默认 5s）内的位点会重放。

- 影响：默认模式可从"至多一次"进一步退化为"跳过未处理消息"；
  at-least-once 承诺不成立。
- 修复：只在记录交付给调用方后推进提交位点；close 前同步 commit；
  为 `enable_at_least_once` 明确语义并补测试。

## C-07 seek/rebalance 被旧 fetch 响应覆盖

**严重级别**：P0　**置信度**：已确认

`Seek` 只更新 offsets、删除 cursor 与 `pending_fetches`，不取消在途 fetch，
也没有请求 epoch。旧响应返回后仍被 `handle_fetch_result` 接受：重建 cursor、
把 `offsets` 写回旧位置，导致 seek 失效。rebalance 期间只有 group 模式的
归属检查，同样无法区分旧 assignment 的响应。

另外 `RecordBatchCursor` 从 `batch.base_offset` 开始，不过滤小于请求
offset 的记录；seek/提交落在批次中间时会重复消费。

- 证据：[reactor.rs:391](../../../src/consumer/reactor.rs#L391)、
  [reactor.rs:905](../../../src/consumer/reactor.rs#L905)、
  [types.rs:130](../../../src/consumer/types.rs#L130)
- 修复：per-partition 请求 epoch / generation，响应按 epoch 丢弃；
  创建 cursor 时传入并应用 `fetch_offset`。

## C-08 无 leader / offset 初始化失败时 poll 永久阻塞

**严重级别**：P0　**置信度**：已确认

`fetchable_partitions` 会跳过 `offset < 0` 和无 leader 的分区；事件循环没有
任何"稍后重试 fetch"的定时器。若 subscribe 时 topic 刚创建、leader 尚未
选出，或 ListOffsets 失败，`try_send_fetches` 之后再无调用者：
`poll()` 永远等不到数据也不报错。

- 证据：[reactor.rs:272](../../../src/consumer/reactor.rs#L272)、
  [reactor.rs:760](../../../src/consumer/reactor.rs#L760)
- 修复：增加 fetch retry ticker（带退避），把"不可 fetch"的分区纳入重试；
  初始化失败应在 `subscribe()` 返回错误或通过 poll 返回。

## C-09 rebalance 清空 member_id，FatalError 不恢复

**严重级别**：P0　**置信度**：已确认

心跳返回 `REBALANCE_IN_PROGRESS` 后，`reset_state()` 清空
`member_id` / `generation_id` / `coordinator`；重新 JoinGroup 会以新成员
身份加入，旧成员在 broker 侧占位到 session 超时，导致多成员 rebalance
变慢/反复。

协调器收到 FatalError 后，orchestrator 清空 assignment 但不发 Join
（[reactor.rs:592](../../../src/consumer/reactor.rs#L592)），之后 poll
永远空转，只能由用户重新 subscribe。

- 证据：[group_coordinator.rs:467](../../../src/consumer/group_coordinator.rs#L467)、
  [group_coordinator.rs:490](../../../src/consumer/group_coordinator.rs#L490)
- 修复：REBALANCE 时保留 member_id/generation 用于 rejoin；FatalError
  自动重建 session 或让 poll 返回明确错误。

## C-10 CI/README 的 MSRV 与版本已过期

**严重级别**：P0（工程正确性）　**置信度**：已确认

工作区 `rust-version` 已提升到 1.100，但：

- [ci.yml:70](../../../.github/workflows/ci.yml#L70) 仍写 `MSRV Check (Rust 1.92)`
  并安装 1.92；`cargo build --all-targets` 会因 rust-version 不满足而失败。
- [README.md:248](../../../README.md#L248) 仍写 "Rust 1.92 or later"。
- [README.md:27](../../../README.md#L27) 安装版本仍是 `0.5`（实际 0.8.0）。
- README 示例 `vec!["127.0.0.1:9092".parse()?]` 与 `Vec<String>` API 不匹配。

修复：CI 用 1.100；README 版本/MSRV/示例同步；后续可考虑用
`cargo-msrv` 或 CI 矩阵锁定。

## C-11 SendBatch 失败不可观测，pending 与 records 可错位

**严重级别**：P1　**置信度**：已确认

`buffer_records` 只 push records、不建 pending；自动/linger flush 失败仅
`warn!`。调用方拿不到任何 per-record 结果。若同一分区同时混用
`send()` 与 `send_batch()`，`entry.pending` 与 `entry.records` 数量不一致，
按位置配对会把 `send()` 的回执挂到 batch 记录上。

- 证据：[producer/mod.rs:441](../../../src/producer/mod.rs#L441)、
  [producer/mod.rs:1855](../../../src/producer/mod.rs#L1855)、
  [producer/mod.rs:1135](../../../src/producer/mod.rs#L1135)
- 修复：为 batch 记录维护显式 pending 占位（或统一的 `RecordEntry`），
  失败时通过 flush 的返回值/回调暴露。

## C-12 `with_linger(0)` 使后台任务 panic

**严重级别**：P1　**置信度**：已确认

`tokio::time::interval(Duration::ZERO)` 会 panic；配置 setter 无校验，
panic 发生在 `tokio::spawn` 的 actor 内，之后所有 send 得到
`ConnectionClosed`。

- 证据：[producer/mod.rs:1824](../../../src/producer/mod.rs#L1824)、
  [producer/mod.rs:296](../../../src/producer/mod.rs#L296)
- 修复：`max(1ms)` 或校验返回 `Result`。
