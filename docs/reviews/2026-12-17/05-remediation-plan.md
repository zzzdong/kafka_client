# 修复路线与验收标准

> 本文件是建议，不是承诺排期。优先级以"数据正确性 > 安全 > 性能 >
> 可维护性"排序。

## 版本映射（2026-12-17 确定）

| 版本 | 范围 | 状态 |
|---|---|---|
| 0.8.1 | 纯修复：R-01/R-02/R-04/R-05/R-09、P-01/P-02/P-03，以及 R-03（EC/ct_eq）、R-08（错误上报）、R-10（参数上限） | 已提交 `c2259cf`（本地 tag `v0.8.1`） |
| 0.9.0 | 其余 P1：R-06（PLAIN 门禁）、R-07（zeroize/脱敏）、R-08 mTLS 严格校验、R-03 SND_SEQ、R-10 channel binding、C-11 失败可观测、R-01 ASN.1 残留 | 已提交 `70d544f`（`750a966`/`97e5e99`/`9107e5f`/`70d544f`）；`-PLUS` 需对端支持，Kafka 4.4 broker 未实现 |
| 0.10.0 | P2 第一批：D-01、D-04、D-06 基础、D-02 主体、P-04/P-05、Q-01（producer/consumer）、Q-05 | 已提交 `5470da1`（`2406ac1`/`7109aa4`/`37d4c08`/`5d98b78`/`bd9885c`/`5470da1`）；protocol crates 升至 0.3.0 |
| 0.11.0 | P2 剩余：D-02 tombstone `Option<Bytes>`、D-03 标准订阅/分配（`CooperativeSticky` 移除、KIP-429 未实现）、D-05 错误模型、D-07 API 一致性、D-06 coordinator/DNS 收敛、Q-01 剩余拆分（connection/admin）、Q-02/Q-04/Q-06/Q-07；发布前复审修复 TLS 分层、多 batch FetchResponse、consumer group 瞬时错误/异构分配、producer 重试刷新、stale topic-id 恢复 | 已提交 `5be7c5b` 并完成发布前 CI 稳定化（本地 tag `v0.11.0` 指向最终发布提交）；`kafka_client` 0.11.0、protocol crates 与 `krb5-gss` 0.3.1；详见 [README.md](README.md#0110-架构改造记录commit-5be7c5b) |

## 第一阶段：0.8.x 热修（P0）

| 序号 | 任务 | 关联 | 验收 |
|---|---|---|---|
| 1 | 事务完整性：commit 前 flush、abort 丢弃 buffer、批次置 TRANSACTIONAL 位 | C-01/C-02 | EOS 集成测试：abort 后 read_committed 读不到；commit 后无新写入 |
| 2 | 补 AddOffsetsToTxn | C-03 | consume-process-produce 事务集成测试通过 |
| 3 | `acks=0` 二选一：fire-and-forget 或拒绝配置 | C-04 | 单元 + 集成测试覆盖 |
| 4 | 生产者网络错误重试（Io/ConnectionClosed/RequestTimeout） | C-05 | 断网注入测试可恢复 |
| 5 | 消费者只提交已交付位点；close 前 commit | C-06 | 崩溃/重启语义测试（at-least-once 不丢） |
| 6 | seek/rebalance 请求 epoch + cursor 过滤 fetch_offset | C-07 | seek 到批次中间不重复；rebalance 后无旧响应污染 |
| 7 | fetch retry ticker（无 leader/offset 未就绪） | C-08 | 新建 topic 后 poll 能自动开始消费 |
| 8 | rebalance 保留 member_id；FatalError 自动恢复或 poll 报错 | C-09 | 多成员 rebalance 稳定，无长时间占位 |
| 9 | CI MSRV 1.100、README 版本/MSRV/示例同步 | C-10 | CI 绿；README 示例可编译（可加 doc test） |

## 第二阶段：协议与安全（P1）

| 序号 | 任务 | 关联 |
|---|---|---|
| 10 | 全链路 decode 返回 Result，补齐长度检查/varint 上限 | R-01 |
| 11 | 解压上限、先验 CRC、限制 `Vec::with_capacity` | R-02 |
| 12 | GSS `ec == mac_len` + `ct_eq` + SND_SEQ 校验 | R-03 |
| 13 | keytab 按 etype 选 key 并校验长度 | R-04 |
| 14 | KDC connect/read/write 超时 | R-05 |
| 15 | PLAIN 明文门禁/告警 | R-06 |
| 16 | 凭据脱敏 Debug + zeroize | R-07 |
| 17 | TLS native certs 错误上报；mTLS 配置完整性校验 | R-08 |
| 18 | Kerberos nonce/sname 校验 | R-09 |
| 19 | SCRAM 迭代/salt 上限；评估 channel binding | R-10 |
| 20 | 修 tagged 编码、`default` 字面量、legacy 可空字段 | P-01/P-02/P-03 |
| 21 | 修 `with_compression` 或移除该 API；确认 Snappy framing | P-05 |
| 22 | 修 `with_linger(0)`；SendBatch 回执/错位 | C-11/C-12 |

## 第三阶段：语义重构（P2）

- producer：accumulator（per-broker 合批、压缩、in-flight 上限、
  有界队列）+ 独立 I/O task（D-01）。
- consumer：fetch session、read_committed、tombstone 用 `Option<Bytes>`、
  poll 语义与 `max.poll.interval`、退避调度（D-02）。
- group：与标准 ConsumerProtocolSubscription 对齐，
  cooperative-sticky 要么真正实现、要么改名/移除（D-03）。
- 错误模型分层、coordinator/DNS 工具收敛、重连 single-flight
  （D-05/D-06）。
- 拆分大文件、清理死代码与吞错、统一文档语言（Q-01~Q-06）。

## 测试建议

1. **协议 golden/fuzz**：用真实 broker 抓包作为 golden；对 decode 做
   proptest 变异（截断、超长 varint、伪造 count、压缩炸弹），断言
   "返回 Err 而不是 panic/OOM"。
2. **事务 EOS**：abort/commit、跨分区、send_offsets_to_transaction、
   失败后重新 init。
3. **消费者语义**：seek 到批次中间、rebalance 期间 poll、崩溃重启、
   topic 后创建、leader 迁移。
4. **故障注入**：断连、半包、慢 broker、KDC 无响应、证书错误。
5. **混组测试**：与 Java 客户端同组，验证 assignment 协议兼容。
6. **CI 增补**：`cargo doc -D warnings`（或先修链接）、
   `cargo test --all-targets`、feature 组合编译。

## 复审约定

修复完成后，在本目录新增 `YYYY-MM-DD-<slug>/`，逐条引用本批次问题 ID，
标注 `Fixed by <commit>` 或保留 `Open` 并说明原因。不要覆盖本批次原始
结论。
