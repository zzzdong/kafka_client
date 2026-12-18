# 2026-12-17 全量审查：架构与实现

## 元信息

| 项 | 值 |
|---|---|
| 审查日期 | 2026-12-17 |
| 基线提交 | `a9d69db`（`fix: resolve compiler and clippy warnings`，包含 v0.8.0、MSRV 1.100、依赖升级） |
| 审查对象 | `src/`（约 1.1 万行）、`krb5-gss`（约 5 千行）、`kafka-client-protocol*` |
| 规模 | 264 个 Rust 文件 / 30,636 行 / 26,297 行代码（tokei） |
| 方法 | 核心路径通读 + 生产者/消费者/协议/安全四组并行深审 + 逐条回源码核对 + 构建与测试实测 |
| 是否改动代码 | 否（只读审查） |

## 结论

**架构分层清晰、工程化基线良好，但实现距"生产可用的 Kafka 客户端"仍有明显差距。**
基础 PLAINTEXT/SASL/TLS 的 produce/consume 主路径可用；事务（EOS）路径不可用；
消费者位点提交、seek/rebalance、失败恢复不符合 Kafka 语义；协议与认证层存在可被
对端输入触发的 panic/OOM 面。

### 评分（主观，供排期参考）

| 维度 | 评价 | 说明 |
|---|---|---|
| 架构分层 | **A-** | 四层边界清楚，escape hatch 设计成熟 |
| 连接/传输层 | **B+** | reactor 多路复用干净；重连/超时策略偏弱 |
| 协议层 | **B-** | 主路径正确；tagged/default/旧版可空字段有缺陷；输入校验不足 |
| 生产者 | **C** | 基础发送可用；EOS、acks=0、网络重试不正确 |
| 消费者 | **C** | 能消费；提交位点、seek、rebalance、失败恢复语义错误 |
| 安全 | **B-** | 证书校验不可绕过、AP-REP 严格互认；PLAIN 可明文、凭据无 zeroize、panic 面 |
| 干净度 | **B** | 0 warning、fmt/clippy 干净；大文件、死代码、文档漂移 |

### 实测结果

| 命令 | 结果 |
|---|---|
| `cargo check --workspace --all-targets` | 通过，0 warning |
| `cargo clippy --workspace --all-targets` | 通过，0 warning |
| `cargo fmt --all -- --check` | 通过 |
| `cargo test --workspace` | 通过（kafka_client 68、krb5-gss 95，含 doctest） |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace` | **失败**（intra-doc link 错误，见 Q-05） |

> 集成测试默认不运行（`#![cfg(feature = "integration_tests")]`），需要 Kafka + Docker。

## 文档索引

| 文件 | 内容 |
|---|---|
| [01-architecture.md](01-architecture.md) | 分层、连接层、元数据/管理端架构评价 |
| [02-correctness.md](02-correctness.md) | C-01 ~ C-12：事务、acks、重试、消费者位点等 P0 |
| [03-robustness-security.md](03-robustness-security.md) | R / P 系列：panic/OOM 面、认证与密钥处理、协议实现缺陷 |
| [04-design-cleanliness.md](04-design-cleanliness.md) | D / Q 系列：语义差距、API 设计、死代码与文档 |
| [05-remediation-plan.md](05-remediation-plan.md) | 修复顺序、验收标准、测试建议 |

## 问题总览

| ID | 严重级别 | 标题 | 置信度 | 状态 |
|---|---|---|---|---|
| C-01 | P0 | commit/abort 前不 flush 缓冲 | 已确认 | Fixed |
| C-02 | P0 | 事务批次未设置 TRANSACTIONAL 属性位 | 已确认 | Fixed |
| C-03 | P0 | TxnOffsetCommit 前缺 AddOffsetsToTxn | 已确认 | Fixed |
| C-04 | P0 | `acks=0` 暴露但不可用 | 已确认 | Fixed |
| C-05 | P0 | 生产者不重试网络类错误 | 已确认 | Fixed |
| C-06 | P0 | 消费者提交位点领先于交付，close 不提交 | 已确认 | Fixed |
| C-07 | P0 | seek/rebalance 被旧 fetch 响应覆盖 | 已确认 | Fixed |
| C-08 | P0 | 无 leader/offset 时 poll 永久阻塞 | 已确认 | Fixed |
| C-09 | P0 | rebalance 清空 member_id，FatalError 不恢复 | 已确认 | Fixed |
| C-10 | P0 | CI/README 的 MSRV 与版本已过期（会直接红） | 已确认 | Fixed |
| C-11 | P1 | SendBatch 失败不可观测，pending 与 records 可错位 | 已确认 | Fixed (0.9) |
| C-12 | P1 | `with_linger(0)` 使后台任务 panic | 已确认 | Fixed |
| R-01 | P1 | 协议解码多处无边界检查，可 panic | 已确认 | Fixed (0.8.1 + 0.9 ASN.1 残留) |
| R-02 | P1 | record batch 解压炸弹 + `Vec::with_capacity` OOM | 已确认 | Fixed (0.8.1) |
| R-03 | P1 | GSS_WRAP 的 EC 可越界切片且非常量时间比较 | 已确认 | Fixed (0.9) |
| R-04 | P1 | keytab 多 enctype 时按错误长度解密可 panic | 部分确认 | Fixed (0.8.1) |
| R-05 | P1 | KDC 连接与读写无超时 | 已确认 | Fixed (0.8.1) |
| R-06 | P1 | SASL PLAIN 允许明文传输，无门禁 | 已确认 | Fixed (0.9) |
| R-07 | P1 | 凭据/密钥 Debug 泄漏，缺少 zeroize | 已确认 | Fixed (0.9) |
| R-08 | P1 | TLS 忽略 native certs 错误；mTLS 半配置静默降级 | 已确认 | Fixed (0.9) |
| R-09 | P1 | Kerberos 未校验 AS-REP/TGS-REP nonce 与 sname | 已确认 | Fixed (0.8.1) |
| R-10 | P1 | SCRAM 迭代次数无上限，无 channel binding | 已确认 | Fixed (0.9，注：Kafka 4.4 broker 未实现 `-PLUS`) |
| P-01 | P1 | derive 的 tagged field 编码生成坏帧 | 已确认（潜伏） | Fixed (0.8.1) |
| P-02 | P1 | `default = ...` 属性整体失效 | 已确认 | Fixed (0.8.1) |
| P-03 | P1 | 旧版可空 String/Bytes 误按 i32 判定 | 已确认（旧 broker） | Fixed (0.8.1) |
| P-04 | P2 | `Option<T>` 的 size/decode 编解码不对称 | 部分确认（潜伏） | Fixed (0.10) |
| P-05 | P2 | `with_compression` 无编码实现；Snappy framing 疑不兼容 | 部分确认 | Fixed (0.10) |

设计与干净度问题（D / Q 系列）见 [04-design-cleanliness.md](04-design-cleanliness.md)。

## 与后续审查的关系

- 后续复审以本批次的问题 ID 为追踪单位；修复后在对应批次文档中标注
  `Fixed by <commit>`，本文件状态同步更新。
- 基线提交之后的改动（含本次审查后的修复）不在本报告结论覆盖范围内。


## P0 修复记录（2026-12-17，commit `86631de`）

C-01 ~ C-10 已在基线提交之后修复；C-11 的 pending/records 对齐与 C-12 一并处理。
已提交于 `86631de`（`fix: resolve P0 correctness issues from the 2026-12-17 review`）。

### 代码改动

| 问题 | 修复要点 |
|---|---|
| C-01 | commit 前强制 `flush_buffer()`；abort 前 `discard_buffer()` 并失败未发送的 pending |
| C-02 | 事务 batch 置 `attributes |= TRANSACTIONAL`，且仅在 `InTransaction` 时设置 |
| C-03 | 新增 `AddOffsetsToTxn`（含 coordinator 重定位与重试），之后再发 TxnOffsetCommit |
| C-04 | 连接层新增 `send_no_response`，集群层新增 no-response 路由；acks=0 走 fire-and-forget，返回 `offset=-1` |
| C-05 | 统一 `is_retryable_error`（Io / ConnectionClosed / RequestTimeout / CorrelationIdMismatch 等） |
| C-06 | 新增 `MarkDelivered` 命令与 `delivered_offsets`；commit 只使用已交付位点；close 等待最终 commit |
| C-07 | 新增 `fetch_generation`，seek/rebalance 时递增并清空 pending；旧响应直接丢弃；cursor 过滤 `< fetch_offset` 的记录 |
| C-08 | 新增 500ms fetch retry ticker；失败后 backoff；`try_send_fetches` 返回真实发送结果；direct 模式可补建 assignment |
| C-09 | rebalance 时保留 member_id/generation（只置 Idle）；FatalError 后自动重发 Join |
| C-10 | CI MSRV 改 1.100；README 版本改 0.8、MSRV 改 1.100、修正示例的 `Vec<String>` 用法 |
| C-11 | `BufferedEntry.pending` 与 records 1:1 对齐（`Option<Sender>`），修掉 send/send_batch 混用错位 |
| C-12 | `with_linger(0)` 收敛为 1ms，actor 侧再做一次 `.max(1)` |

另：实测发现 KIP-890 的 EndTxn 会返回递增的 producer epoch；已在 `end_transaction`
中处理 epoch 变化（清空 per-partition sequence），否则第二个事务会报
`OUT_OF_ORDER_SEQUENCE_NUMBER`。

### 验证

- `cargo check --workspace --all-targets`：通过
- `cargo clippy --workspace --all-targets`：0 warning
- `cargo fmt --all -- --check`：通过
- `cargo test --workspace`：全部通过（新增 retry/linger/cursor 单测）
- 本地 Kafka 4.4.0（KRaft，transaction.version=2）实测通过：
  - 普通 produce/consume、group commit、close 后从已提交位点恢复
  - seek 到 0 重放
  - acks=0：3 条记录写入、`offset=-1`、无超时
  - 事务 commit/abort；`kafka-console-consumer --isolation-level`
    验证 aborted 记录仅 read_uncommitted 可见（2 committed vs 3 total）
  - `send_offsets_to_transaction`（AddOffsetsToTxn + TxnOffsetCommit）成功，
    提交位点经 `fetch_group_offsets` 核对为 2
  - 订阅时尚不存在的 topic 在 1.5s 后自动恢复消费
  - 预取 600 条只 poll 200 条后 close，新 consumer 从 200 开始（不是 600）
- 内网 SASL/PLAIN Kafka（10.2.161.150）用于验证普通 produce/consume 与
  acks=0；该 broker 的事务 produce 即使使用 Java 官方客户端也会挂起，
  因此 EOS 验证改在本地 Kafka 完成。


## 0.8.1 修复记录（commit `c2259cf`）

协议与安全子集已随 0.8.1 发布（本地 tag `v0.8.1`，未推送/未 publish）：

| 范围 | 提交 |
|---|---|
| 协议健壮性（R-01/R-02）与 P-01/P-02/P-03 | `ffb19dc` |
| Kerberos/GSS/SCRAM/TLS 安全（R-03/R-04/R-05/R-08 错误上报/R-09/R-10 上限） | `d5b6e26` |
| 版本与 CHANGELOG | `c2259cf` |

验证：`cargo fmt --check`、`clippy -D warnings`、`cargo test --workspace` 全部通过；
另在本地 Kafka 4.4（PLAINTEXT）回归了普通 produce/consume、acks=0 与事务 commit。

0.9 已继续完成 R-06（PLAIN 门禁）、R-07（凭据 zeroize/脱敏）、R-03 的 SND_SEQ、
R-08 的 mTLS 严格校验、R-10 的 channel binding、C-11 的失败可观测性，详见下节；
P2 架构改造转入 0.10。

## 0.9.0 修复记录（commit `70d544f`）

0.9.0 完成本批次剩余全部 P1 项（本地 tag `v0.9.0` 指向 `70d544f`；未推送/未 publish）：

| 范围 | 提交 |
|---|---|
| R-01 的 ASN.1 残留、R-03 的 SND_SEQ、R-07 的 krb5-gss 脱敏/zeroize | `750a966` |
| C-11：`send_batch` 逐记录 `RecordDelivery` 句柄与 `PendingRecord` 结构配对 | `97e5e99` |
| R-06 PLAIN 门禁、R-07 主 crate、R-08 mTLS 严格校验、R-10 `-PLUS` channel binding | `9107e5f` |
| 版本与 CHANGELOG | `70d544f` |
| CI：musl 测试二进制改用 Cargo JSON 产物路径 | `583762b` |

（本文件的状态表与记录更新见随后的 docs 提交；源码提交以表中 hash 为准。）

### 验收与设计说明

- **R-06**：`ClientConfig::validate` 在 DNS/建连前拒绝非 TLS 的 PLAIN；
  低层 `connection::Builder` 做同样的防御性检查；显式
  `allow_plaintext_sasl` 才放行并 `warn!`。SCRAM/GSSAPI 明文不受影响。
  本地/CI 的 SASL_PLAINTEXT 测试均显式 opt-in。
- **R-07**：`SaslCredentials` 手写脱敏 `Debug` 并在 drop 时 zeroize；SCRAM
  的 password/salted password/AuthMessage 与派生密钥用 `Zeroizing`；PLAIN
  握手缓冲在构造请求后清零。`krb5-gss` 新增 `secret::Redacted`/`wipe`
  统一脱敏与擦除，密钥类型（KeytabEntry、EncryptionKey、AcquiredTicket、
  上下文 session key 等）不再经 `Debug` 泄漏。
- **R-08**：mTLS 只配 cert 或只配 key 直接报错（不再静默
  `with_no_client_auth`）；空 domain、CA/客户端证书/私钥读取失败均带
  路径信息；native 根证书为空时把首个加载错误带入错误消息。
- **R-03**：WRAP 与 MIC 共用接收方向 SND_SEQ，验签/解密通过后才推进；
  回放、倒退、序号耗尽均 fail-closed；`verify_mic_token` 改为 `&mut self`。
- **R-10**：实现 `SCRAM-SHA-256-PLUS`/`SCRAM-SHA-512-PLUS`，使用 RFC 5929
  `tls-server-end-point`；`NetworkStream` 新增 `tls_server_end_point()`，
  按证书签名算法选择 SHA-256/384/512（SHA-1/MD5 回退 SHA-256）。
  注意：Kafka 4.4 的 `ScramMechanism` 仅支持 `SCRAM-SHA-256/512`，
  因此 `-PLUS` 只能与声明支持该机制的 broker/代理配合使用；单元测试覆盖
  GS2 头、`c=` 绑定输入、服务端签名校验与畸形证书回退，未能做真实 broker
  E2E（对端不支持）。
- **C-11**：`PendingRecord { record, delivery }` 从类型上保证记录与回执
  1:1；`send_batch` 原子入缓冲并返回 `Vec<RecordDelivery>`；所有失败路径
  （无 leader、broker 错误、拆批后单条过大、事务 abort、关闭）均向句柄
  写入 `Err`，`flush/commit/close` 在存在记录失败时返回首个错误。

验证：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、
`cargo test --workspace`（kafka_client 99 单测、krb5-gss 127 单测）全部通过；
在本地 Kafka 4.4（PLAINTEXT，单 broker）回归 `producer_api`（6）、`transactions`（3）、
`producer_acks`（4）、`produce_consume`（4）、`consumer_api`（3）、`consumer_group`（3）、
`consumer_seek`（1）、`large_batch`（1）、`multi_topic`（1）、`offset_commit`（1）、
`offset_reset`（1）、`produce_with_keys`（1）、`cluster`（4）；另在内网 SASL/PLAIN
broker 验证 `auth`（2，含 PLAIN 显式 opt-in 成功与错误凭据被拒）。
`admin` 的 1 个用例与 `reproduce_0x7b` 的 2 个用例失败为环境差异：前者断言
docker-compose 设置的 `offsets.topic.replication.factor=3`（本机 broker 为 1），
后者需要 Kerberos KDC 容器/keytab，均与本次改动无关。

### 仍未完成（转入 0.10）

- R-10 的完全 SASLprep（当前仍为简单转义）与真实 broker 的 `-PLUS` 互操作验证；
- R-03 的握手期 WRAP 协商 token 是否计入首条 SND_SEQ（需真实 broker 抓包确认）；
- R-07 的派生临时密钥（`dk_for` 等）零化、`handshake` 中请求 `Bytes` 副本的清理；
- P2 架构项：D-01~D-07、Q-01~Q-08、P-04/P-05。

## 0.10.0 架构改造记录（commit `5470da1`）

0.10.0 完成 D-01 生产者 accumulator、D-02 消费者语义主体、D-04 管理端、
D-06 连接池基础设施、P-04/P-05 协议遗留，并拆分 producer/consumer 大文件、
修复全部 rustdoc 告警；本地 tag `v0.10.0` 指向 `5470da1`（未推送/未 publish）。

| 范围 | 提交 |
|---|---|
| P-04/P-05 协议线格式（Option/tagged/默认值/压缩/xerial Snappy/Kafka 4.4 golden） | `2406ac1` |
| D-06 基础：broker 单飞重连 + 指数退避 + 异步 DNS + no-replay 发送/版本查询 | `7109aa4` |
| D-01 producer accumulator：有界缓冲、per-broker 合批、压缩、in-flight、sequence 安全模型、模块拆分 | `37d4c08` |
| D-02 consumer：KIP-227 fetch session、READ_COMMITTED、pull-based poll、seek/epoch、max.poll.interval、模块拆分 | `5d98b78` |
| D-04 admin：controller 变更不重放、逐资源错误、GroupOffsets/GroupList、get_broker_config Result | `bd9885c` |
| 版本（kafka_client 0.10.0、protocol crates 0.3.0）、CHANGELOG、README、CI 文档/工作区检查 | `5470da1` |

### 逐项状态

| ID | 状态 | 说明 |
|---|---|---|
| D-01 | Fixed (0.10) | 有界 accumulator/背压、per-broker 多分区合批、真实压缩、per-broker in-flight、数据面异步 I/O；控制面 RPC 仍在 actor 内联但均受 deadline 约束（遗留项见下） |
| D-02 | 部分修复 | fetch session、READ_COMMITTED、poll cap/超时/取消安全、max.poll.interval、seek_and_wait/epoch、backoff、close 等已实现；**tombstone `Option<Bytes>` 未改**（下一阶段） |
| D-03 | Open | `ConsumerProtocolSubscription` 仍把 previous assignment 放在 user_data；cooperative-sticky 仍未增量实现（下一阶段） |
| D-04 | Fixed (0.10) | 变更操作不重放、NOT_CONTROLLER 仅全量时重试、offsets/组/配置错误逐项透传、不再伪造 topic |
| D-05 | Open | 错误模型仍 stringly-typed（`Io(String)`/`Protocol(String)` 等），下一阶段分层并保留 source/retryable 分类 |
| D-06 | 部分修复 | broker 连接单飞+退避、cluster/metadata 异步 DNS 已完成；coordinator 查找仍有三套实现、admin/consumer/producer 的 DNS/重连工具尚未收敛（下一阶段） |
| D-07 | Open | `Client::close` 消费 self、`producer()` 可失败构造、`OffsetHandle` 默认值等 API 一致性问题留待下一阶段 |
| P-04 | Fixed (0.10) | Option 字段级/Message 封套、tagged Option/默认值/解码、非 Option encoded_as_bytes、codegen nullable struct、golden 校验 |
| P-05 | Fixed (0.10) | RecordBatch 真正压缩（gzip/snappy xerial/lz4/zstd）、xerial 编解码、CRC/长度/计数/attributes 一致性、Kafka 4.4 双向互操作验证 |
| Q-01 | 部分修复 | producer/consumer 已拆分；admin.rs、gss.rs、crypto.rs、connection/mod.rs 仍偏大 |
| Q-02 | 部分修复 | 删除 `spawn_health_check`、`send_to_partition_no_response` 等；其余死代码待清理 |
| Q-03 | 部分修复 | 修复 offsets/commit/描述等吞错路径；其余 `let _ =` 与 derive `.ok()` 待清理 |
| Q-04 | 部分修复 | producer 的 Mutex unwrap 收敛为 poison 恢复；其余 panic 面待评估 |
| Q-05 | Fixed (0.10) | README 版本/示例更新；`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace` 通过并纳入 CI；CI lint/unit/MSRV 改为 workspace |
| Q-06 | Open | 注释语言混杂仍存在（公共 API 文档基本英文，内部中文注释较多） |
| Q-07 | 部分修复 | 新增 producer_accumulator(11)/consumer_semantics(3)/admin 错误路径(11) 等集成测试；故障注入（断连/慢 broker/leader 迁移）仍缺 |

### 复审与验证

- 独立复审发现并修复的阻断/重要项：
  - producer：ambiguous 失败回滚复用 sequence、MESSAGE_TOO_LARGE 拆批水位错乱、
    flush/commit 遗忘已失败记录、事务 fatal/并发 commit 竞态、聚合请求 deadline 归因；
  - consumer：取消 poll 丢记录并推进提交位点、回退 seek 后 delivered 不回退、
    KIP-227 同 epoch 流水线导致会话反复重置、leave/unsubscribe 后自动重入组、
    increment assign 丢预取记录、READ_COMMITTED 的 ListOffsets/require_stable 缺口；
  - admin：controller 故障后陈旧路由、`send_to_broker` 同 broker 重放、
    `.any()` 混合响应整批重放、get_broker_config 部分失败误报 Ok(None)、
    v10 未知 topic 名称归属、describe_groups 单组失败拖垮全部；
  - protocol：tagged `Option` 被新封套二次包裹、非 Option `encoded_as_bytes`、
    codegen 引用 struct 丢 `nullable_versions`、tagged 默认值用 Rust 全零而非协议默认、
    flexible 解码丢弃 tag；并发现 consumer FetchRequest 使用 Rust 默认值
    (`ReplicaState(0,0)`/`high_watermark=0`) 会被 Kafka 当作 follower fetch 的
    跨模块问题（已在 consumer 修复）。
- 验证：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、
  `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace`、
  `cargo test --workspace` 全部通过（kafka_client 276 单测、krb5-gss 127、
  protocol-core 42、protocol 22+2、derive 2、codegen 6）。
- 本地 Kafka 4.4（PLAINTEXT 单 broker）集成回归 16 个目标、共 55 项全部通过：
  admin(11)、cluster(4)、consumer_api(3)、consumer_group(3)、consumer_seek(1)、
  consumer_semantics(3)、large_batch(1)、multi_topic(1)、offset_commit(1)、
  offset_reset(1)、produce_consume(4)、produce_with_keys(1)、
  producer_accumulator(11)、producer_acks(4)、producer_api(6)、transactions(3)。
- 协议层和压缩与真实 Kafka 4.4.0 做了 golden/双向互操作比对；TLS/SASL/Kerberos
  与多 broker 场景未在本轮本地复跑（CI 中保留对应 job）。

### 转入下一阶段（0.11 / 后续主题版本）

- **D-03 + D-02 残留**：标准 `ConsumerProtocolSubscription`（topics + user_data
  + owned_partitions + generation）、真正的 cooperative-sticky（KIP-429）或移除/改名；
  tombstone `Option<Bytes>` 与 `ConsumerRecord.value` API 变更及配套测试迁移。
- **D-05**：分层错误模型（transport/broker/protocol/auth/config），保留
  `ErrorKind`/source/retryable，统一 `is_retriable` 判断并清理字符串错误。
- **D-07**：`Client::close` 消费 self、`producer()`/`consumer()` 可失败构造、
  `OffsetHandle`/`GroupHandle` 错误可见性、`NewTopic` 自动分配字段等。
- **D-06 残留**：coordinator 查找三处收敛、admin/consumer/producer 的 DNS/重连复用；
  把 producer/consumer 的事件循环控制面 RPC 移出（spawn + completion）。
- **Q-01/Q-02/Q-03/Q-04/Q-06/Q-07**：admin.rs 拆分、死代码/吞错/unwrap 清理、
  注释语言统一、故障注入（断连/慢 broker/leader 迁移/ACL）测试；
  derive 非 Option 裸类型/路径限定类型的健壮性；协议层单响应多 RecordBatch 解码。

## 0.11.0 架构改造记录（commit `5be7c5b`）

0.11.0 收口 2026-12-17 审查剩余 P2 项（D-02 tombstone、D-03、D-05、D-06 残留、
D-07、Q-01 剩余拆分、Q-02/Q-03/Q-04/Q-06/Q-07），并修复发布前独立复审发现的
High/Medium 缺陷。初始发布提交为 `5be7c5b`，其后完成 CI 稳定化（见下节）；
本地 tag `v0.11.0` 指向包含稳定化修复的最终发布提交（未推送/未 publish）。
版本：`kafka_client` 0.11.0，`kafka-client-protocol`/`-core`/`-derive` 与
`krb5-gss` 0.3.1（`kafka-client-protocol-codegen` 保持 0.2.0，不发布）。

| 范围 | 提交 |
|---|---|
| D-05 分层错误模型：`ErrorLayer`、结构化 `Io`/`TlsError`/`Protocol`、`ErrorSource`/`source()`、`broker_code()`、`BufferLimitExceeded`、集中 retry/terminal/corruption 策略、调用点迁移 | `bbe2fff` |
| D-03 标准 `ConsumerProtocolSubscription`/`Assignment` 线格式（v2/v0-v1，Java v3 兼容）、`Sticky` 用标准 `owned_partitions`、移除 `CooperativeSticky`（KIP-429 未实现） | `fce8a86` |
| D-02 tombstone：`ConsumerRecord`/`ProducerRecord.value: Option<Bytes>`、producer tombstone builders、null/empty 全链路与事务测试；D-07 API 一致性：`Client::close(self)`、可失败工厂 + `validate()`、`OffsetHandle`/`GroupHandle` 返回 `Result`、`NewTopic` 自动 `-1` | `fa3b770` |
| Q-01 `connection` 拆分（handle/reactor/sequential/builder/handshake）、Q-02 死代码、Q-04 非测试 panic、Q-06 本范围注释英文化 + cluster/SCRAM 吞错/地址修复 | `635c979` |
| D-06 coordinator 查找三处收敛（`cluster::coordinator`）+ 全部 DNS 经异步 `cluster::address` + bootstrap/host:port 解析 | `54b8546` |
| Q-06 协议 crates / tests / examples 注释英文化、derive 死代码/吞错清理、`VersionRange::try_parse`、codegen 模板英文化 | `62f2f25` |
| Q-07 `tests/java_interop.rs` + Java fixture（混组双向 leader）、`tests/fault_injection.rs`、connection 故障注入单测、broker 重连 single-flight/退避单测 | `7fb6961` |
| Q-01 `admin.rs` 拆分为 `src/admin/{mod,types,topics,groups,configs,acls,records,offset_fetch,offset_commit}.rs` | `b4d3ee1` |
| stale topic-id 恢复 F-1/F-2/F-3：group subscribe OffsetFetch、活动增量 fetch session、producer 重试重解析；测试 L1/L2/L3 | `f3c7de3` |
| 复审修复：TLS/SASL_SSL 下 TCP 失败归可重试 `Io`（仅握手/配置/证书为 `TlsError`） | `55a1398` |
| 复审修复：`FetchResponse` 多 RecordBatch（`Option<Vec<RecordBatch>>` + derive `Option<Vec<T>>` + fetcher 全量处理）；derive 版本范围/default 严格校验 | `bb09e68` |
| 复审修复：心跳/协调者迁移与 Join/Sync 瞬时错误保留成员状态、异构订阅分配、sticky generation 裁决、`max_wait=0` 校验 | `6202aba` |
| 复审修复：producer `PartitionNotFound`/`TopicNotFound` 重试刷新、`retries` 口径（不含首次尝试）、`MESSAGE_TOO_LARGE` 直接拆分、错误保留 | `357e643` |
| 复审修复：OffsetFetch 保码优先于 name 解析、`UNKNOWN_TOPIC_OR_PARTITION` 分级、不可解析响应有界、OffsetCommit stale topic-id 重建重试；fault_injection 扩至 9 项（含 producer 重建窗口） | `ff5904f` |
| 复审修复：coordinator 不重试 terminal 传输错误、DNS 失败规范化为可重试 `Io(AddrNotAvailable)`、port 0 拒绝、错误层文档修正 | `600b8be` |
| 版本（0.11.0 / 0.3.1）、CHANGELOG、README、CI/run-all-tests、publish.sh、多 topic 可重复测试、Java fixture WARN 断言 | `5be7c5b` |

### 0.11.0 发布稳定化（`5be7c5b` 之后）

- `ffe945c`：`krb5-gss` 的 `EncKdcRepPart.TicketFlags` 按 RFC 4120 BIT STRING
  编解码（兼容旧 INTEGER 形态），修复真实 KDC 互操作。
- `840de3f`、`5972418`、`74a72c5`、`91540b4`、`c0c7bde`、`d480444`、
  `85ff08d`：统一集成测试 harness（唯一资源名、清理、硬超时、
  `run_with_timeout`），CI 改用 `cargo-nextest --profile ci`，并建立
  Kafka 3.9.0–4.4.0 全量矩阵（单节点/3-broker/SASL/TLS/ACL/Kerberos/
  多 broker Kerberos/Java 互操作）与 legacy ZooKeeper 矩阵
  （Kafka 2.8.0/3.0.0/3.3.0/3.6.0）。
- `a3f6210`、`0c90de4`、`cf3e2b8`、`92d494d`、`5f9eec2`：修复 clippy 断言、
  Kafka listener 配置与 legacy 就绪检查；Kerberos 多节点 test runner 改为
  显式 opt-in；CP 7.3.0 容器在 cgroup v2 runner 上使用
  `-XX:-UseContainerSupport` 避免 Zulu 11.0.16 平台 MBean 初始化 NPE。
- `f970f8b`：Kafka 2.x/3.x 的 legacy `OffsetFetch`（<v8）补齐 flat
  `group_id` 字段。
- `5f9eec2`：事务性 producer 对 broker 侧仍为 `Empty` 的空事务在本地完成
  commit/abort，不再发送会被拒绝为 `INVALID_TXN_STATE` 的 `EndTxn`。
- `9410fb8`：admin 配置修改测试轮询 `describe_configs` 等待 KRaft 4.2 配置
  传播，消除读后写竞态。
- `6f7499d`：记录 0.11.0 审查状态、验证结果与遗留项。

### 逐项状态

| ID | 状态 | 说明 |
|---|---|---|
| D-01 | Fixed (0.10) | 有界 accumulator/背压、per-broker 多分区合批、真实压缩、per-broker in-flight、数据面异步 I/O；控制面 RPC 仍在 actor 内联但均受 deadline 约束（遗留项见下） |
| D-02 | Fixed (0.11) | 0.10 主体 + tombstone `Option<Bytes>`、多 batch FetchResponse 全量解码/交付、topic 删除重建后的 OffsetFetch/fetch session/OffsetCommit/producer 重试恢复（9 项故障注入测试） |
| D-03 | Fixed (0.11) | 标准 subscription v2 + versioned assignment（Kafka 4.4 golden、Java 混组双向 leader 实跑）；`Sticky` 基于标准 `owned_partitions`；`CooperativeSticky` 移除、KIP-429 未实现（文档明确）；异构订阅按 topic 订阅者集合分配；sticky 冲突按 generation 优先。**残留**：跨实现粘性 best-effort（Java eager StickyAssignor 用私有 user_data）；`Range`/`RoundRobin` 与 Java 互操作仅由同一线格式推断，未单独实跑 |
| D-04 | Fixed (0.10) | 变更操作不重放、NOT_CONTROLLER 仅全量时重试、offsets/组/配置错误逐项透传、不再伪造 topic |
| D-05 | Fixed (0.11) | `ErrorLayer`/结构化 `Io`/`TlsError`/`Protocol`/`ErrorSource`/`broker_code`、中央 retryable/terminal/corruption 策略并迁移全部调用点；TLS 下 TCP 失败与握手失败分层；SCRAM 保留 `SaslError`。**残留**：GSSAPI/无凭据 SASL 探测错误仍以 `AuthenticationFailed` 字符串呈现，保留原始 `KerberosError`/source 尚未完成 |
| D-06 | Fixed (0.11) | `cluster::coordinator` 统一三套查找（consumer/admin/transaction/EOS group），全部 DNS 经 `cluster::address` 异步解析；DNS 失败可重试且保留 source；bootstrap 支持 `[::1]:port`。**残留**：producer/consumer 事件循环的控制面 RPC 仍内联（受 deadline 约束）；DNS 仅取首个解析地址；`send_offsets_to_transaction` 的 group 查找采用 transaction 重试策略（已文档化） |
| D-07 | Fixed (0.11) | `Client::close(self)`；`producer*`/`consumer*` 返回 `Result` 且构造前 `validate()`；`OffsetHandle`/`GroupHandle` 返回 `Result`；`NewTopic` 有 replica_assignments 自动 `-1/-1`；`max_wait=0` 等合法配置不再误拒 |
| P-04 | Fixed (0.10) | Option 字段级/Message 封套、tagged Option/默认值/解码、非 Option `encoded_as_bytes`、codegen nullable struct、golden 校验；0.11 进一步严格化 derive 属性解析 |
| P-05 | Fixed (0.10) | RecordBatch 真正压缩（gzip/snappy xerial/lz4/zstd）、xerial 编解码、CRC/长度/计数/attributes 一致性、Kafka 4.4 双向互操作验证 |
| Q-01 | Fixed (0.11) | producer/consumer/connection/admin/gss/crypto 均已拆分（admin 单文件 ≤786 行；connection 单文件 ≤507 行）；`krb5-gss/src/kerberos/asn1.rs`（约 1400 行）不在原 Q-01 清单内，可作为后续可选拆分 |
| Q-02 | Fixed (0.11) | 删除 cluster/SCRAM/derive/codegen 等死代码与无用参数；保留生成 crate `#![allow(unused)]`、测试 helper 与静态 invariant expect 并说明 |
| Q-03 | 部分修复 | offsets/commit/描述/metadata/KDC/derive `.ok()` 等吞错已修复；保留 reactor `let _ = tx.send`（接收端可能已取消）与 GSSAPI/SASL 探测错误压平（见 D-05 残留） |
| Q-04 | Fixed (0.11) | connection/cluster/transport/sasl/wire 与 protocol-core 非测试 panic 面收敛为 0（`decode_unsigned_varint` 兼容 API 保留显式 panic 并文档+测试）；derive 的 `expect` 均为编译期静态 invariant；`VersionRange::parse` 非法输入安全回退、新增 `try_parse` |
| Q-05 | Fixed (0.10) | README 版本/示例更新；`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace` 通过并纳入 CI；CI lint/unit/MSRV 改为 workspace；0.11 保持全绿并补充测试矩阵说明 |
| Q-06 | Fixed (0.11) | `src/**`、protocol crates、tests、examples 注释/文档统一英文；生成 `version_map.rs` 注释与模板同步；仅历史审查文档保留中文 |
| Q-07 | Fixed (0.11) | Java 混组双向 leader（2 场景）、9 项故障注入（断连/半包/慢 broker/重连 single-flight/元数据与 topic 重建恢复）、tombstone/read_committed/事务、connection/broker 单测；CI single-node 新增 `admin`/`producer_api`/`transactions`/`consumer_api`/`fault_injection`，并在 3.9–4.4 矩阵中运行 Java 互操作专用 job；`run-all-tests.sh` 启动单节点栈跑 `fault_injection` 与 opt-in `java_interop`。**残留**：ACL 拒绝路径需带非 superuser principal 的 ACL 集群；真实多 broker leader 迁移、3-broker 下 Java 混组实跑未做 |

### 发布前复审与验证

- 发布前两路独立只读复审（消费者/生产者/协议语义；基础设施/错误模型/API/发布文档）发现并修复：
  - TLS/SASL_SSL 下 TCP 建连失败被误判为 terminal `TlsError`（修复：分阶段 TCP/TLS 错误映射）；
  - `FetchResponse` 多 batch 记录静默截断、`RecordBatch::decode_all` 无调用方（修复：`Option<Vec<RecordBatch>>` + derive `Option<Vec<T>>` + fetcher 逐 batch 处理，非法尾随/截断报错）；
  - 心跳 `NOT_COORDINATOR`/`COORDINATOR_*` 与传输失败被静默忽略、Join/Sync 瞬时错误清空 member_id/previous_assignment 导致 ghost member/sticky 丢失（修复：协调者失效/重新发现 + 成员状态保留策略 + `CoordinatorChanged` 同步）；
  - 异构订阅分配忽略成员 `topics`、sticky 冲突忽略 generation（修复：`consumer::assignor` 按订阅者集合分配、generation 优先）；
  - derive 非法版本范围/default 静默回退（修复：编译错误）；
  - producer `PartitionNotFound`/`TopicNotFound` 重试不刷新 metadata（重建窗口可能卡到 delivery timeout）、`retries=0` 多一次重试（修复：重试前有界 refresh/重解析、`retries` 不含首次尝试）；
  - stale topic-id 遗留：OffsetFetch 解析失败退化为 Protocol 错误、`UNKNOWN_TOPIC_OR_PARTITION` 无条件重置 session/绕过 debounce、OffsetCommit 不刷新旧 topic id（修复：保码优先+退避、分级 stale 判定+不可解析有界、commit 重建重试）；
  - coordinator 事务策略重试 terminal 错误、DNS 失败分类为 terminal、port 0 接受（修复：terminal 过滤、`AddrNotAvailable` 规范化、port 0 拒绝）；
  - README 示例缺 import/`{error}` 不可编译、测试矩阵与脚本/CI 不一致、publish.sh 缺 `krb5-gss` 与硬编码版本、`tests/multi_topic.rs` 固定名称跨运行累积、Java fixture 提交失败仅 WARN（均已修）。
- 最终验证（`5be7c5b` 代码状态）：
  - `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo clippy -p kafka_client --all-targets --features integration_tests -- -D warnings`、`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace` 全部通过。
  - `cargo test --workspace`：kafka_client **439**、krb5-gss **127**、protocol-core **46**、protocol **32**（+ 集成测试 2+2+3）、derive **13**、codegen **9**，全部通过（0 failed）。
  - 本地 Kafka 4.4 KRaft 单 broker（PLAINTEXT，127.0.0.1:9092）集成回归 **18 个目标、71 项全部通过**：produce_consume(4)、produce_with_keys(1)、producer_acks(4)、large_batch(1)、multi_topic(1)、producer_accumulator(11)、consumer_semantics(5)、admin(11)、producer_api(6)、transactions(3)、consumer_api(3)、offset_commit(1)、offset_reset(1)、consumer_group(3)、consumer_seek(1)、cluster(4)、fault_injection(9)、java_interop(2，`KAFKA_INTEROP_JAVA=1` 实跑 Java 混组)。
  - 未在本轮本地复跑：SASL/TLS/ACL/Kerberos 相关目标（需对应 compose 栈；CI 保留 job）；`tests/tls.rs` 未在 TLS broker 上回归，仅以 Builder/transport 单测覆盖 TLS 错误分层与握手失败。
- 发布稳定化后的最终 CI（run `50274004843`）全量通过；legacy ZooKeeper 矩阵、
  Kafka 3.9–4.4 矩阵与事务/offset 回归均通过，随后打最终 `v0.11.0` tag。

### 已知遗留（0.11 之后）

- D-06：producer/consumer 控制面 RPC 移出 actor 事件循环（spawn + completion）。
- D-03：KIP-429 cooperative rebalance；混合组中 Java eager `StickyAssignor` 的 `user_data` 兼容以保留跨实现粘性；`Range`/`RoundRobin` Java 互操作实跑覆盖。
- D-05/Q-03：GSSAPI 与无凭据 SASL 探测错误保留 `KerberosError`/source，不再统一压成 `AuthenticationFailed`。
- Q-07：ACL 拒绝路径（非 superuser principal）、真实多 broker leader 迁移、3-broker 下 `java_interop` 实跑。
- 协议：`ShareFetchResponse.records` 仍为单 batch、`FetchSnapshotResponse.unaligned_records` 单 batch；`kafka-client-protocol-core::decode_unsigned_varint` 兼容 API 保留 panic；`VersionRange::parse` 非法输入回退 `All`（`try_parse` 可用）；`Record::decode` 单响应多 batch 已支持，但 `FetchSnapshot` 多 batch 未评估。
- 工程：`krb5-gss/src/kerberos/asn1.rs`（约 1400 行）可选拆分；`ClusterClient` 无 mock 使部分 fetcher/retry 路径以集成测试覆盖；DNS 只取首个解析地址；wire codec 负长度/超长帧按 terminal `Io(InvalidData)` 处理（未纳入 reconnect-retry-once）。
