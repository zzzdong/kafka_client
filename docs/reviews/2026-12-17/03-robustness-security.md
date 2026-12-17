# 健壮性与安全

> **状态（2026-12-17，0.9.0 `70d544f`）**：R-01/R-02/R-04/R-05/R-09 与
> P-01/P-02/P-03 在 0.8.1 修复；R-01 的 ASN.1 残留、R-03 的 SND_SEQ、
> R-06、R-07、R-08 mTLS 严格校验、R-10 的 `-PLUS` channel binding 在 0.9.0 完成。
> R-10 的 `-PLUS` 需对端 broker 支持（Kafka 4.4 的 SCRAM 实现仅支持非 `-PLUS`）。
> 详见 [README.md](README.md#090-修复记录commit-70d544f)。
>
> **2026-12-18，0.10.0 `5470da1`**：P-04（Option/tagged/encoded_as_bytes 编解码对称）
> 与 P-05（RecordBatch 压缩/xerial Snappy）已修复并以 Kafka 4.4 golden 验证。
> 详见 [README.md](README.md#0100-架构改造记录commit-5470da1)。
>
> **2026-12-18，0.11.0 `5be7c5b`**：Q-04 非测试 panic 面在 connection/cluster/
> transport/sasl/wire 与 protocol-core 收敛（`decode_unsigned_varint` 兼容 API
> 保留显式 panic 并文档+测试）；`FetchResponse` 多 batch 解码拒绝尾随/截断；
> derive 非法属性/默认值改为编译错误；TLS 下 TCP 失败与握手失败分层。
> R-10 的完全 SASLprep 与真实 broker `-PLUS` 互操作仍为遗留。
> 详见 [README.md](README.md#0110-架构改造记录commit-5be7c5b)。

## R-01 协议解码多处无边界检查，可 panic

**严重级别**：P1　**置信度**：已确认

以下路径均可被 broker/中间人构造的畸形帧触发：

1. [header.rs:28](../../../kafka-client-protocol-core/src/header.rs#L28)
   只检查剩余 6 字节，却读取 `api_key(2) + api_version(2) + correlation(4)`；
   6–7 字节时 `get_i32` panic。
2. derive 对标量字段直接 `buf.get_i16()` 等，无 `remaining()` 检查：
   [decode.rs:304](../../../kafka-client-protocol-derive/src/decode.rs#L304)。
3. `decode_unsigned_varint` 无空 buffer 检查、无字节数上限：
   [codec.rs:22](../../../kafka-client-protocol-core/src/codec.rs#L22)，
   空 buffer panic，超长 varint 在 debug 下移位溢出。
4. ASN.1 `read_len` 接受任意 nbytes（最大 127），`1 + l + len` 无
   `checked_add`：[asn1.rs:77](../../../krb5-gss/src/kerberos/asn1.rs#L77)。

**修复**：所有 decode 返回 `Result`；统一长度检查；为 varint 设 5 字节
上限；ASN.1 使用 `checked_add` 并限制 nbytes ≤ 4。

## R-02 record batch 解压炸弹与容量 OOM

**严重级别**：P1　**置信度**：已确认

- 解压路径（gzip/snappy/lz4/zstd）无输出大小上限：
  [record_batch.rs:713](../../../kafka-client-protocol-core/src/record_batch.rs#L713)；
  snappy 的 `decompress_len` 由对端控制，gzip/zstd 无界。
- 解压后才校验 CRC（[:323](../../../kafka-client-protocol-core/src/record_batch.rs#L323)），
  恶意数据可以先消耗内存再被拒绝。
- 压缩分支不校验 `records_count`（未压缩分支在 :312 才校验），
  随后 `Vec::with_capacity(records_count)`（[:318](../../../kafka-client-protocol-core/src/record_batch.rs#L318)）
  可被构造成数十 GB 分配，触发 OOM abort。

**修复**：解压前后设上限（如 frame 上限的若干倍）；先验 CRC 再解压；
`with_capacity` 用 `min(count, remaining/最小记录尺寸)`。

## R-03 GSS_WRAP 的 EC 可越界切片，且非常量时间

**严重级别**：P1　**置信度**：已确认

`EC` 由对端 token 控制；代码用 `&computed_hmac[..ec]` 截取，`ec` 大于
MAC 长度时 panic（[:239](../../../krb5-gss/src/gss.rs#L239)）。比较只覆盖
`ec` 字节（`ec=1` 时伪造通过概率 2⁻⁸），且是普通 `!=`。

**修复**：强制 `ec == mac_len`，使用 `subtle::ConstantTimeEq`；同时校验
SND_SEQ 防重放。

## R-04 keytab 多 enctype 时按错误长度解密可 panic

**严重级别**：P1　**置信度**：部分确认（触发依赖 keytab 内容）

AS-REP 解密时按 principal/realm 选 keytab 条目，但未按 `enc_etype`
过滤（[client.rs:280](../../../krb5-gss/src/kerberos/client.rs#L280)），
而 `dk_aes_aes` 对密钥长度用
`expect("AES-256 key")`（[crypto.rs:496](../../../krb5-gss/src/kerberos/crypto.rs#L496)、
[:517](../../../krb5-gss/src/kerberos/crypto.rs#L517)）。多 enctype keytab
中若先命中 AES128 条目而 KDC 选 AES256，密钥长度校验直接 panic。

**修复**：按 etype 过滤候选条目并校验 `key.len() == etype.key_len()`，
失败返回 `KerberosError`。

## R-05 KDC 连接与读写无超时

**严重级别**：P1　**置信度**：已确认

`TokioKdcTransport::exchange` 的 `connect` / `read_exact` 均无 timeout
（[transport.rs:81](../../../krb5-gss/src/kerberos/transport.rs#L81)），
且握手路径没有把它包进 `request_timeout`。故障/恶意 KDC 可无限挂起
连接建立。

**修复**：为 connect + 每次读写加可配置超时（默认 10s 级）。

## R-06 SASL PLAIN 允许明文传输

**严重级别**：P1（安全）　**置信度**：已确认

`with_sasl` / `with_sasl_plaintext` 直接设置 `SaslPlaintext`，
握手不检查 `uses_tls()`；`NetworkStream::is_secure()` 在业务代码中没有
调用点。口令可被被动嗅探后复用。

- 证据：[lib.rs:413](../../../src/lib.rs#L413)、
  [lib.rs:440](../../../src/lib.rs#L440)、
  [connection/mod.rs:702](../../../src/connection/mod.rs#L702)
- 修复：PLAIN 非 TLS 时默认拒绝，或要求显式 `allow_plaintext_sasl` 并
  `warn!`。

## R-07 凭据/密钥 Debug 泄漏，缺少 zeroize

**严重级别**：P1　**置信度**：已确认

- `SaslCredentials` 派生 `Debug`，包含 `password`：
  [sasl/mod.rs:19](../../../src/sasl/mod.rs#L19)。
- `KeytabEntry` 的 `key: Vec<u8>` 参与 Debug：
  [keytab.rs:6](../../../krb5-gss/src/kerberos/keytab.rs#L6)。
- `EncryptionKey` / `EncKdcRepPart` 的 Debug 打印会话密钥：
  [asn1.rs:191](../../../krb5-gss/src/kerberos/asn1.rs#L191)。
- 全库无 `zeroize`，SCRAM 口令以 `String` 常驻。

**修复**：手写脱敏 `Debug`；引入 `zeroize`/`secrecy`；限制凭据生命周期。

## R-08 TLS 忽略 native certs 错误；mTLS 半配置静默降级

**严重级别**：P1　**置信度**：已确认

`rustls_native_certs::load_native_certs()` 的 `errors` 被丢弃
（[tls.rs:79](../../../src/transport/tls.rs#L79)），根证书为空只表现为
后续 `UnknownIssuer`，难以诊断。仅配置 client cert 或 key 之一时，
代码走 `with_no_client_auth()` 静默降级
（[tls.rs:99](../../../src/transport/tls.rs#L99)）。

证书/主机名验证本身开启，未发现绕过路径。

**修复**：`errors` 非空时 `warn`/返回错误；mTLS 配置不完整直接报错。

## R-09 Kerberos 未校验 AS-REP/TGS-REP nonce 与 sname

**严重级别**：P1　**置信度**：已确认（影响面需按威胁模型评估）

`client.rs` 只生成 nonce（[:192](../../../krb5-gss/src/kerberos/client.rs#L192)、
[:324](../../../krb5-gss/src/kerberos/client.rs#L324)），响应侧未比对；
TGS-REP 也未校验服务 principal 与请求一致。RFC 4120 §3.1.5 要求 nonce
匹配，用于重放防护。

**修复**：比对 `enc_part.nonce`；校验 TGS-REP `sname`。

## R-10 SCRAM 迭代次数无上限，无 channel binding

**严重级别**：P1　**置信度**：已确认

只检查 `iterations >= 4096`，无上限；salt 长度也无上限
（[scram.rs:264](../../../src/sasl/scram.rs#L264)）。恶意 broker 可强制
海量 PBKDF2（CPU DoS）。`c=biws` 表示不支持 channel binding
（[:309](../../../src/sasl/scram.rs#L309)），且 SASLprep 仅做简单转义。

**修复**：迭代上限（如 1e6）、salt 上限；按需支持 `-PLUS` 机制。

## P-01 derive 的 tagged field 编码生成坏帧

**严重级别**：P1（潜伏；自定义消息会踩）　**置信度**：已确认

生成的 tagged 编码先写 tag，再预留 5 字节占位，随后写数据；长度写的是
`data_len + 1`（compact bytes 风格，Kafka tagged field 是原始长度），
且只回填 `varint_len(data_len)` 字节，剩余占位零字节留在数据前。

- 证据：[encode.rs:64](../../../kafka-client-protocol-derive/src/encode.rs#L64)
- 现状：内置消息的 tagged 字段恰好全为默认值，暂未触发；下游用
  `#[derive(KafkaMessage)]` 定义带 tag 的消息会生成非法帧。
- 修复：用 `varint_len(data_len)` 长度的占位，写入原始长度，编码后
  裁剪占位。

## P-02 `default = ...` 属性整体失效

**严重级别**：P1　**置信度**：已确认

生成器输出未加引号的字面量（`default = -1`、`default = None`），
derive 却按 `syn::LitStr` 解析并把整个属性解析包在 `.ok()` 中：
[generator.rs:148](../../../kafka-client-protocol-codegen/src/generator.rs#L148)、
[field.rs:335](../../../kafka-client-protocol-derive/src/field.rs#L335)。
结果：除 `default = ""` 外全部丢失，降级解码时 `-1` 变成 `0`
（如 fetch 的 `preferred_read_replica`、DescribeConfigs 的
`config_source`）。

**修复**：统一字面量类型（带引号或类型标记），去掉 `.ok()`，
对未知属性报编译错误。

## P-03 旧版可空 String/Bytes 误按 i32 判定

**严重级别**：P1（旧 broker）　**置信度**：已确认

非 flexible 可空字段统一 peek 4 字节并比较 `-1`
（[decode.rs:246](../../../kafka-client-protocol-derive/src/decode.rs#L246)），
但 legacy `NULLABLE_STRING`/`NULLABLE_BYTES` 是 i16 长度。null 会被解成
`Some("")`；若后随 2 字节恰为 `FF FF`，会误消费 4 字节导致整体错位。
DescribeConfigs v1–3 等旧版本受影响。

**修复**：按字段底层类型选择 i16/i32 探空；补旧版本 golden 测试。

## P-04 `Option<T>` 的 size/decode 编解码不对称

**严重级别**：P2（潜伏）　**置信度**：部分确认

`impl Message for Option<T>` 的 `Some` 编码不写长度前缀，但 `size()` 多算
4 字节、`decode()` 先读一个 i32 再解 T（[message_impls.rs:298](../../../kafka-client-protocol-core/src/message_impls.rs#L298)）。
当前框架用实际 `buf.len()` 计算帧长，故未爆发；用于 `Option<struct>`
字段或自定义消息时会出现错位。

## P-05 `with_compression` 无编码实现；Snappy framing 疑不兼容

**严重级别**：P2　**置信度**：部分确认

`RecordBatch::with_compression` 只改 attributes，编码端没有压缩逻辑
（[record_batch.rs:180](../../../kafka-client-protocol-core/src/record_batch.rs#L180)、
[:196](../../../kafka-client-protocol-core/src/record_batch.rs#L196)），
声明压缩会生成非法 batch。消费端 Snappy 使用 `snap::raw`，而 Kafka
惯用 xerial framing（需抓包/构造用例确认）。
