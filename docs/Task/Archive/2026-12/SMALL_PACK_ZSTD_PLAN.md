# 小文件 zstd 聚合上传方案

**状态**: ✅ 已完成 (完成时间: 2026-12-24)
> 对应 fullauto 状态：.omc/fullauto/small-pack-zstd/state.json

## 任务目标

在不破坏协议主版本（`PROTOCOL_MAJOR = 1`）的前提下，为小文件上传增加批量打包 + zstd 压缩传输通道：通过握手能力位 `CAP_ZSTD_SMALL`（`1 << 1`）协商，双方均支持时客户端把一批小文件内容打包成单帧压缩流一次发送，服务端解包后复用现有 ingest 校验与提交流程。旧客户端或旧服务端不具备该能力位时自动回退到逐文件上传，行为与现在完全一致。

## 问题分析

当前每个小文件（哪怕只有几百字节）都要单独走一遍：创建暂存 `.part`、发送一个 `UploadChunk` 帧（4 字节帧头 + Protobuf 信封 + `transfer_id` 字符串）、加入 pending、参与一次 `FinishUploads` 收尾。对 1500 个 16 KiB 文件，上一轮优化后仍需 3.98 秒，其中相当一部分是每文件固定开销（帧数、SQLite 行、`sync_all`、`rename`）。内容本身（文本、配置、源码、JSON）通常可压缩 50%–90%，但当前链路不做任何压缩。

后续项 FastCDC 与 QUIC 未纳入本任务：`fastcdc` 依赖本机未缓存且需要新增差分映射协议语义，QUIC 需要替换整个传输层，两者都应独立评估与实施。

## 子任务列表

- [x] S1：协议扩展——新增 `SmallPackUpload` 消息与能力位协商（仅新增 tag，旧版本可解码）
- [x] S2：客户端——按能力位决定是否打包，生成打包帧并替换对应小文件的逐个上传
- [x] S3：服务端——解包、解压上限保护、写入各 transfer 暂存并登记区间，接入现有收尾流程
- [x] S4：测试——能力位协商、打包往返、压缩炸弹与超限拒绝、旧客户端兼容回归
- [x] S5：基准对比、文档同步、全量门禁、归档

## 每个子任务的改动内容

### S1 协议（`crates/proto/src/messages.rs`、`crates/proto/src/lib.rs`）

- `ClientPayload` 新增 `tag = "8"` 的 `SmallPackUpload(SmallPackUpload)`。
- `SmallPackUpload { codec: String /* 固定 "zstd" */, uncompressed_size: u64, payload: bytes, entries: Vec<SmallPackEntry> }`，`SmallPackEntry { transfer_id, path, size, mtime_ns, content_hash, offset }`。
- 服务端 `Welcome.capabilities` 回传 `CAP_ZSTD_SMALL`；客户端 `Hello.capabilities` 声明 `CAP_ZSTD_SMALL`。`PROTOCOL_MINOR` 从 0 升到 1（次版本号仅作信息标识，兼容性由能力位保证）。
- 兼容性完全由能力位保证：旧服务端的 `Welcome.capabilities` 为 0，客户端在握手阶段即可得知，不会发送打包帧，因此不存在“发送后才被拒”的回退路径。

### S2 客户端（`crates/client-engine/src/lib.rs`）

- `Session` 记录 `server_caps: u64`（来自 `Welcome.capabilities`）。
- 每条连接在 `upload_group` 内把本组中 `0 < size <= SMALL_PACK_MAX_FILE (256 KiB)` 且缺失区间为整文件的项放入缓冲；累计未压缩字节数达到 `SMALL_PACK_TARGET_BYTES (2 MiB)` 即发送一个包，组遍历结束时发送余下的包。压缩级别为 zstd level 1。
- 包通过主会话连接作为数据帧发送 `SmallPackUpload`，其 `transfer_id` 并入本批唯一的 `FinishUploads`，结果由同一 `UploadsFinished` 返回（与逐文件一致）。
- 打包帧不单独 `FinishUploads`：服务端上传流收到第一个 `FinishUploads` 即结束，提前收尾会让后续块帧无处可写。
- 打包项失败时不做包内重试，与逐文件上传一样由现有失败表与 outbox 机制在下一轮重试。

### S3 服务端（`crates/server/src/engine.rs`）

- `recv_upload_stream` 增加对 `SmallPackUpload` 的处理：校验 `codec == "zstd"`、`uncompressed_size <= SMALL_PACK_MAX_UNCOMPRESSED (32 MiB)`、各 entry 的 `offset + packed_size` 不越界且互不重叠、每个 `transfer_id` 已在本连接注册且 `expected_size/content_hash/mtime` 与 ingest 会话一致。
- 解压时以 `uncompressed_size` 作为容量上限，超出即拒绝（防压缩炸弹）。
- 解压后按 entry 用 `write_at_pos` 写入各自暂存文件，计算叶哈希，登记到 pending 走现有的批量落库；`transfer_id` 对应文件计入本次 `FinishUploads` 的收尾列表。
- 所有校验在任何写盘之前完成；任一 entry 校验失败则整包拒绝且不写任何字节。

### S4 测试

- 单元测试：打包/解包边界（空包、单文件、多文件、offset 重叠、越界、超限）。
- 集成测试：能力位协商下小文件批量上传并收敛；服务端未声明能力位时客户端不发送打包帧。
- 压缩炸弹：构造声明 `uncompressed_size` 很小但实际解压很大的数据，断言被拒绝且不产生暂存写入。

### S5 验收

- `cargo test --workspace --locked --all-targets` 全绿；`cargo clippy --workspace --all-targets -- -D warnings` 零警告。
- `scripts/smoke_server_e2e.py` 通过。
- 基准对比：用内容各异的小文件对照上一提交（`a322cd1`）的二进制，结果见下方“验证结果”。回环网络上墙钟时间持平，可压缩内容的线上字节下降约 72%。

## 预期效果和验收标准

- 小文件上传帧数与固定开销显著下降，可压缩内容网络字节数下降。
- 不支持能力位的一端行为与改造前完全一致（不发送、不处理打包帧）。
- 任何打包内容仍必须通过 BLAKE3 总哈希校验后才置 `state = 1` 并落盘，安全不变量不变。

## 验证结果

- 门禁：`cargo test --workspace --locked --all-targets` 全绿（含 `network_sync` 14 项）；`cargo clippy --workspace --all-targets -- -D warnings` 零警告；`scripts/smoke_server_e2e.py` 与 `scripts/test_package_server.py`（8 项）通过。
- 集成测试新增 2 项：`small_files_travel_as_one_compressed_pack_and_match_byte_for_byte`（打包往返、字节一致、线上字节远小于原始大小、二次同步零上传）与 `server_without_small_pack_capability_receives_plain_chunks`（服务端能力位为 0 时回退逐块上传，线上字节等于原始大小）。
- 基准（同一台机器，基线 `a322cd1` 与新版本交替各 3 轮，取中位数；小文件内容各不相同）：
  - 1500 × 16 KiB 随机内容：上传 3.226 s → 3.265 s，线上字节 24,576,000 → 24,576,696（不可压缩，+696 字节为 zstd 帧开销）。
  - 3000 × 2 KiB 随机内容：上传 6.326 s → 6.271 s，线上字节基本不变。
  - 1500 × 16 KiB 文本内容：上传 3.329 s → 3.381 s，线上字节 21,294,978 → 6,019,175（-71.7%）。
  - 3000 × 2 KiB 文本内容：上传 6.490 s → 6.456 s，线上字节 5,212,989 → 1,477,149（-71.7%）。
- **结论须如实表述**：本机回环网络上墙钟时间与基线持平（-1% ~ +1.6%，在运行间波动范围内），**没有测得速度提升**。收益是可压缩小文件的线上字节减少约 72%，该收益预期主要体现在带宽受限或按流量计费的链路，但广域网条件下的时间收益**未实测**。不可压缩内容有约 0.003% 的帧开销。若要降低小文件场景的墙钟时间，瓶颈在每文件固定开销（SQLite 行、`sync_all`、`rename`），需另行优化，不属于本任务。

## Decisions Made

- **初版实现被否决并重写**：初版把全部打包项抽离到主会话连接串行发送，同机对照显示四个场景上传全部变慢（+12% ~ +30%），因为丢掉了多流并行度。改为每条连接各自打包后回退消除。
- **压缩级别定为 1**（初版为 3）：降低不可压缩内容上的 CPU 开销，文本内容仍可压缩约 72%。
- **基准脚本的“小文件”场景不能用于评估本功能**：`scripts/bench_sync.py` 生成的 1500 个文件内容完全相同，打包后 24 MB 被压到约 150 KB，严重高估收益。本次对照改用内容各异的独立驱动脚本；同时为 `bench_sync.py` 增加了 `--small-compressible` 选项与 `wire_bytes` 指标，但其默认场景的内容相同问题未在本任务内修改。
- **`ServerRuntime::set_advertised_capabilities`**：新增公开方法以便测试模拟旧服务端，默认值仍为 `CAP_ZSTD_SMALL`，生产行为不变。
- **外部审核未参与**：`coding-bridge` MCP 连接失败（`ConnectError`），`codex` MCP 连接关闭；以本地静态检查、单元/集成测试和门禁替代。

## 风险评估和缓解措施

- 旧服务端遇到新 tag 会断开连接：客户端在首次收到非预期错误后对该会话禁用打包并重连回退；能力位协商保证正常情况下不会发送。
- 压缩炸弹：解压容量上限 32 MiB，且在解压前先校验声明值。
- 半包写入导致暂存损坏：全部校验先于任何写盘；失败 entry 所在的 transfer 走现有失败清理路径。
- 多流辅助连接：每条连接只打包本组文件并沿用本连接的 `PrepareUploads` 注册，打包项的归属校验与逐块上传完全一致，不引入跨连接注册。

## 实施顺序和依赖关系

S1 → S3 → S2 → S4 → S5。S2 依赖 S1 的能力位与消息定义，S3 必须先于 S2 落地以便集成测试有真实服务端。
