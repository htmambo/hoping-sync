# 同步性能与速度第三轮优化实施方案（剩余项）

状态：**已完成**（T0–T13，完成日期：2026-12-29）。实施与验收结果以第 9 节为准。

修订日期：2026-12-29。创建日期：2026-12-28。

代码基线：当前工作树（含 `fa4a5bc` 之后的「同步吞吐与增量调度」实现，见 [SYNC_THROUGHPUT_PLAN](SYNC_THROUGHPUT_PLAN.md)）。该轮已交付：长轮询响应缓存与积压直接续批、watcher 路径增量扫描、服务端批量查询与共享上传会话、单大文件跨流上传、辅助连接复用、小文件 zstd 聚合下载、同内容本地复用、目标叶清单增量下载、`RangeManifest` 追加日志、独立下载刷盘队列。

协议基线：`PROTOCOL_MAJOR = 1`、`PROTOCOL_MINOR = 1`，能力位为 `CAP_ZSTD_SMALL (1<<1)`、`CAP_RANGE_DOWNLOAD (1<<4)`、`CAP_ZSTD_SMALL_DOWNLOAD (1<<5)`、`CAP_DOWNLOAD_BLOCKS (1<<6)`、`CAP_PARALLEL_UPLOAD (1<<7)`，交集为 `SYNC_CAPABILITIES`。

**2026-12-29 验收修订（以此处为准）**：实测 1.1 旧客户端逐页落地，同路径早期版本已不在磁盘上时会无限重试。先用现有次版本协商区分行为（1.2 代表可合并分页，主版本、字段、能力位和哈希不变），1.0/1.1 只在分页边界存在后续覆盖时回退快照；不得删改中间事件。再验证两种混跑方向、长轮询中断、watcher 待恢复日志、长路径响应预算和暂存文件替换。最后重跑全量测试、静态检查、构建、打包、E2E 和基准并更新索引。风险：旧版单次命令不会在同一进程接着跑快照，验证其常驻同步可收敛；不将回环测量外推至真实 NAS。

**T9 并发验收补充**：50 万条 changes 与 50 万条 processed_ops 同时到期，运行真实服务端清理并通过 TLS 提交 1 KiB 文件。首轮三次均被阻塞到清理结束（1.27–1.38 s）。仅释放 std Mutex 并不保证前台任务能获取锁；将连续批次间的短暂让行放在 writer 和 Space 锁之外，复测提交延迟与清理总耗时，确认清理期间仍能多次提交、游标和新记录完整。

关联历史记录：

- [同步吞吐与增量调度实施计划](SYNC_THROUGHPUT_PLAN.md)
- [服务端同步性能第二轮优化与传输内核加固](SERVER_SYNC_PERF_V2_PLAN.md)
- [小文件下载抗断流、流水线预取与全局限速方案](DOWNLOAD_DERP_RESILIENCE_PLAN.md)
- [hoping-sync 下一阶段演进方案](../../SYNC_NEXT_PHASE_PLAN.md)

---

## 1. 背景、目标场景与当前瓶颈结论

以下结论均按当前工作树复核，已完成的优化不列入本期任务：

1. **帧编码与内存放大**
   - `UploadChunk.data`、`DownloadChunk.data`、`SmallPackUpload.payload` 仍为 `Vec<u8>`（`crates/proto/src/messages.rs:307,319,391,431`），发送侧读文件后再编码进 `encoded` 缓冲，接收侧解码产生新 `Vec`，每 1 MiB 块存在额外拷贝。
   - `FramedStream::send` 调用 `write_frame` 先写 4 字节头再写 body（`crates/net/src/lib.rs:56`、`crates/proto/src/frame.rs`）。tokio-rustls 每次 `poll_write` 立即把密文写入 TCP，4 字节头会成为独立的 TLS record 和小包；`send_no_flush` 在无缓冲 `TlsStream` 上没有真正的合并效果。
2. **大文件范围下载**
   - `recv_range_from_server` 每次 `DownloadFilesRequest` 只携带 1 个 32 MiB 区间（`crates/client-engine/src/lib.rs:2139`），收完才请求下一段，每段多一个 RTT 空窗。
   - `write_range_at` 仍使用共享游标 `seek + write` 并加锁（`lib.rs` `StageShared`），可改为位置写。
   - 客户端收范围时同时计算整段 BLAKE3 与逐叶哈希；叶缓冲按 `split_off` 赋回，容量无法复用。
3. **服务端下载与阻塞 IO**
   - `handle_download_files` 仍在 async 任务内串行打开文件，并按块调用 `runtime.disk` 往返 `spawn_blocking`（`crates/server/src/engine.rs:1685`）；预检 `checked_join` 与发送前重复执行。
4. **服务端 SQLite 与锁**
   - `entries_at_many`、`query_processed_results` 仍用动态 `IN (?,?,...)` 拼接（`crates/core/src/store.rs:1921`、`1970`），无法命中语句缓存。
   - 空 `ops` 拉取仍走完整 `handle_client_batch_sync`，获取 `space_lock` 与全局 writer `Mutex`。
   - 增量跨度 `span > MAX_INCREMENTAL_SPAN (50_000)` 直接强制全量快照（`engine.rs:46`、`1639`）；`changes_since` 单次最多拉 50,001 条，存在单帧超过 4 MiB 的风险。
   - `PrepareUploads` 全程持有 `space_lock` 做秒传复制和差量预填（`engine.rs:1084`）。
   - `prune_changes` 每批重算 `MIN(rev)`，`prune_processed_ops` 使用 `IN (SELECT ... LIMIT)` 大事务，`prune_file_blocks` 使用 `NOT IN` 全表扫描（`store.rs:1629`、`1725`、`1757`）。
   - 服务端监听 socket 只设置 `set_nodelay`，没有 TCP keepalive（`engine.rs:692`）。
5. **客户端哈希与缓存**
   - `hash_file` 读缓冲为 256 KiB（`lib.rs:847`），进不了 `ContentHasher` 的 1 MiB 直哈希分支。
   - `leaves_cache` 到 256 条直接 `clear()`，大文件多时会集体重读。
6. **watcher 退避**
   - `RetryScheduler` 的睡眠计算为 `debounce.min(backoff).min(30ms).max(1ms)`（`crates/server/src/watcher.rs:421`），退避未到期时会产生 1ms 忙循环，且单个路径的退避会阻塞其他路径。
7. **桌面空闲写库与停止响应**
   - 空闲轮仍会更新 `tasks.sqlite3`；退出时在持有管理器锁的情况下 `join` 工作线程，UI 状态查询会被卡住。

## 2. 目标与不可破坏的不变量

### 2.1 目标

- 消除大文件范围下载的区间间停等，减少帧编码拷贝与小包。
- 服务端下载、提交和 GC 不长期占用 Tokio worker、`space_lock` 或全局 writer 锁。
- 大跨度增量按字节预算分页，避免强制快照与单帧超限。
- watcher 退避不再忙循环，空闲轮不重复写桌面任务库。

### 2.2 硬不变量

1. **协议与哈希规范不变**：不新增消息 tag、能力位或必填字段；`LEAF_SIZE` 与 `content_hash_from_leaves` 定义不变。`Vec<u8>` 改 `Bytes` 只改变 Rust 类型，wire 字节完全一致，必须用测试逐字节断言。
2. **新旧客户端/服务端混跑兼容**：范围请求只使用现有 `DownloadItem` 字段；`AckItem.server_entry` 与 `ClientBatchResult.filter_json` 的裁剪必须同时满足新旧客户端的读取条件。
3. **掉电与崩溃恢复不变量**：服务端 `state=1` 只在暂存文件刷盘后写入；客户端正式文件落位前的 `file.sync_all()` 保留；游标只随验证完成的提交推进。
4. **游标连续性**：客户端要求 `event.rev == cursor + 1`，服务端分页不得跳号或裁剪中间事件。
5. **不引入回滚后会误删的账本状态**：未成功落盘的下载不得让 `base_entries` 与 `last_server_rev` 单独前进，除非旧版二进制也能正确处理该状态。本期不引入 `pending_downloads` 推进游标方案。
6. **async 取消安全**：不得在 `select!`/`timeout` 中取消正在读半帧的 `framed.recv`。
7. **schema 版本号不变**：新增索引或表一律用 `IF NOT EXISTS`，不修改已有列含义。

## 3. 范围与非目标

### 3.1 本期范围

按新编号执行 T0–T13：T0 基准扩展；T1 帧编码 `Bytes`；T2 范围下载流水线；T3 服务端下载读盘合并；T4 `ClientBatch` 响应瘦身；T5 SQLite 预编译与客户端 PRAGMA；T6 空 `ops` 快路径与增量分页；T7 `PrepareUploads` 锁收窄；T8 路径/过滤 syscall 精简；T9 GC 线性化与 keepalive；T10 哈希缓冲与缓存 LRU；T11 下载重试隔离与范围轮内重连；T12 watcher 退避修复；T13 桌面收尾。

### 3.2 非目标（含已完成项）

1. FastCDC、QUIC、全双工调度仍按 [SYNC_NEXT_PHASE_PLAN](../../SYNC_NEXT_PHASE_PLAN.md) 推进。
2. **已完成，不重复实施**：`RangeManifest` 追加日志、辅助连接复用、按组共享 `PrepareUploads`、单大文件跨流上传、小文件聚合下载、同内容本地复用、目标叶清单、长轮询响应缓存、积压续批、等价 outbox 跳过、`update_local_cache` 增量更新。
3. **独立长轮询控制连接**：当前实现已缓存并消费长轮询响应，主连接仅在被 watcher 中断时丢弃；若后续基准证明握手开销显著，再单独评估。
4. **`pending_downloads` 成功子集落盘**：旧版客户端会把未落盘路径判为本地删除并上传 `remove`，存在回滚数据丢失风险，本期不做。失败文件继续保留在暂存区，下轮幂等重试，游标不前进。
5. **上传流常驻阻塞 worker 与 300ms 定时 flush**：当前整帧写盘已移入单个阻塞任务，128 MiB 上传由 2.26 秒降到 0.30 秒。后续只在断流基准证明必要时增加按字节数的尽力 flush，不引入 async→mpsc→`block_on` 三层结构。
6. **扩大小文件下载窗口**：实测瓶颈在逐文件 `sync_all` 与索引写入，扩大在途窗口前需先取得高 RTT 数据。
7. **取消范围摘要校验**：保留现有范围 BLAKE3 与整文件根哈希双重校验，仅复用叶缓冲减少分配。
8. **桌面引擎轮内取消 token 全面贯通**：改动面大，T13 只修「退出持锁 join 卡 UI」与「空闲轮重复写任务库」两处。

---

## 4. 分阶段任务详细设计

正文行号来自修订前的逐行核查（基线 `fa4a5bc` 与当前工作树混合），实施时一律以函数名与上下文定位为准。每个任务独立编译、独立测试、独立提交。

### 阶段 0：基准扩展与基线采集（T0）

#### T0 基准脚本扩展、延迟注入中继与基线数据

**涉及文件**：`scripts/bench_sync.py`。

**改动设计**：

1. 保持默认行为与 JSON 字段不变。
2. 新增 `--suite {default,extra,all}`、`--json-out PATH`、`--repetitions N`。
3. 新增场景：
   - `tiny_dl_4k`：5000 个 2–8 KiB 随机文件，接收端使用全新目录下载，记录耗时与 `bytes_downloaded`。
   - `ranged_dl_rtt`：256 MiB 单文件，经脚本内嵌 TCP 中继下载，默认 RTT 80ms、限速 100 Mbps。
   - `smallpack_mass_upload`：2 万个 1 KiB 文件首次上传，记录耗时、FD 峰值与 ingest 残留。
   - `longpoll_fanout`：8 个常驻客户端，1 个写入者每秒提交 20 个小文件，其余接收，报告可见延迟 p50/p95。
4. 中继使用单线程 `selectors` 事件循环与按到期时间投递的双向队列，禁止 `recv(); sleep(); send()` 串行化；限速用令牌桶在读取侧施加背压。
5. 证书说明：服务端证书 SAN 固定为 `hoping-sync-server`，客户端以该固定域名做 TLS 校验，中继只需转发 TCP，不涉及证书重签或 IP SAN。

**验收标准**：`--suite default` 输出与历史指标键一致；`--suite all --repetitions 3` 跑通且无残留子进程；基线 JSON 存入临时目录，关键中位数回填第 9 节。

---

### 阶段 1：帧编码、范围下载与服务端读盘（T1–T3，不改线上协议）

#### T1 `Bytes` 零拷贝解码、复用编码缓冲与帧头体单次写入

**涉及文件**：
- `crates/proto/src/messages.rs:291-299`（`UploadChunk`）、`363-371`（`DownloadChunk`）、`401-413`（`SmallPackUpload`）
- `crates/proto/src/frame.rs:45-76`（`write_frame` / `write_frame_no_flush`，可选对齐）
- `crates/net/src/lib.rs:25-85`（`FramedStream`）
- 构造与消费点：`crates/client-engine/src/lib.rs`（`upload_group` 的 `UploadChunk` 构造约 `1558`、`send_small_pack` 的 `SmallPackUpload` 构造约 `1672`、范围/小文件接收的 `c.data` 使用点）、`crates/server/src/engine.rs`（`recv_upload_stream` 的 `chunk.data` / SmallPack `payload` 使用点 `1348-1400`、`handle_download_files` 的 `DownloadChunk` 构造 `1870`）

**改动设计**：

1. `messages.rs` 三处字段改为：
   ```rust
   #[prost(bytes = "bytes", tag = "3")]
   pub data: bytes::Bytes,   // SmallPackUpload 字段名为 payload
   ```
   线上 protobuf 编码格式完全不变（长度定长 wire type 2），解码端 prost 用 `Bytes::split_to` 切片引用输入 `Bytes` 缓冲，**零数据拷贝、零新堆分配**。
2. `FramedStream<S>` 增加字段 `write_buf: Vec<u8>`（`new` / `with_max_frame` 初始化 `Vec::with_capacity(64 * 1024)`，避免一上来为每条控制流分配大内存；容量在首次大块后自然增长并跨帧复用）：
   - 新增私有方法 `encode_into_buf(&mut self, message: &impl Message) -> io::Result<&[u8]>` 或直接在 `send`/`send_no_flush` 内联：
     ```rust
     self.write_buf.clear();
     self.write_buf.extend_from_slice(&[0u8; 4]);
     self.message.encode(&mut self.write_buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
     let body_len = self.write_buf.len() - 4;
     if body_len > self.max_frame || body_len > u32::MAX as usize { return Err(...); }
     self.write_buf[..4].copy_from_slice(&(body_len as u32).to_be_bytes());
     ```
   - 然后**单次** `self.io.write_all(&self.write_buf).await?`。`send` 随后保留 `self.io.flush().await`；`send_no_flush` 不 flush。
   - `send_raw(payload: &[u8])`：在 `write_buf` 里拼 4B 头 + payload 一次 `write_all`（`send_raw` 非热路径，一次 memcpy 可接受；若调用频繁则可用 `io.write_vectored(&mut [IoSlice::new(&hdr), IoSlice::new(payload)])` 循环处理 partial write，优先直接拼 buffer 简单可靠）。
   - `proto::frame` 的 `write_frame`/`write_frame_no_flush` 只在 `net` 内部与 frame 单测用到，保留导出签名不破坏 `lib.rs` re-export；也可将其改为在栈上 `[u8;4]` + `write_vectored`（非关键路径，不强制改）。
3. 发送侧构造点改造：
   - 客户端 `upload_group` 1 MiB 块：把复用读缓冲改成每次读取新分配或分块 Vec 后 `Bytes::from(...)` 移入 `UploadChunk` —— 为省分配且只拷一次，直接用 `Bytes::from(data_vec)`（若原代码用复用 `reusable` buffer `read_exact`，改为 `Bytes::from(reusable_slice.to_vec())` 一次分配一次拷贝即可，编码进 `write_buf` 是必需的第二次拷贝；比原来 `to_vec` + `encode_to_vec` + 两次分配少一次 1 MiB 堆分配）。更优做法：`BytesMut` 或直接读入 `Vec<u8>` 后 `Bytes::from(vec)` 交给 `UploadChunk`，由 `msg.encode(&mut write_buf)` 编码进复用缓冲，读文件到 `Vec` 的一次分配可以通过按块读取的池化或每次 `Vec::with_capacity(count)` 承担，方案初版用 `Bytes::from(data.to_vec())` 保证简单正确。
   - 客户端 `send_small_pack`：`zstd` 压缩输出 `Vec<u8>` 直接 `payload: Bytes::from(compressed)`（零拷贝移动所有权），解压/校验侧 `uncompressed_size` 逻辑不变。
   - 服务端下载 `DownloadChunk`：`data: Bytes::copy_from_slice(&buf[..count])`（`buf` 由 T5 改为跨文件复用，这里一次 memcpy 不可省但编码进 `write_buf` 后不再 `encode_to_vec` 再分配）。
4. 所有读取 `chunk.data` / `c.data` / `payload` 的位置改为 `&c.data`（`Bytes` Deref 到 `[u8]`）或 `.as_ref()`；`content_hash` 等其它字段仍是 `Vec<u8>` 不动。注意 `== local.to_vec()` 之类比较若存在于 data 字段则改为切片比较（`content_hash` 未改类型，不受影响）。

**测试**：
- `crates/proto/src/messages.rs`（或现有 proto 测试模块）新增 `bytes_fields_wire_encoding_matches_vec_u8`：用固定字节构造同样内容，手工按 protobuf tag+len+payload 拼期望字节（或用 prost 编码到 `Vec`），断言 `Bytes` 版本 `encode_to_vec()` 长度与字节与预期逐字节一致；再用 `M::decode(Bytes::from(encoded))` 解码并断言 `.data` 字节正确。
- `crates/net/src/lib.rs` 新增 `framed_stream_handles_fragmented_reads_and_consecutive_sends`：自定义 `AsyncRead` 每次最多返回 3 字节模拟碎包，`send_no_flush` 连发多帧后 `flush` 再 `send` 一帧，接收端全部按序完整收齐。
- 现有 `network_sync.rs` 全量回归覆盖上传/下载/打包。

**验收标准**：wire 格式断言测试通过；全 workspace 测试与 clippy 通过；`bench_sync.py` 大文件上传/下载吞吐不低于基线（回环上预期持平或提升）。

---

#### T2 大文件范围下载：同连接流水线多区间请求、`write_at` 去锁与叶缓冲复用

**涉及文件**：`crates/client-engine/src/lib.rs:1884-1887`（常量/类型）、`2056-2068`（`write_range_at`）、`2094-2203`（`recv_range_from_server`、`download_ranges_on_conn`）、`2427-2487`（范围分组调用点）

**现状问题**：
- 每 32 MiB 区间一次请求一次收，区间间纯 RTT 空窗（`recv_range_from_server` 每次 `items: vec![1 个区间]`）。
- `write_range_at` 用共享游标 `seek + write`，每块抢 `seek_lock`（服务端上传早已用 `write_at`，客户端没用）。
- 客户端收范围同时算整段 `blake3::Hasher`（`2113,2132`）和逐叶 `leaf_hash`（`2188`）；`leaf_buf` 用 `split_off` 赋回空容量 Vec，每 MiB 重新分配并 memcpy。

**改动设计**：

1. 常量（`lib.rs` 现有 `DL_RANGE_SIZE` 附近）：
   ```rust
   const RANGE_DL_REQ_BYTES: u64 = 64 * 1024 * 1024;        // 单请求约 2 个 32 MiB 区间
   const RANGE_DL_MAX_INFLIGHT_REQS: usize = 4;             // 单连接最多预发 4 个请求
   const RANGE_DL_INFLIGHT_BYTES: u64 = 256 * 1024 * 1024;  // 常规在途字节预算（256 MiB）
   ```
   - 把给定连接的 `work: &[RangeWork]` 过滤掉 `manifest.contains(w.start, w.end)` 已完成项后，按顺序切成若干请求批次 `Vec<Vec<RangeWork>>`：每批字节和不超过 `RANGE_DL_REQ_BYTES`（至少放 1 个区间，即使首区间本身大于预算）。
2. `download_ranges_on_conn` 改为与小文件流水线相同的「预发窗口 + FIFO 顺序消费」模型（利用服务端同一连接按请求顺序依次执行 `handle_download_files`、每个请求内 `index` 从 0 递增的顺序保证，`engine.rs:1847`）：
   - 本地状态：`in_flight: VecDeque<Vec<RangeWork>>`、`in_flight_bytes: u64`。
   - 内层循环填充窗口：当 `in_flight.len() < RANGE_DL_MAX_INFLIGHT_REQS` 且（`in_flight.len() < 2 || in_flight_bytes + next_bytes <= RANGE_DL_INFLIGHT_BYTES`）时，构造该批 `DownloadFilesRequest` 发出并 `in_flight.push_back`。
   - 消费：每次处理队首请求批的 `req_idx` 位置区间 `w`（若 `manifest.contains(w.start, w.end)` —— 如同进程内其他路径已完成可跳过；正常每区间只属一个组，主要防重入，仍保留判断），调用新函数 `recv_one_item_range_from_server(framed, task, w.start, w.end, expected_index = pos_in_batch as u32, rt, limiter, sink)` 收该区间全部 chunk 并写叶哈希；该请求批所有区间收完后 `in_flight.pop_front()` 继续补窗口。
   - **出错纪律不变**：任何网络/顺序/校验错误直接返回 `Err(String)`，调用方不得复用该 `framed`（`lib.rs:2169-2171` 注释保留）；已完成区间都已写入 manifest 与暂存文件，下轮/轮内重连只补缺项。
3. 新接收函数 `recv_one_item_range_from_server`（替代 `recv_range_from_server`）：
   - 校验 `DownloadFileStart`：`s.index == expected_index`、`s.offset == start`、`s.size == task.size`、`s.content_hash == task.hash.as_slice()`。
   - 循环收块：校验 `c.index == expected_index`、`c.offset == start + received`、`!c.data.is_empty()`、`received + c.data.len() <= len`；`limiter.throttle(...)` 位置保持不变。
   - `DownloadFileEnd`：校验 `end_msg.index == expected_index`，**保留范围 `content_hash` 与客户端整段 BLAKE3 的比对**（范围摘要只增加一次流式哈希，CPU 占比小，先保留双重校验；若 T0 高 RTT 基准证明它是瓶颈，再单独评估移除并记录在 9.3）。
   - `received != len` 报错不变；任何校验错误返回 `Err`，调用方不得复用该连接。
4. 叶缓冲零分配复用（`download_ranges_on_conn` 闭包内）：
   ```rust
   if leaf_buf.is_empty() && data.len() == LEAF_SIZE as usize {
       leaves.push(leaf_hash(data)); // 服务端按 1 MiB 对齐发块时直接零拷贝哈希
   } else {
       leaf_buf.extend_from_slice(data);
       while leaf_buf.len() >= LEAF_SIZE as usize {
           // 直接对完整前缀哈希后 clear，禁止用 split_off 赋空容量 Vec
           leaves.push(leaf_hash(&leaf_buf[..LEAF_SIZE as usize]));
           // 若 leaf_buf 恰好 1 MiB，clear 即可；若未来块更大，剩余部分用 copy_within 前移再 truncate
           let rem = leaf_buf.len() - LEAF_SIZE as usize;
           if rem > 0 { leaf_buf.copy_within(LEAF_SIZE as usize.., 0); }
           leaf_buf.truncate(rem);
       }
   }
   ```
   注意：进入 `if leaf_buf.is_empty()` 快路径前若上一轮有 `rem > 0` 余数，则走 `else` 分支拼接，逻辑严格正确。循环结束 `!leaf_buf.is_empty()` 时哈希尾叶不变。
5. `write_range_at` 改无 seek 位置写：
   - 签名改为 `fn write_range_at(file: &File, offset: u64, mut data: &[u8]) -> Result<(), String>`。
   - Unix：`use std::os::unix::fs::FileExt;` 循环 `file.write_at(data, pos)?` 直到写完并处理 `n == 0`。Windows：`use std::os::windows::fs::FileExt;` 用 `seek_write`（Windows `FileExt::seek_write` 签名是 `(&self, buf, offset)`，注意参数顺序）。抽成内部 `write_all_at(file, offset, data)` 条件编译小函数。
   - `type StageShared = (Arc<File>, Arc<RangeManifest>);`（去掉 `Arc<Mutex<()>>` seek_lock），同步更新 `1886` 类型定义、`2164` 参数解构、`2427` 构造点以及 `ready_big` 附近所有 `b.file` / 解构引用（`grep -n 'StageShared\|b\.1\|b\.2'` 清理编译报错点）。

**测试**：
- 单元测试：叶缓冲聚合逻辑提取为可单测纯函数（如 `push_chunk_leaves(leaf_buf: &mut Vec<u8>, data: &[u8], leaves: &mut Vec<Digest>)`），分别测试「恰好 1 MiB 整批」「3 字节碎块」「1 MiB + 512 KiB 跨块」输入产出的叶哈希序列与 `hash_file_leaves` 完全一致，且连续 100 次输入后 `leaf_buf.capacity() >= LEAF_SIZE` 不被缩容。
- `crates/client-engine/tests/network_sync.rs` 现有测试已覆盖：多范围下载、篡改区间重下（`large_file_downloads_reuse_verified_manifest_ranges_and_redownload_corrupt_ones`）、跨轮断流只补缺失区间（`range_download_resumes_only_missing_ranges_across_rounds_after_connection_drop`）、无 `CAP_RANGE_DOWNLOAD` 回退。全部必须通过。
- 新增集成测试 `pipelined_multi_range_requests_match_indices_and_offsets`：开启一个 TCP 代理检查或在服务端 `handle_download_files` 断言层面无需改服务端 —— 直接用单个 `> 200 MiB`（含 8 个以上区间，验证超过 `RANGE_DL_MAX_INFLIGHT_REQS` 窗口后补发正确）大文件 + 非整 MiB 尾字节（如 `256 MiB + 777`）下载，断言 `bytes_downloaded == file_size` 且文件 BLAKE3 一致。

**验收标准**：多区间流水线测试全绿；`ranged_dl_rtt`（RTT 80ms）release 基准相比基线下载吞吐提升（预期明显消除 RTT 气泡；若带宽限速成为硬顶则吞吐贴近限速值），如实记录实测数。

---

#### T3 服务端下载读取移出 Tokio worker、去重复 `checked_join` 与 buffer 复用

**涉及文件**：`crates/server/src/engine.rs`（`handle_download_files`）。当前下载与 `GetBlocks` 已通过 `runtime.disk` 执行阻塞任务，本任务只做请求级合并，不再引入 `tokio/fs`。

**现状**：`handle_download_files` 对每个文件各调用一次 `runtime.disk` 打开文件，随后每 1 MiB 再调用一次 `runtime.disk` 往返 `spawn_blocking`。128 MiB 文件会产生 128 次线程切换。

**改动设计**：
1. 预检阶段在 `spawn_blocking` 内一次性完成全部 `checked_join`、`metadata`、范围校验与 `mtime` 读取，返回 `Vec<DownloadSource { item, full_path, size, mtime_ns, end }>`；任一文件非法则整批拒绝且不发送任何字节。
2. 发送循环直接使用预检得到的 `full_path`，删除第二次 `checked_join`。
3. 每个文件打开后，在同一阻塞任务内顺序读完该文件全部块并写入有界通道，async 任务只负责把通道中的块编码发送。复用一个 1 MiB 读缓冲，块数据用 `Bytes::copy_from_slice` 交给编码器（依赖 T1）。
4. 保留服务端范围 BLAKE3 与 `DownloadFileEnd` 语义。

**测试**：现有范围下载、越界拒绝、`offset != 0 && length == 0` 拒绝、符号链接拒绝测试必须通过；新增“批内第二个文件不存在时整批拒绝且未发出首文件数据”。

**验收标准**：128 MiB 下载的服务端 `spawn_blocking` 往返由约 128 次降为个位数；回环大文件下载吞吐不低于当前 0.26–0.29 秒基线。

---

### 阶段 2：批次负载、SQLite 与锁粒度（T4–T7）

#### T4 `ClientBatch` 响应负载瘦身（仅裁剪旧客户端不读的冗余字段）

**涉及文件**：`crates/server/src/engine.rs:1755-1769`（`AckItem` 构造）、`1809-1817`（`ClientBatchResult.filter_json` 组装）

**改动设计**（明确不改 `SnapshotPage.filter_json`，理由见 §3.2 第 6 条）：

1. `AckItem.server_entry`：
   - 现状 `server_entry: server_original.map(entry_to_proto)` 总是填，普通提交时与 `entry` 是完全相同的条目，序列化两遍。
   - 改为：
     ```rust
     server_entry: if detail_path != op.path {
         server_original.map(entry_to_proto)
     } else {
         None
     },
     ```
     补充保护：`detail_path == op.path` 时 `current` 与 `server_original` 来自同一个 `entries_map.get(&op.path)`（`engine.rs:1757-1758`），二者本来就是同一个 `&EntryRecord`，因此 `None` 时信息零丢失。
2. 客户端兼容性核对（现状代码已满足，无需改客户端逻辑，写测试锁死）：
   - `lib.rs:3386` 主分支（`committed`/`deleted`/`already_converged`）：只在 `if item.detail_path != item.request_path`（冲突副本）内读取 `item.server_entry`（`lib.rs:3391`）；当 `detail_path == op.path` 时 `request_path` 也等于 `op.path`（`request_path: op.path.clone()`），故 `detail_path == request_path` 不进入该分支。
   - `"pull_server"` 分支（`lib.rs:3425`）：使用 `item.server_entry.as_ref().or(item.entry.as_ref())`，`server_entry = None` 时自动回退 `item.entry`（`detail_path == op.path` 时二者本就相同）。
   - `outcome` String、`detail_path`、`request_path` **保持不变**（避免改枚举和路径默认回退影响旧客户端）。
3. `ClientBatchResult.filter_json`：
   - 在 `handle_client_batch_sync` 末尾构造 `ClientBatchResult` 时（`engine.rs:1809-1818`）：
     - 条件：`let need_fj = need_snapshot || space_now.filter_version != batch.filter_version;`
     - `filter_json: if need_fj { filter_json } else { String::new() }`（`filter_json` 复用上方已查出的 `space_now.filter_json`，不额外查 DB）。
   - 客户端读取点核对：`lib.rs:3361` 只在 `if result.need_snapshot || result.filter_version != session.filter_version` 内把 `result.filter_json` 赋给 `session.filter_json`（赋值前判断了 `need_snapshot` 或版本变化，与服务端发送条件完全一致！）；同时确认 `idle_long_poll_sync`（T6 中 `ServerChanged`）进入 `run_round` 消费 `result` 时走同一个 `3361` 判断块（因为复用同一段 `run_round` 代码，天然满足）。
   - 顺带把 `handle_client_batch_sync` 内 4 次 `space_by_id` 减为 1 次（`1613` 查出 `space_now` 后传入规划/空分支/收尾块复用；注意提交事务后 `head_rev` 会推进，所以「提交前 space」和「提交后最新 `space_now`」要区分：**只缓存不变的字段或查一次的时机放在提交后**，提交前的 `space_by_id` 若 `plan_client_batch` 需要单独参数则由 T5 一并梳理；稳妥起见这里只合并**提交后** `1719`、`1725` 的重复查询与 `min_change_rev` 第二次重查中的冗余——第二次 `min_change_rev` 注释写着 “Re-check anyway”，但在同一 writer 连接 guard 未释放期间 `min_change_rev` 不可能被其他写事务改变，删掉第二次查询或保留一次即可，在 T6 统一用单事务保证后删）。

**测试**：
- `store`/server 集成测试：`batch_result_omits_redundant_server_entry_and_unchanged_filter_json`：
  - 普通 put 提交 → 断言 `ack.items[0].server_entry.is_none()`、`entry.is_some()`、`filter_json.is_empty()`；客户端同步后 `base_entries`、文件、`reused_bytes` 正确。
  - 冲突 put 提交（构造服务端先被另一方改动导致 conflict 副本，`detail_path != request_path`）→ 断言 `server_entry.is_some()` 且客户端两份文件都正确下载。
  - `pull_server` 场景（base 落后触发服务端恢复）→ 断言 `server_entry` 为 `None` 时客户端通过 `item.entry` 回退仍正确下载恢复文件。
  - 修改 Space `filter_version` 后客户端拉取 → 断言返回 `filter_json` 非空且内容正确；下一次 `filter_version` 一致的空拉取 → 断言 `filter_json` 为空字符串。
- 混跑语义核对：用旧版客户端逻辑（单独在测试中手工断言上述三个读取分支条件）验证收到新服务端响应行为不变。

**验收标准**：2000 文件提交的 `ClientBatchResult` 编码字节数相比基线显著减少（可用测试打印 `encoded_len()` 对比断言下降 >30%）；全量测试通过。

---

#### T5 SQLite 语句预编译、`json_each` 固定 SQL 批量接口与 outbox/PRAGMA 优化

**涉及文件**：
- `crates/core/src/store.rs`：
  - `commit_planned_in_tx`（约 `706-791`）
  - `plan_client_batch`（`564-642`）与 `current_entry`（`456-477`）、`entry_rev_at`（`479-487`）、`live_path_taken`
  - `query_entries_at_many`（`1918-1927`）、`query_processed_results`（`1967-1975`）
  - `SCHEMA_SQL` 索引段（`147` 附近）与 `pending_ops` 相关查询（`962`、`1768`、`2122`）
  - `batch_journals`（`1862-1868`）
- `crates/core/src/client_store.rs`：
  - `init` PRAGMA（`147`）
  - `CLIENT_SCHEMA_SQL`（`13-58`）与索引
  - `enqueue_outbox_batch`（`505-546`）、`read_outbox_batch`（`557-566`）、`ack_outbox`（约 `594-600`）、`commit_applied_events`（`358-389`）

**改动设计**：

1. **固定 SQL + `prepare` 循环外复用（服务端 `store.rs`）**：
   - `commit_planned_in_tx` 在进入循环前一次性准备：
     - `let mut stmt_entry_rev = tx.prepare("SELECT entry_rev FROM entries WHERE space_id=?1 AND path=?2")?`（或现有 `entry_rev_at` SQL 原文，以实际 SQL 为准）；
     - `let mut stmt_upsert_entry = tx.prepare("INSERT INTO entries ... ON CONFLICT(space_id,path) DO UPDATE SET ...")?`（SQL 文本原样从循环搬出，**不改任何字段和 `ON CONFLICT` 子句**，其中 `path_norm` 的 Rust 计算仍每行执行）；
     - `let mut stmt_insert_change = tx.prepare("INSERT INTO changes (...) VALUES (...)")?`；
     - `let mut stmt_insert_op = tx.prepare("INSERT OR IGNORE INTO processed_ops ...")?`（按现有 `INSERT` 语义原文）。
     循环内用 `stmt.execute(...)` / `stmt.query_row(...)` 替代 `tx.execute` / `Self::entry_rev_at`。`path_norm` 规范化分配保留（它不属于 SQL prepare 开销，若要省可在内存预计算 `Vec` 一次，非必须）。
   - `query_processed_results` 及 `processed_ops` 查询循环同样 `tx.prepare` 提前。
2. **`json_each` 固定文本 SQL（`query_entries_at_many` 与 `query_processed_results`）**：
   - bundled SQLite 已启用 JSON1（此前已核实 `libsqlite3-sys` build.rs 的 `SQLITE_ENABLE_JSON1`）。用固定 SQL 文本 + `conn.prepare_cached(...)` 替代按 chunk 长度 `format!` 拼 `IN (?,?,...)`：
     - `entries_at_many`：
       ```sql
       SELECT space_id,path,kind,size,mtime_ns,content_hash,entry_rev
       FROM entries WHERE space_id=?1
       AND path IN (SELECT value FROM json_each(?2))
       ```
       （SELECT 列清单**严格按现有 `query_entries_at_many` 原文**照抄，不改列顺序与映射。）参数 `?2` 为 `serde_json::to_string(paths)?` 生成的一次性 JSON 数组字符串（`paths` 元素是 `&str`/`String`）。**不再按 500 切 chunk**（JSON 字符串作为 1 个绑定参数不受 SQLite 默认 32766 个变量的上限约束；单 Space 2000 条路径 JSON 仅几十 KB，远小于 SQLite 默认 1GB `SQLITE_MAX_LENGTH`）。
     - `query_processed_results`：若按 `(client_id, op_id)` 对查询，JSON 参数构造 `[[client_id, op_id], ...]` 嵌套数组，SQL：
       `WHERE space_id=?1 AND (client_id, op_id) IN (SELECT json_extract(value,'$[0]'), json_extract(value,'$[1]') FROM json_each(?2))`（先看现有 SQL 是否带 `space_id` 或 `client_id` 条件，照原条件结构写）。若原查询条件简单（如仅 `op_id IN (...)`）直接用 `op_id IN (SELECT value FROM json_each(?))`。实施时先读原 SQL 保持谓词等价。
     - 用 `EXPLAIN QUERY PLAN` 在测试或临时检查确认仍走主键/覆盖索引范围查找（`IN (SELECT value FROM json_each(?))` 在 SQLite 计划里会是 PK SEARCH + LIST SUBQUERY，无全表 SCAN entries；在测试注释或方案验证记录里贴上 `EXPLAIN` 结果）。
3. **`plan_client_batch` 消除 N+1 点查（`store.rs:564-642`）**：
   - 函数入口收集 `input` 全部路径去重到 `HashSet<String>`，用批量接口一次查出所有当前行放入 `HashMap<String, EntryRecord>`（`entries_by_path`）。若 `input` 为空直接返回空计划短路（避免空 ops 也查一轮，配合 T12）。
   - 路径去重与 `reserved` 集合从 `BTreeSet` 改为 `HashSet<String>`（若代码后面有按字典序遍历 `reserved` 的需求则保留 `BTreeSet` 用于有序遍历，另加 `HashSet` 做 `contains`；先核对 `reserved` 所有使用点再改）。
   - 循环内用 `entries_by_path.get(&op.path)` 替代 `self.current_entry(space_id, &op.path)`。
   - 冲突候选路径生成 `while ... live_path_taken(...)`（`614` 附近）：把 `live_path_taken` 改为先查内存 `entries_by_path` + `reserved`；为处理「内存批量预取之后才由同批其它 op 新占用的路径」，新计划产生的占用路径都插入 `reserved`，因此内存判断已完备；若原 `live_path_taken` 还排除了 `.hoping-sync-` 保留名或墓碑状态（墓碑在 `entries_by_path` 里已查出，`kind` 判断逻辑与原 `live_path_taken` 内部 SQL 完全一致地写成纯 Rust 判断 `entry_is_live(entry)`），把 `live_path_taken` 的 SQL 谓词原样翻译为对 `EntryRecord` 的判断函数，保证语义 100% 等价。`623` 的 `entry_rev_at` 直接用已查到的 `entries_by_path` 里的 `entry_rev`。
   - `commit_planned_in_tx` 中每个 `PutEntry` 的 `entry_rev_at` CAS 点查（`734`）：用循环外预编译的 `stmt_entry_rev` 执行（同一事务内无并发写，结果准确且省去每次 prepare）。不改成 `ON CONFLICT WHERE` 以免改变 journal `results` 顺序与错误码语义。
4. **`pending_ops` 索引与 `batch_journals` 按 space 过滤**：
   - `SCHEMA_SQL` 追加：`CREATE INDEX IF NOT EXISTS pending_ops_kind_space_created ON pending_ops(kind, space_id, created_at);`（现有 `has_space_journals` 的 `WHERE kind='client_batch' AND space_id=?1` 直接命中该索引前缀两列）。
   - `batch_journals` 增加带 space 过滤的变体 `batch_journals_for_space(&self, space_id: i64)`（SQL `WHERE space_id=?1` 按 `created_at` 排序；核对 `pending_ops` 表 journal 行的 `space_id` 列是否存了 space id —— `has_space_journals` 已用 `space_id=?1` 查询，说明列里确实存了，安全）。`recover_space_locked`（`engine.rs:337`）改调 `batch_journals_for_space(space_id)`，避免解析其它 Space 的 `payload_json`。保留无参 `batch_journals()` 供启动时全量恢复 `recover_pending_batches(None)` 使用。
5. **客户端 `ClientStore` PRAGMA 与 outbox**：
   - `init` 的 PRAGMA batch（`client_store.rs:147`）追加：`PRAGMA cache_size=-32768; PRAGMA mmap_size=268435456; PRAGMA temp_store=MEMORY;`（32 MiB cache、256 MiB mmap、临时表内存）。`PRAGMA journal_mode=WAL` 保持首句。
   - `CLIENT_SCHEMA_SQL` 追加 `CREATE INDEX IF NOT EXISTS outbox_space_seq ON outbox(space_id, seq);`（保持 `CLIENT_SCHEMA_VERSION = 1` 不变，由无条件 `execute_batch(CLIENT_SCHEMA_SQL)` 自动为旧库补建索引）。
   - `enqueue_outbox_batch` 的等价操作跳过 UPSERT 已在上一轮实现并保留原 `op_id`，本任务不再改动；仅确认 `same_intent` 未比较 `mtime_ns` 时以 `prev.mtime_ns == op.mtime_ns` 补充跳过条件，避免丢失 mtime 更新。
   - `ack_outbox` 改为单条语句：`DELETE FROM outbox WHERE op_id IN (SELECT value FROM json_each(?1))`（分批参数长度不需要切 500，JSON 数组一次传完，空 `ids` 直接返回 `Ok(())`），返回删除行数与原语义一致（原循环累加 `execute` 行数，改为 `.sum` 或直接返回总 `execute` 影响行数 —— 检查原签名返回值是 `Result<()>` 还是 `Result<usize>`，保持一致）。
   - `commit_applied_events`（`358-384`）循环外 `tx.prepare` upsert/delete `base_entries`、`local_entries` 的固定语句。

**测试**：
- `store.rs` 单元测试：
  - 2000 个混合 put/delete/冲突/重命名保留路径的 `plan_client_batch` + `commit_planned_in_tx`，优化前后（可用旧 SQL 逻辑写一个 `#[cfg(test)]` 对照断言不必要，靠现有 batch 冲突/重放幂等测试 + 新增 `plan_matches_naive_entry_by_entry_lookup` 测试用独立慢速逐条 SQL 查询模拟 naive 计划对比结果等价）结果一致。
  - `entries_at_many` / `query_processed_results` 在数量 0、1、500、501、2000 时结果与逐项点查完全一致；`EXPLAIN QUERY PLAN` 断言不含 `SCAN entries` 全表扫描（`SCAN entries USING PRIMARY KEY` 或 `SEARCH entries USING PRIMARY KEY` 均可，断言不出现无 `USING` 的全表 `SCAN entries`）。
  - `pending_ops_kind_space_created` 查询 `EXPLAIN QUERY PLAN` 命中新索引。
- `client_store.rs` 单元测试：
  - `outbox_unchanged_intent_does_not_rewrite_rows`：入队一批 op，记录行的 `created_at` 与 SQLite `total_changes()`；再次入队相同 intent（仅构造新外层时间戳若 `same_intent` 不含它）→ 断言 `total_changes()` 增量为 0、`seq` 与 `created_at` 不变；修改其中一项 size → 断言只有那一项变化。
  - `outbox_batch_for_space` 的 `EXPLAIN QUERY PLAN` 断言无 `USE TEMP B-TREE FOR ORDER BY`。
  - `ack_outbox` 一次删除 1500 个 id 正确，且对不存在的 id 幂等。

**验收标准**：满批 2000 Put 的 SQLite `sqlite3_prepare_v2` 次数从约 8000 次量级降到常数几十次量级（可在测试里用 SQLite authorizer/trace 或代码审查确认循环内无 `prepare`）；outbox 大批量积压场景 CPU/写事务时间显著下降。

---

#### T6 空 `ops` 拉取快路径、增量事件按字节预算分页与 `GetSnapshot` 流式化

**涉及文件**：
- `crates/server/src/engine.rs:999-1021`（`GetSnapshot`）、`1600-1820`（`handle_client_batch_sync` 入口、`handle_client_batch` 长轮询包装 `957-993`）、常量 `41`（`MAX_INCREMENTAL_SPAN`）、`46`（`SNAPSHOT_PAGE_SIZE`）
- `crates/core/src/store.rs:1841-1860`（`snapshot_entries`/`live_entries_page` `1376-1398`）、`changes_since`（`798-840`）、`min_change_rev`/`has_space_journals`/`space_by_id` 查询、新增 reader 端只读事务批量方法
- `crates/client-engine/src/lib.rs:3347-3540`（`run_round` 拉取事件、处理 `result`、事件循环与游标提交）

**改动设计**：

1. **抽取共用的纯读尾部组装函数（`store.rs`）**：
   - 新增内部方法 `client_pull_snapshot_tx(&self, space_id: i64, cursor: i64, event_byte_budget: usize) -> Result<ClientPullPageData, String>`（同时在 `ServerStore` 与 `ServerStoreReader` 暴露 `with_conn` 闭包版本），要求：
     - 在**同一个连接的一次只读事务**（`unchecked_transaction` 或 `transaction`）里读取：
       - `space`（`query_space_by_id` 一次拿到 `head_rev`、`filter_version`）；
       - `min_change_rev`（同事务读一次）；
       - 若 `cursor >= head_rev` 且无快照条件 → 事件为空；否则调分页版 `changes_since` 按字节预算拉事件（见下）。
     - `min_change_rev` 只在事务内查一次（不再像原代码查两次 `engine.rs:1775,1803`）：在同一读事务内 head、min_rev、events 三者快照固定，只要 `events.len() as i64 <= span` 且 `cursor >= min_change_rev` 即不会越界。分页函数返回 `(events, head_rev, filter_version, min_change_rev, reached_head: bool, has_more: bool)`，`has_more` 由「拉取时比预算多取 1 条探测到仍有事件」判断，不靠二次查 head。
2. **空 `ops` 快路径（不拿 `space_lock`、不查 writer 锁）**：
   - 在 `handle_client_batch_sync` 入口（或在 `handle_client_batch` 调 `spawn_blocking` 前判断 `batch.ops.is_empty()`）分流：
     - 条件：`batch.ops.is_empty()`（覆盖纯长轮询被唤醒后的收尾调用、客户端超时后重发的空拉取、T6 控制连接的长轮询）。注意空 `ops` 但客户端带 `wait_ms > 0` 的长轮询挂起仍在 async `engine.rs:958-984` 完成，走到 `handle_client_batch_sync` 时 `batch.wait_ms` 已被置 0（`engine.rs:985`），这里只看 `ops.is_empty()`。另外核对快路径分页预算：空 `ops` 无 `ack.items`，预算按 `EVENTS_PAGE_BYTE_BUDGET` 全量留给事件。
     - 快路径步骤（在 `spawn_blocking` 内执行）：
       1. 先查该 Space 是否存在待恢复 journal：走 `runtime.reader()`（`None` 回退 `runtime.store()`）调 `has_space_journals(space_id)`。若为 `true` → 回退走原有 `handle_client_batch_sync` 完整加锁路径（恢复 journal 是罕见异常路径，允许拿 `space_lock`）。可在内存 `Runtime` 加一个「有 journal 的 space 集合/计数」快跳优化（可选，非必须，一次走索引的 `SELECT 1 ... LIMIT 1` 在 reader 池上只需微秒级）。
       2. 在 reader 池一次 `with_conn`（或 `ServerStore` 只读闭包）内调用上面的 `client_pull_snapshot_tx` 拿 `(head_rev, filter_version, min_change_rev, events, ...)`，组装 `ClientBatchResult { ack: Some(AckBatch { head_rev, items: Vec::new() }), events, head_rev, need_snapshot, filter_version, filter_json }`（`ack` 保持与现有空 `ops` 分支一致 —— 先核对原空计划分支是否返回 `ack: Some(empty)` 还是 `None`，照原样填，客户端 `if let Some(ack)` 两种都兼容但保持线上字节一致更稳）。
       3. 按 T8 规则条件携带 `filter_json`。
     - **完全不获取 `space_lock`**。与并发有 ops 提交的一致性：读事务内 SQLite 快照本身是一致点，head_rev、events、filter_version 都来自同一提交点；提交前若有 journal 已检查为 0，正常无 journal 空间不需要 `space_lock` 串行化只读快照（`GetSnapshot` 现有代码本来也完全不拿 `space_lock` 直接读，`engine.rs:999-1021`，说明读路径本来就不需要 `space_lock` 保护不变量）。把这段一致性论证写进代码注释。
3. **增量事件按字节预算分页（消除 5 万 rev 强制快照与 4 MiB 单帧超限）**：
   - 常量：`EVENTS_PAGE_BYTE_BUDGET: usize = 2_500_000`（2.5 MiB，序列化后加上 envelope 开销也远低于 `MAX_STREAM_FRAME = 4 MiB`）；`EVENTS_PAGE_SQL_BATCH: i64 = 5_000`（每次 SQL `changes_since` 拉取的最大行数）。
   - 修改 `changes_since`（`store.rs:798-840`）：
     - 去掉 `LEFT JOIN clients` 逐行查 `origin_device` 的字符串开销？先看 SQL：若 `LEFT JOIN clients` 是为取 `device_name`，可以一次查出本次涉及 distinct `origin_client` 的 `client_id -> device_name` 小 map（通常只有 1–2 个客户端），或者保留 `LEFT JOIN` 但消除 Rust 侧 `path.clone()` 两次（`store.rs:802-838` 提到 `path.clone()` 两次 → 只 clone 一次，给 `EntryRecord.path` 和 `ChangeRecord.path` 共享克隆值即可）。`origin_device` 开销属次要，保留 JOIN 避免改变字段语义，只修双 `clone()` 并加分页内层循环。
   - 分页读取函数 `changes_since_budget(conn, space_id, after_rev, target_head_rev, budget_bytes) -> Result<(Vec<EventOp/ChangeRecord>, i64 last_rev, bool has_more)>`：
     - 循环：查 `WHERE ch.space_id=?1 AND ch.rev>?last AND ch.rev<=?target_head_rev ORDER BY ch.rev LIMIT 5000`（加 `rev <= target_head_rev` 上界，严格限制本次快照 head 边界，不读到后续新提交，保证分页确定性）。逐条转 `EventOp`（或先转 proto 计算 `encoded_len()`）累加 `encoded_len()`：若累计超过 `EVENTS_PAGE_BYTE_BUDGET` 且**至少已收 1 条** → 把当前这条留到下次（不加入本批，标记 `has_more = true` 并 break）；否则加入并继续。若内层 5000 行全收完且 `last_rev < target_head_rev` 且预算未满 → 继续下一轮 SQL 查询直到凑够预算或拉到 `target_head_rev`（无更多行时 `has_more = false`）。至少返回 1 条保证调用方每次都有进展、不会死循环（即便单条超大 `EventOp` 也单条返回，单条 entry 最大路径几千字节，不可能接近 4 MiB）。
   - `handle_client_batch_sync`（非空 ops 分支也走同样的分页事件段）的 `need_snapshot` 判定改为：
     - `let missed_pruned = batch.client_cursor < min_change_rev;`
     - `need_snapshot = batch.client_cursor > head_rev || batch.client_cursor < 0 || missed_pruned;` —— **删除 `span > MAX_INCREMENTAL_SPAN` 触发快照的条件**（`MAX_INCREMENTAL_SPAN` 常量若不再使用则移除或改作 SQL 单次上限注释，避免 dead_code warning）。`batch.client_cursor < min_change_rev` 仍回退快照（保留原有游标保护语义）。
     - `events` 用 `changes_since_budget` 拉第一页，可用字节预算取 `EVENTS_PAGE_BYTE_BUDGET.saturating_sub(ack_items_encoded_bytes + envelope_margin)`（非空 ops 第一页含最多 2000 个 `AckItem`，先算出 `ack_items.iter().map(Message::encoded_len).sum()` 加每条外层 tag/长度开销并从预算中扣除，保证 `ClientBatchResult` 整帧远低于 `MAX_STREAM_FRAME = 4 MiB`；若 `ack` 自身过大导致事件预算很小，由「至少返回 1 条事件」保底推进）。`head_rev` 填 `space_now.head_rev`（当前真实 head，可能大于最后一页 `events.last().rev`）。
4. **客户端 `run_round` 连续分页拉取直到追平（原子提交所有页）**：
   - 现有 `run_round` 在 `3347` 发一次 `ClientBatch` 得 `result`，在 `3358` 做 `need_snapshot` 检查，然后 `3365` 起用 `base_updates`/`local_updates`/`downloads` 三个外部容器处理 `ack` 和 `for event in &result.events`（`3470-3526`），处理完才 `download_multi` 和 `commit_applied_events`。
   - 改法：把「发送 `ClientBatch`（或消费 prefetched）→ 检查 `need_snapshot/filter_version`（若触发则按原逻辑 early return `Ok(report)`）→ 处理 `ack` → 处理 `events` 更新 `cursor`/`base_updates`/`local_updates`/`downloads`」这段代码整体放进一个 **`loop { ... }`**（外层提前声明 `let mut cursor = state.last_server_rev;`、`base_updates`、`local_updates`、`downloads`、`to_ack_outbox`、`failed_cooldown` 等累积变量）：
     - 第 1 次迭代：按 T6 的 `use_prefetched` 规则决定消费预取还是发带 `client_ops` 的 `ClientBatch`（注意 `client_ops` 只能被 move 一次，用 `let mut ops_to_send = client_ops;` 第一次迭代 `std::mem::take(&mut ops_to_send)` 传进去，后续迭代传 `Vec::new()`）。
     - 处理完当前 `page` 的事件后，检查续拉条件：
       `!page.need_snapshot && cursor < page.head_rev && !page.events.is_empty()`
       满足 → 继续下一轮循环（发送 `ClientBatch { client_cursor: cursor, filter_version: session.filter_version, ops: Vec::new(), wait_ms: 0 }`，继续收 `ClientBatchResult` 并累加处理进同一组 map，**先不下载、不提交游标**）。若 `page.events.is_empty()` 但 `cursor < page.head_rev`（异常防御，正常分页至少 1 条）→ break 出循环，下一轮同步/长轮询会再拉。
     - 若中途某页 `need_snapshot` 变 true（例如拉取途中 30 天 GC 清理恰好跨过游标）：设置 `session.need_snapshot = true`、清理本次循环里尚未提交到 DB 的 `base_updates/local_updates`？因为还没调 `commit_applied_events`，直接 `return Ok(report)`（保持 `state.last_server_rev` 不变、不写 `base_updates`）并触发下一轮快照 —— 与现有 `3361` 早退分支行为一致（注意把 `to_ack_outbox` 里已经收到的 ack 也别提前 `ack_outbox`：现有 `ack_outbox` 在 `commit_applied_events` 之后 `3564` 才调用，保持这个顺序即可）。
   - 好处：游标只有在所有页都拉齐后才通过 `commit_applied_events(..., state.last_server_rev, cursor, ...)` 一次性推进，跨页 `downloads` 自动按 path 去重合并，中途失败本轮不落任何半成品账本。`commit_applied_events` 写入的 `cursor` 即最后处理的事件 rev（若全部追平 `cursor == result.head_rev`；若服务端在分页期间还有其它客户端新写入导致最后一页 `head_rev` 更大，下一轮长轮询立即再拉剩余部分）。
   - **旧客户端 + 新服务端混跑验证**：1.0/1.1 客户端逐页落地，页内路径没有随后被覆盖时，长轮询发现游标仍落后，直接返回下一页。有覆盖时不能索取已消失的旧文件；用同一读事务检查 `entry_rev > 页末游标`，此时仅提示快照，不跳过事件或推进游标。真实 1.1 常驻端及 1.2 新端验收见 §9。

5. **`GetSnapshot` 移出 async worker、同事务 keyset 流式分页**：
   - 现状 `GetSnapshot`（`engine.rs:999-1021`）在 async 任务里 `r.snapshot_entries` 全量物化 `Vec<EntryRecord>` 再内存 `chunks(1000)`。
   - 改法：服务端 `GetSnapshot` 分支用 `tokio::task::spawn_blocking` 执行查询并通过 `tokio::sync::mpsc::channel::<Result<SnapshotPage, String>>(2)` 流式发给 async 发送端：
     - `spawn_blocking` 闭包内：checkout 一个 `ServerStoreReader` 连接（`with_conn`）或在 `open_snapshot_tx` 中开启一个只读事务（SQLite 只读事务跨页读取保证 `head_rev` 和条目是同一快照点 —— 在事务内先读 `space` 得 `head_rev/filter_version/filter_json`，然后循环 `WHERE space_id=?1 AND kind!=3 AND path>?2 ORDER BY path LIMIT 1000`（核对 `query_snapshot_entries` 的 `WHERE` 条件是否含 `kind != 3` 以及 `filter` 过滤 —— `query_snapshot_entries`（`store.rs:1841-1860`）内部如果还有 Rust 过滤规则或排除内部路径，**必须把它的过滤条件原样搬进分页 SQL 或在 Rust 循环内做同样的过滤**，确保产出的快照条目集合与 `snapshot_entries` 完全一致）。每次凑满 `SNAPSHOT_PAGE_SIZE`（或读到最后不足一页）构造 `SnapshotPage` 调 `tx.blocking_send(...)` 发送（`blocking_send` 在阻塞线程合法，channel 容量 2 提供背压，事务只持有读快照不占 writer 锁，磁盘脏页 checkpoint 不受长事务写影响；客户端断网时 async 接收端 drop → `blocking_send` 返回 Err → 闭包立即 break 释放读事务）。
     - 最后一页 `done: true`（若恰好整除 1000，发一页 `entries` 为空、`done: true` 的收尾页或把最后一页标记 `done: true`：查一次 `peek` 或 `limit + 1` 多查 1 条判断是否为最后一页最干净 —— 每次 `LIMIT 1001` 取前 1000 发，剩余 1 条放下轮开头，`remaining.len() <= 1000` 时该页 `done = true`，避免多发空尾页导致旧客户端收到额外空页 —— 旧客户端收到 `done=true` 就停，两种都兼容，但用多取 1 条判断 `done` 最整洁）。
     - `SnapshotPage.filter_json` **保持每页都携带**（§3.2 第 6 条约束）。
     - async 任务侧 `while let Some(page_res) = page_rx.recv().await { send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::SnapshotPage(page_res?)) }).await?; }`。发送侧每页保留 `send_msg`（1000 页以内帧数很少，flush 开销可忽略，保留即时 flush 防旧客户端流式读取卡顿）。
     - `ServerStoreReader` 若没有 `query_snapshot_entries` 分页事务封装则在 `store.rs` 新增共用纯函数 `snapshot_pages_tx<F: FnMut(Vec<EntryRecord>, i64, u32, &str) -> bool>(conn, space_id, page_size, emit) -> Result<(i64, u32), String>`（闭包 `emit` 返回 false 表示下游断开提前终止），在 `ServerStore` 与 reader `with_conn` 上均可复用。
     - 客户端 `fetch_snapshot` 逻辑**不需要改**（它本来就逐页接收直到 `page.done`）。

**测试**：
- `store.rs` / server 集成测试：
  - `empty_ops_pull_uses_reader_fast_path_and_matches_full_path`：同一 Space 在空 ops 下分别走快路径与强制回退完整路径（测试辅助 flag 或直接调用内部函数对比），断言返回的 `events`、`head_rev`、`need_snapshot`、`filter_version` 完全一致；构造有未恢复 journal 时快路径自动回退加锁恢复分支成功处理。
  - `incremental_events_paginate_over_50000_span_without_snapshot`：Space 预置 10 个文件，客户端游标设为某旧值后服务端直接构造超过 `50_000` 条 `changes`（可通过测试专用 store 批量插入 `changes` 记录 + 更新 `spaces.head_rev`，不必真建 5 万个文件，插入 6 万条同路径 rev 递增的 change 行即可，速度秒级）；新客户端一次 `sync_once` 拉取后 `need_snapshot == false`、客户端 `last_server_rev` 追平 `head_rev`、事件被按序消费无 `rev` 空洞；检查服务端发出的每个 `ClientBatchResult` `encoded_len() < MAX_STREAM_FRAME`。
  - `snapshot_streaming_pages_match_snapshot_entries`：构造 10,005 条 live entry（含一部分墓碑 `kind=3`、含过滤路径若有），`GetSnapshot` 分页拉取的总条目集合、`head_rev`、`filter_version` 与 `snapshot_entries` 完全一致，`page.done` 只在最后一页为 true。
- `network_sync.rs` 全量测试（含快照对齐、过滤版本变化）通过。

**验收标准**：空轮询/长轮询唤醒不再获取 `space_lock` 和全局 writer Mutex；单客户端落后 5 万+ rev 走增量分页而非全量快照；`GetSnapshot` 在服务端内存中最多驻留约 2–3 页条目（约几 MB）而非全表 `Vec`。

---

#### T7 `PrepareUploads` 的 `space_lock` 收窄与差量预填连续大块复制

**涉及文件**：
- `crates/server/src/engine.rs:1048-1119`（`load_basis_blocks`、`verified_copy_leaves`）、`1144-1268`（`handle_prepare_uploads`）
- `crates/core/src/store.rs:846-879`（`open_ingest_batch`）、`1554-1584`（`prefill_ingest_leaves`）、`1610-1624`（`mark_ingest_full_range`）、`1824-1838`（`missing_ingest_ranges`）、`1591` 附近（`cached_block_hashes`）

**现状问题**：
- `space_lock` 从 `1145` 一直持有到函数结束，覆盖整文件复制、逐 MiB 叶 `seek/read/hash/seek/write`、多次独立 SQLite 提交，导致同 Space 所有 `ClientBatch` 提交（也要 `space_lock`）在 Prepare 期间完全阻塞。
- `verified_copy_leaves` 每个匹配叶 4 次 syscall；秒传 `mark_ingest_full_range` 每文件单独一个写事务；`missing_ingest_ranges` 每 item 2 条 SQL；`entry_at` 同路径重复查询。

**改动设计**：

1. **阶段 A：短锁预登记与快照（持 `space_lock` + 一次短 store 事务）**：
   - 收集本批所有 item 的 `path` 去重，用一次 `entries_at_many`（走 `store` 锁内单条批量 SQL 或 reader）得到 `basis_entries: HashMap<String, EntryRecord>`，替代 `1159` 和 `1231` 两处逐条 `entry_at`（`EntryRecord` 含 `entry_rev`、`size`、`mtime_ns`、`content_hash` 等字段，`plan` 需要 basis 叶哈希时按 `basis_entry.content_hash` 调块缓存接口）。
   - `open_ingest_batch`（`store.rs:846-879`）保持单事务，把循环内 `INSERT` 与 `SELECT` 的语句在事务循环外 `prepare` 复用（消除每 item 2 次 prepare）。
   - 为每个 item 生成锁外磁盘操作任务描述 `PrepareDiskTask { tid, path, size, basis_entry_rev: Option<i64>, basis_size: u64, basis_content_hash: Option<Digest>, ... }`，并复制一份 `IngestSessionRecord` 静态信息（`temp_path`、`expected_hash`、`expected_size` —— `ingest_info` 的查询也合并进一次 `ingest_info_many` 批量查询，避免 `1200` 每 item 单查）。`fresh` 判定（原 `1202` 用 `received_bytes == 0` 或 `!has_ranges` 的逻辑，照原文复刻）在锁内确定并记入任务描述。
   - **释放 `space_lock`**（阶段 A 结束，整个锁持有期只做内存拼装和短 SQL，毫秒级）。

2. **阶段 B：无 `space_lock` 磁盘复制与哈希（纯文件 IO，不写 SQLite）**：
   - 跨路径秒传（原 `1208-1218` `find_live_file_by_hash` 命中分支）：`find_live_file_by_hash` 走 reader 池查询；命中后把 `clone_or_copy_file` 整文件 CoW/复制写进本 tid 自己的 `.part` 任务记录为 `FullRangeMark`（本阶段只写文件，**不调 `mark_ingest_full_range` 写库**）。
     - 注意：同一 tid 既命中跨路径秒传又可能已有部分字节时的分支条件严格按原 `1205-1220` 判断顺序执行（只有 `fresh` 且允许秒传时才走整文件 clone，非 fresh 不走，与原逻辑一致）。
   - 差量预填（`fresh && item.size >= DELTA_MIN_SIZE && !item.block_hashes.is_empty()` 分支，`1226` 起）：
     - 只有 `basis_entries` 里同路径存在有效文件 basis（原逻辑 `basis_entry` 判断保留）才执行；打开 basis 文件**一次**得到独立 `File` 句柄（`OpenOptions::new().read(true).open(&basis_path)`），**整个阶段 B 全程复用该 `File` 句柄**而不按路径重开。
     - **源内容不变性论证**（写进代码注释）：服务端已发布文件在 `apply_batch_fs` 中一律由暂存 `.part` 经 `fs::rename` 原子替换目标路径（`engine.rs:657`），不存在对已发布路径原地写内容的代码路径。因此打开句柄指向的 inode 字节内容在持有期间恒定，即使其它客户端在阶段 B 提交了同路径新文件，也只是根目录下路径指向新 inode，不会污染我们正在读的旧 inode。为处理「阶段 B 结束后 basis 已被替换导致预填内容不再等于目标 basis 版本」的情况，阶段 C 会核对 `entry_rev` 未变（见步骤 3），变更则放弃本次预填（安全兜底，客户端按 `missing_ranges` 正常上传）。
     - `verified_copy_leaves` 重构为连续 run 合并复制（改签名返回待落库叶记录而非内部自己开事务）：
       - 先把 `indices: &[usize]` 排序去重（现有若已有序保持），合并连续下标为若干 run `(start_idx, len_leaves)`。
       - 对每个 run 按 `COPY_RUN_CHUNK = 4 MiB`（4 个叶）分块：用 `FileExt::read_at` 循环读满 basis 对应字节切片到复用 `vec![0u8; 4MiB]` 缓冲，用 `FileExt::write_at` 写到目标 `.part` 对应偏移，并在同一块内存切片上按 1 MiB 计算 `leaf_hash`（用 `load_basis_blocks` 缓存命中的哈希列表时可直接用缓存哈希免去 `leaf_hash` CPU，但字节仍读出来复制 —— 缓存哈希已在 `cached_block_hashes` 按 `(content_hash, block_index)` 查好；cache miss 时现算并在阶段 C 一并 `save_block_hashes` 保存）。使用预分配缓冲复用，不逐 MiB 分配 Vec。
       - 产出 `PrefillOutput { tid, hashes: Vec<(u32 block_index, Digest)> /* 或按现 prefill 接口所需结构 */, full_range: Option<(u64,u64)> }` 暂存在内存（大小与匹配块数成正比，32B/块，10 GiB 文件约 320 KB/文件，并发 item 多时按批处理：例如**每 64 个 item 为一小批**依次执行阶段 B → 阶段 C 写入 DB，避免一次 Prepare 10 万文件时内存累积，且分段缩短锁周期！推荐按 **64 item 一组**滚动执行 B→C）。
3. **阶段 C：短锁提交预填与缺失区间计算（重新拿 `space_lock` + 单次 store 写事务）**：
   - 对当前批次（≤64 个 item）：
     - 在 store 单写事务开头用 `ingest_info_many` 批量复查这些会话仍存在且 `state == 0`（未被其它连接 Finish/清理）。
     - 复核 basis 未变：对每个含预填输出的 item，用一次 `entries_at_many`（或事务内批量查）对比当前 `entries` 中该路径的 `entry_rev` 是否等于阶段 A 记录的 `basis_entry_rev`：
       - 相等 → 写入预填：`mark_ingest_full_range` 的秒传项与差量预填项分别用**循环外 `prepare` 的批量语句**在同一个事务内落库（新增 `mark_ingest_full_range_many_tx(tx, ...)` 与 `prefill_ingest_leaves_many_tx(tx, ...)` 内部函数，事务里只插区间与 `ingest_chunks` 行，每个语句复用）。
       - 不相等（basis 在锁外期间被新提交替换）→ **丢弃该 item 的预填结果不写库**（或记录为未预填状态，后续 `missing_ranges` 自然包含全部区间让客户端重传最新差异；同时把刚复制到 `.part` 的内容视为无用，可保留在 `.part` 中无害 —— 为防 `.part` 里残留旧 basis 字节被误认为有效区间，只要**不往 `ingest_ranges` 登记这些区间**，`missing_ingest_ranges` 就不会认为它们已就绪，客户端会重传覆盖它们，完全安全！）。
     - 在同一事务内基于更新后的 `ingest_ranges` 计算每个 item 的 `missing_ranges`（新增批量版 `missing_ingest_ranges_many_tx(tx, infos) -> HashMap<tid, Vec<u8>>`：一次 `SELECT transfer_id, start, end FROM ingest_ranges WHERE transfer_id IN (SELECT value FROM json_each(?1)) ORDER BY transfer_id, start` 把区间按 tid 分组到内存 `HashMap<tid, Vec<(u64,u64)>>`，各组用 `RangeSet` 求补集，消除每 item 2 条 SQL + 每 item 重查 `ingest_info`）。事务提交返回。
   - 释放 `space_lock` 后，按原 `PreparedItem` 结构顺序组装返回（保持与请求 `items` 顺序一致，客户端 `PreparedUploads` 映射按 `transfer_id` HashMap 匹配对顺序也不敏感）。
   - 各阶段失败清理语义：任一阶段返回 `Err` 时函数整体返回错误（外层连接处理不变）；阶段 B 失败尚未写 `ingest_ranges` 预填，阶段 A 已 `open_ingest_batch` 建立的会话仍是 `state=0`、区间由实际落库为准，与原崩溃/错误恢复模型一致。
4. **`cached_block_hashes` 读取移出 writer 锁**：
   - 给 `ServerStoreReader` 增加 `cached_block_hashes` / `load_basis_blocks` 所需只读查询（`load_basis_blocks` 里的 `save_block_hashes` 写缓存保留短 `store` 写事务但在阶段 B 锁外执行，不在 `space_lock` 内写）。

**测试**：
- 集成测试（`network_sync.rs` / server 内部测试）：
  - 现有秒传、跨路径秒传 CoW、差分上传、并发双客户端同内容上传测试全部通过。
  - 新增 `concurrent_commit_during_delta_prefill_does_not_corrupt_file`：构造一个较大基础文件（如 32 MiB），在客户端 A 差量上传（ Prepare 与复制进行中通过测试钩子或磁盘代理暂停延迟制造窗口）时客户端 B 提交同一 basis 路径的新版本，断言最终所有客户端同步收敛后文件内容与 `content_hash` 正确，无错误预填导致的哈希不符或死循环重传（若窗口期难稳定命中，可在 `handle_prepare_uploads` 的 `cfg(test)` 钩子中插一次性 barrier 回调保证在阶段 B/C 之间触发一次并发 basis 替换，验证 `entry_rev` 变化时跳过预填并走正常上传成功）。
  - 新增 `prepare_uploads_does_not_block_unrelated_commit_with_large_copy`：可用测试计时宽松断言（如 256 MiB 非 CoW 复制 prepare 进行时其它小文件 `ClientBatch` 提交能在例如 2s 内完成）——为避免 CI 慢盘 flaky，**不要写紧墙钟断言**，改用内部锁持有计数/在测试钩子确认 `space_lock` 在复制期间可被其它线程获取（`try_lock` 成功断言！在 `handle_prepare_uploads` 阶段 B 插入 `#[cfg(test)]` 探针，探针线程尝试 `space_lock.try_lock()` 成功即证明复制不持锁）。
  - `store.rs` 单测：`missing_ingest_ranges_many_tx` 与逐个旧 `missing_ingest_ranges` 在随机区间下结果一致。

**验收标准**：复制与预填磁盘 IO 期间 `space_lock.try_lock()` 可成功获取；同批秒传/预填落库从每文件多事务降为每 ≤64 item 组一个事务；差量预填每 4 MiB 仅 1 次位置读+1 次位置写而非每 MiB 4 次 seek 操作。

---

### 阶段 3：文件系统、GC 与客户端热路径（T8–T9）

#### T8 `rules.rs` 路径/过滤去重复、提交落盘 syscall 精简与本地扫描减量

**涉及文件**：
- `crates/core/src/rules.rs:130-227`（`excludes_path`、`is_windows_reserved`、`checked_join`、`ensure_parent_dirs`）
- `crates/server/src/engine.rs:638-684`（`apply_batch_fs`）
- `crates/client-engine/src/lib.rs`（`scan_local` 及 `run_round` 扫描调用段）

**改动设计**：

1. **`ensure_parent_dirs` 单次遍历（`rules.rs:202-227`）**：
   - 先核对 `checked_join`（`179-200`）的安全语义：校验 `relative` 非空/无绝对路径/无 `..`/无 Windows 保留名等（抽一个纯字符串函数 `validate_rel_str(relative: &str) -> Result<(), String>` 复用现有校验逻辑，不调文件系统），然后对目标父目录组件逐层处理：
     ```rust
     pub fn ensure_parent_dirs(root: &Path, rel: &str) -> Result<PathBuf, String> {
         // 1. 纯字符串校验 + 得到组件列表（与原 checked_join 相同的拒绝规则）
         let components = validate_rel_components(rel)?; // Vec<&str>，不触碰 FS
         let mut cur = root.to_path_buf();
         // 2. 遍历除最后一级外的所有父组件
         for part in &components[..components.len().saturating_sub(1)] {
             cur.push(part);
             match std::fs::symlink_metadata(&cur) {
                 Ok(meta) => {
                     if meta.file_type().is_symlink() || !meta.is_dir() {
                         return Err(format!("父路径不是目录或为符号链接：{}", cur.display()));
                     }
                 }
                 Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                     std::fs::create_dir(&cur).map_err(|err| format!("创建目录失败 {}：{err}", cur.display()))?;
                 }
                 Err(e) => return Err(format!("检查目录失败 {}：{e}", cur.display())),
             }
         }
         // 3. 返回完整拼接路径（不做末尾 checked_join 再 lstat 一次）
         Ok(components.iter().fold(root.to_path_buf(), |mut p, c| { p.push(c); p }))
     }
     ```
   - 先读原 `ensure_parent_dirs` 与 `checked_join` 原文核对：原函数是否拒绝目标本身（最后一级）为符号链接/目录？若原函数末尾 `checked_join` 只是再 lstat 一遍路径组件防符号链接（而中间父组件已在循环里检查过），则我们的逐层父组件 `symlink_metadata` 已覆盖所有父组件，`rel` 本身留给调用方按文件/目录处理（`apply_batch_fs` 对目标有 `expect_present` 和 rename 语义；`place_staged_file`/`verify_target_path` 调用后自己检查 `target` 是否被目录/链接占用 `lib.rs:2219-2224`）。确认原函数对 `rel` 最后一级的具体处理，若有针对最后一级的检查则用一次 `symlink_metadata(&full)` 替代 `checked_join`（省掉全部中间重复 lstat），并把行为对照写进测试。

2. **`checked_join` 内部路径校验**：`is_windows_reserved` 把 `part.split('.').next().unwrap_or_default().to_ascii_uppercase()` 改为零分配切片比较：
   ```rust
   let stem = part.split('.').next().unwrap_or("");
   // 保留名列表 CON, PRN, AUX, NUL, COM1..COM9, LPT1..LPT9 用 eq_ignore_ascii_case 比较
   ```
   `excludes_path`（`130-135`）：把 `self.excludes(name, true) && self.excludes(name, false)` 重构为内部单遍计算：把 `excludes(name, is_dir)` 拆成「内置规则判断（dot_files/system/temporary 各自一次 lowercase 共用，不重复 `to_ascii_lowercase`）」和「glob 规则匹配 `self.patterns.iter().any(|r| r.matches(name))`（只跑一遍）」，严格核对原 `excludes(name, is_dir)` 两个分支的布尔表达式，确保合并后的真值表与原函数在所有输入组合下完全一致（用穷举/真值表测试证明，见下）。

3. **`apply_batch_fs` 批级目录缓存与去重 stat（`engine.rs:638-684`）**：
   - 函数开始建 `let mut done_dirs: HashSet<String> = HashSet::new();` 和辅助闭包 `ensure_dirs_once(root, rel_path, &mut done_dirs)`：
     - 计算 `rel_path` 的各级祖先相对路径（如 `a/b/c.txt` 的祖先 `a`、`a/b`），若祖先已在 `done_dirs` 则跳过；只对未记录过的祖先调一次优化后的 `ensure_parent_dirs`，并把各级祖先相对路径都插入 `done_dirs`。
     - `KIND_DIR` 循环（`642-645`）也使用该缓存（`KIND_DIR` 自身目录路径最后仍需 `create_dir_all`/`exists` 判断保留，确保目录本身存在，并把该目录路径也加入 `done_dirs`）。
     - 文件循环（`650-657`）先用缓存函数建好父目录，删除重复 `checked_join`；合并 `src_path.is_file()` 与 `expect_present` 的重复 `symlink_metadata`：`expect_present` 增加接收 `&Metadata` 的内部函数（或重载 `expect_present_with_meta`），调用方 `fs::symlink_metadata(&src)` 一次并检查 `.is_file()`，同时把该 `meta` 传给登记函数。
     - **保留** `set_file_mtime` 还是删除？当前 finish `verify_staged_upload`（`engine.rs:1551`）已设置同一 `mtime_ns` 并 `sync_all`（`1552`）。为稳妥，本期**保留** `set_file_mtime` 不改（避免 journal 恢复边界额外变量；它每文件仅 1 次 open+utimens，相比 `lstat` 减少收益占比小），在注释注明 mtime 已在 finish 设置、此处保留兜底。
     - 删除循环（`663-681`）在循环外计算一次 `let trash_dest_root = trash_root.join(&batch.trash_subfolder);` 并 `fs::create_dir_all(&trash_dest_root)` 一次；循环内只对 `trash_dest_root` 下的子目录需要时 `create_dir_all`（同样用 `HashSet` 缓存已建好的子目录路径），删掉每项重复的 `symlink_metadata(&trash_root)` 与重复根 `create_dir_all`。崩溃恢复 `recover_pending_batches` 复用 `apply_batch_fs` 时缓存同样幂等有效。
4. **`scan_local` 去重复过滤（`lib.rs:867-925`）**：
   - 读 `filter_entry` 闭包（约 `870-880`）和循环体 `890` 行确认各自调用的 `rules.excludes(...)` 参数：
   - 目标：**每个 WalkDir 条目最终只做一次等价的文件/目录排除判定**，同时保证「被排除目录的子树不再遍历」这一剪枝能力不丢（`filter_entry` 必须返回 false 才能剪枝目录）。
   - 安全做法：`filter_entry` 只对 `entry.file_type().is_dir()` 做目录排除判定（返回 `!excluded`），非目录一律返回 `true` 放入循环；循环体内对每个条目计算一次 `let is_dir = entry.file_type().is_dir();` 并检查 `if rules.excludes(rel, is_dir) { continue; }`（与 `filter_entry` 目录用同一个 `is_dir=true` 判定表达式，保证目录在 `filter_entry` 和循环体里调的是**完全相同参数的同一次逻辑判断**，过滤结果严格不变）。
   - 写对照单测：构造包含隐藏文件/目录、临时后缀文件、自定义 100 条 glob、深层排除目录内含同名白名单文件等复杂目录树，跑「旧版两阶段逻辑」参考实现与「新版单遍逻辑」对比产出的 `(rel, kind)` 集合 100% 相等。在测试里可保留一份精简的旧判定函数作为 oracle。
5. **本地缓存增量更新确认**：`update_local_cache` 已在上一轮实现同轮避免重复全表读取，本任务不再改动本地缓存写入路径。
**测试**：
- `rules.rs` 单测：路径深度 0–12 的正常路径、`..`、绝对路径、符号链接父目录、父路径是普通文件、`COM1`/`con.txt`/`lpt9.x` 保留名、合法名称含 `com` 子串等用例，断言 `ensure_parent_dirs` 结果（成功路径与错误分支）与 `checked_join` 期望一致；过滤真值表测试覆盖 `dot_files` 开关、`directory` 开关、全部内置类型和多条 glob。
- - 现有全量 `client-engine` 扫描过滤测试、服务端提交恢复测试、`smoke_server_e2e.py` 通过。

**验收标准**：深度 d 路径父目录创建 syscall 从约 `3d-1` 次 `lstat` 降到每层最多 1 次（已在批内建过的目录 0 次）；空闲轮无 diff 时客户端不写 SQLite 事务。

---

#### T9 保留期 GC 线性化、墓碑与 `file_blocks` 清理、回收站锁外删除与 TCP keepalive

**涉及文件**：
- `crates/core/src/store.rs:1701-1765`（`prune_changes`、`prune_processed_ops`）、`131`（`file_blocks` 表定义）、`1626-1630`（`prune_file_blocks`）
- `crates/server/src/engine.rs:182-240`（`run_retention_pass` 及 `prune_trash` 调用）、`704-745`（`prune_trash`）、`780-783`（accept socket 配置）
- `crates/server/Cargo.toml`（添加 `socket2 = "0.6"` 直接依赖；`Cargo.lock` 已有 `0.6.7`，需重新生成 lock 条目引用关系但无新外部 crate 下载 —— 运行 `cargo check --locked` 会提示 lock 需更新，先运行一次普通 `cargo check` 更新 `Cargo.lock` 后在后续门禁统一带 `--locked`）

**改动设计**：

1. **`prune_changes` 改纯主键顺序游标单遍扫描（消除 O(N²/batch) 与前缀重扫）**：
   - 先读 `store.rs:1701-1755` 原文确认 `keep_rev` 计算与 `spaces.min_change_rev` 更新方式（`spaces.min_change_rev` 列需更新为剩余最小 rev 或 `keep_rev` 边界，按原逻辑保持列含义）。
   - 在 `run_retention_pass` 中，**每个 Space 整个 retention pass 只计算一次 `keep_rev`**（用原来的 `SELECT COALESCE(MIN(rev), ?2) FROM changes WHERE space_id=?1 AND created_at>=?3` 查一次，作为只读参数传入分批函数；不再每批重算）。
   - 重写 store 方法（签名可加参数 `keep_rev: i64` 或内部 pass 方法 `prune_changes_pass(space_id, cutoff, keep_rev, batch_size, max_batches)`；推荐提供 `prune_changes_batch(space_id, cutoff, keep_rev, after_rev, batch_size) -> Result<(usize /*deleted*/, i64 /*new_after_rev*/, bool /*done*/), String>`，由 engine 的 pass 循环维护 `after_rev` 游标驱动，便于测试单步验证）：
     - 单批在一个短写事务 `tx` 内：
       - 步骤 1（纯 PK 顺序范围扫 5000 行，不带 `created_at` 过滤以免跳过游标推进）：
         `SELECT rev, created_at FROM changes WHERE space_id=?1 AND rev>?2 AND rev<?3 ORDER BY rev LIMIT ?4`
         （参数：`space_id`、`after_rev`、`keep_rev`、`batch_size`）。
       - 若结果为空 → 提交/结束（空结果无写，可直接返回 `done=true`）。
       - `new_after_rev = rows.last().unwrap().0`（无论该页是否含过期行都单调推进游标，保证绝不重扫前缀！）。
       - 在内存筛选 `created_at < cutoff` 的行得 `expired_revs`；若 `!expired_revs.is_empty()`，用循环外 `tx.prepare("DELETE FROM changes WHERE space_id=?1 AND rev=?2")` 逐行精确 PK 删除（5000 次点删在同一事务内，无 prepare 开销、无区间边界误删风险；或取 `min_rev..=max_rev` 区间删除 `WHERE space_id=?1 AND rev>=?min AND rev<=?max AND created_at<?cutoff` —— **优先区间删除**，实测 `rev` 有序页内区间删一次 B-tree 定位即可删整段，且 `created_at<?cutoff` 兜底精确无误删）。
       - 更新 `spaces.min_change_rev`：不要在每批都跑 `MIN(rev)` 重算。整个 pass 的 `done=true` 最后一批时查一次 `SELECT MIN(rev) FROM changes WHERE space_id=?1` 并按原公式更新 `spaces.min_change_rev`（若原代码每批更新是为了让运行期间其它连接看到最新边界，中途不更新 `min_change_rev` 只会让客户端 `missed_pruned` 判断保守少报剪枝 —— 客户端 `cursor` 若小于实际已删最小 rev 但大于未更新的 `spaces.min_change_rev`，会走增量却漏掉已删事件？**重要安全检查**：客户端 `missed_pruned` 判断是 `batch.client_cursor < store.min_change_rev(space_id)`（`engine.rs:1774`）。如果删了 `changes` 却延后更新 `spaces.min_change_rev`，一个游标处于「已删区间」的客户端会被误判为未落后而漏拉事件！因此**必须在删除 `changes` 的同一个事务内同步更新 `spaces.min_change_rev`**，不能延后到最后一批！）。
       - **正确做法（同事务更新且不跑全分区 `MIN(rev)`）**：新游标逻辑下 `min_change_rev` 应精确表示「当前 `changes` 表中仍存在或未删断的最早可用 rev」。检查原 `prune_changes` 更新 `spaces.min_change_rev` 的公式是什么 —— 读 `store.rs:1721-1755` 原文！若原公式是 `new_min = min(未删的最小 rev, keep_rev)` 之类只依赖本次删除上界 `batch_max_deleted_rev + 1`（因为按 `rev` 升序删，被删的最老事件构成一个前缀，新下界就是本批最后一个被删 rev + 1，或者遇到第一个未过期未删行时其 rev 就是新 min），那么：
         - 当按 rev 升序删过期前缀时，未过期行只会出现在过期行之后吗？`created_at` 随 `rev` 单调递增（提交时间戳由服务端在写 `changes` 时生成，rev 递增时 `created_at` 非严格单调但基本有序；用 `created_at` 过滤可能使中间有少量未过期行夹杂）—— 所以最稳的同事务公式是：`SELECT COALESCE(MIN(rev), ?head_or_keep) FROM changes WHERE space_id=?1 AND rev>=?first_rev_of_remaining...` 同样走 PK 从起点扫到第一个存在的 rev（`LIMIT 1` 不是 `MIN` 聚合！`SELECT rev FROM changes WHERE space_id=?1 ORDER BY rev LIMIT 1` 走 PK 只读 **1 行**，O(log N) B-tree 定位！）。
         - 太简单了：SQLite 对 `SELECT MIN(rev)` 有时不走「找第一行」优化而扫全索引，但写成 `SELECT rev FROM changes WHERE space_id=?1 ORDER BY rev LIMIT 1`（或 `SELECT COALESCE((SELECT rev FROM changes WHERE space_id=?1 ORDER BY rev LIMIT 1), ?fallback)`）**必定只读 B-tree 最左第一条记录**，O(log N) 微秒级！每批在删除的同一事务内用这条 `LIMIT 1` 查询更新 `spaces.min_change_rev` 列（值与原「最小存活 rev 或边界」语义对齐，读原代码确认 fallback 值是 `keep_rev` 还是 `head_rev`）。这样 `min_change_rev` 与 `changes` 删除**强一致同事务提交**，客户端 `missed_pruned` 绝不漏判，且无全分区扫。把这条写进方案并要求单测验证 `spaces.min_change_rev` 列值。
2. **`prune_processed_ops` 改精确主键分批删**：
   - 重写为 `prune_processed_ops_batch(cutoff_created_at, batch_size=5000) -> Result<usize>`：
     - 每个短写事务内：步骤 1 `SELECT client_id, op_id FROM processed_ops WHERE created_at<?1 ORDER BY created_at LIMIT ?2`（走现有 `processed_ops_created` 索引取前 5000 个主键到 Vec，最多 5000 个小元组）；步骤 2 循环外 `tx.prepare("DELETE FROM processed_ops WHERE client_id=?1 AND op_id=?2")`（列名以 `processed_ops` 实际主键定义为准，先读 schema 确认）逐个删这 5000 个精确键并 `tx.commit()`。返回本批删除行数。
   - 废弃原 `DELETE ... WHERE (k1,k2) IN (SELECT ... LIMIT ?)` 写法。engine `run_retention_pass` 循环调用直到某批返回 `0`（或带单次维护 pass 的最大批数/时间预算例如每 pass 最多删 N 批后下一小时继续 —— 原来 `engine.rs:190-214` 的循环次数上限按原值或保留一个上限如 200 批，读原文保持一致节奏）。
   - 确认外层 guard：`runtime.store()` 的 Mutex guard 只在**单批函数调用内**获取与释放，绝不在整个 `for` 循环外持有。
3. **`entries` 墓碑清理（新增，接进每小时 `run_retention_pass`）**：
   - 新增 `prune_tombstones_batch(space_id, min_change_rev, after_path: &str, batch_size=5000) -> Result<(usize, String /*new_after_path*/, bool), String>`：
     - 只读页查询（在 `tx` 外或事务内只读查完即释放读游标）：`SELECT path, kind, entry_rev FROM entries WHERE space_id=?1 AND path>?2 ORDER BY path LIMIT ?3`（纯 PK `(space_id, path)` 顺序扫，**不用 `kind` 放 SQL WHERE** 以免页推进位置计算混乱 —— 直接每页 5000 行任意 kind，`new_after_path` 取页最后一行 path，严格单调推进）。循环结束条件：返回行数 `< batch_size` 时本页处理完即 `done = true`。
     - 页内过滤 `kind == 3 /* KIND_TOMBSTONE */ && entry_rev < min_change_rev` 得到待删 `paths: Vec<String>`；若非空则开一个短写事务用 `tx.prepare("DELETE FROM entries WHERE space_id=?1 AND path=?2")` 逐个 PK 精确删除提交（最多 5000 行）。写事务提交后再开始下一页查询，**不持有跨页读游标**。
   - 安全不变量（写进代码注释与测试断言）：
     - 只删 `entry_rev < spaces.min_change_rev` 的墓碑，即该删除事件的 rev 已小于客户端增量可用下界。游标 `>= min_change_rev` 的客户端已完整消费过 `< min_change_rev` 的全部事件（事件 rev 连续），本地早已处理过该删除；游标 `< min_change_rev` 的客户端下次同步必然命中 `missed_pruned` → `need_snapshot=true` 走全量快照，而快照查询 `kind != 3` 本就不含墓碑。
     - `merge.rs` 冲突合并对 `Absent` 与 `Tombstone` 走同一 `is_absent_like()` 分支（`merge.rs:79,98,104`），墓碑行不存在不影响后续重加文件的合并判定。用集成测试实证下面第 5 条的三种客户端场景。
4. **`prune_file_blocks` 分批差集清理并纳入每小时维护**：
   - 废弃单大 SQL `DELETE ... WHERE content_hash NOT IN (SELECT ...)`（全表 BLOB 扫描 + 大临时集合 + 超长写事务）。
   - 新增 `ServerStore::prune_file_blocks_batch(last_key: Option<(Vec<u8>, i64)>, live_hashes: &HashSet<[u8;32]>, batch_size: usize)` 或更清晰的整体维护函数 `pub fn gc_file_blocks_batched(&self) -> Result<usize, String>` 在 `spawn_blocking` 中执行：
     - 先用只读查询（走 reader 池若可用）一次收集全部存活 `content_hash`：`SELECT DISTINCT content_hash FROM entries WHERE kind=1 AND content_hash IS NOT NULL` 进 `HashSet<Vec<u8>>`（用 `Vec<u8>` key 直接存 BLOB 免转换；N 个文件每个 32B，100 万文件约 32–64MB 内存，在维护线程内完全可接受）。
     - 然后按 `content_hash` 主键 keyset 分页扫描 `file_blocks`（`file_blocks` 是 `WITHOUT ROWID`，PK `(content_hash BLOB, block_index INTEGER)`；为避免 `(a,b) > (?,?)` 行值语法兼容性疑虑，用 SQL `WHERE content_hash >= ?1 ORDER BY content_hash, block_index LIMIT ?2` 并按「最后完整处理的 `content_hash` 严格大于上一页最后 `content_hash`」翻页 —— 单个 `content_hash` 对应行数可达数千（如 10 GiB 文件 10240 行）超过 5000 页大小，稳妥办法是**用一条只读连接的流式游标 `stmt.query` 顺序扫描全表 `file_blocks`，边扫边把「不在 `live_hashes` 中的行」攒成最多 5000 个 `(content_hash, block_index)` 键的批次，攒满一批就用 `runtime.store()` 短 writer 锁开一个独立写事务批量精确 `DELETE` 提交后清空继续扫**）。
     - 因为扫描游标在**独立的读连接（WAL 快照）**上，写连接提交删除批次不会使游标失效或重读（SQLite WAL 快照隔离保证游标看到的是扫描开始时的稳定快照，新提交不可见、已删除的旧键不会重复返回）！这是 WAL 多连接的标准干净用法。`with_conn` 闭包内完成「流式读游标 + 内部回调短写事务删除」：注意不能在持有 `reader.with_conn` 闭包的同时去拿 `runtime.store()` 写锁导致读写锁顺序死锁？SQLite WAL 下写事务不等待读事务提交（不同连接 WAL 读快照不阻塞 writer），而 `store()` Mutex 与 reader 池锁是两把不同的锁，闭包内短暂 `store.lock()` 提交后释放，锁顺序固定（不反向在 writer 锁内借 reader），安全无死锁。
   - `complete_ingest_batch` 只在 `size >= DELTA_MIN_SIZE` 时写 `file_blocks`（上一轮已实现）。
   - 把 `prune_file_blocks` 从 `engine.rs:89` 启动单次调用保留（启动做一次也可，但大数据库启动会慢 —— 建议**移除启动时的一次性全表清理**，统一移到每小时 `run_retention_pass` 里调用新的分批版本；启动清理非正确性必需，文件块缓存有miss 兜底）。
5. **`prune_trash` 锁外 `remove_dir_all`（`engine.rs:229-239,704-745`）**：
   - `space_lock` 内只做轻量遍历 trash 根目录找 mtime 超期批次目录，对每个超期目录 `fs::rename(&path, &path.with_file_name(format!(".deleting-{name}")))`（同目录同文件系统原子改名 O(1)），把改名后的路径收集到 `to_remove: Vec<PathBuf>` 并释放 `space_lock`；随后在锁外循环 `fs::remove_dir_all(p)`（失败忽略/记录，下次维护重试）。
   - 维护 pass 开头（锁外）顺带清理 trash 根下所有残留的 `.deleting-*` 目录（上次崩溃或上次删失败遗留），并保证所有遍历 trash 目录计算容量/列目录的逻辑忽略以 `.deleting-` 开头的目录（grep `trash` 遍历处确认无其它读取方把 `.deleting-*` 当恢复文件列表；`.hoping-sync-trash` 主要供人工找回/保留清理，若恢复功能按目录名列出，跳过 `.deleting-` 前缀更安全）。
6. **TCP keepalive（`engine.rs:780-782` 与 `crates/server/Cargo.toml`）**：
   - 在 `TcpListener::accept` 得到 `TcpStream` 后、包 TLS 前：
     ```rust
     let sock_ref = socket2::SockRef::from(&stream);
     let ka = socket2::TcpKeepalive::new()
         .with_time(std::time::Duration::from_secs(60))
         .with_interval(std::time::Duration::from_secs(15));
     let _ = sock_ref.set_tcp_keepalive(&ka); // 失败降级不致命，记录 debug 即可
     ```
   - 不设置超过平台可支持的 `retries`（跨平台兼容字段差异）。`set_nodelay(true)` 保持原样。**禁止**给主循环 `framed.recv` 加 `tokio::time::timeout`（半帧取消风险，见 §2.2 第 7 条）。有了内核 keepalive，对端休眠断网无 RST 时约 60–90s 内内核断开 TCP → `framed.recv` 返回 `Ok(None)/Err` → 连接任务退出 → `ConnectionOwnerGuard` Drop 释放 `ingest_owners` → 孤儿 ingest 清理不再被永久跳过。

**测试**：
- `store.rs` 单测：
  - 构造 200,000 行 `changes`（部分过期部分未过期、rev 连续），跑 `prune_changes_batch` 多批清理，断言：总删除数正确；未过期行零删除；每批事务内 `spaces.min_change_rev` 列与实际 `MIN(rev)`/原公式一致；`EXPLAIN QUERY PLAN` 对页查询和区间删除均为 `USING PRIMARY KEY` 范围搜索，无全表 `SCAN`。
  - 构造 100,000 行 `processed_ops` 清理 50,000 行后 `min_change_rev` 不涉及、存活行精确保留。
  - 墓碑清理测试：Space 有存活文件 A、墓碑 B（`entry_rev` 老）、墓碑 C（`entry_rev` 新，`>= min_change_rev`），清理后 A 在、C 在、B 被删。
  - `file_blocks` 清理测试：存活条目引用的 hash 块全部保留，孤儿 hash 块全删；`file_blocks` 行数 > 5000（跨多批）时游标与短写事务交错正常收敛。
- 集成测试（`crates/server/tests/` 或 `network_sync.rs`）：
  - `tombstone_gc_keeps_incremental_clients_and_resyncs_stale_clients`：客户端 A、B 同步产生删除墓碑后 A 继续同步推进游标；触发墓碑 GC；A 再增量同步（含重加同路径文件）→ 不触发全量快照且两边收敛一致；客户端 B 把游标回拨到 `min_change_rev` 之前（或直接删 B 的本地游标/模拟落后超过保留边界）→ 服务端回 `need_snapshot=true`（`missed_pruned`）经快照正确收敛、已删文件不被误复活。
  - 客户端 `base_kind` 为已见墓碑（`KIND_DELETED`）时重加文件在墓碑行已被 GC 后仍正常提交合并。

**验收标准**：50 万行级 GC 清理不再出现 O(N²/batch) 退化与每批重扫；墓碑按安全下界收敛；trash 大批量删除期间其它 Space/同 Space 提交不被 `space_lock` 卡住；死连接在 keepalive 周期内释放 ingest 所有权。

---

### 阶段 4：客户端哈希、下载隔离、watcher 与桌面收尾（T10–T13）

#### T10 哈希 1 MiB 读缓冲、`core` 并行叶哈希与 `leaves_cache` 字节 LRU

**涉及文件**：
- `crates/core/src/hash.rs`（新增共享 `hash_file_leaves_parallel` 或基于已打开 `File` 的并行函数，供 core/server/client-engine 三方复用）
- `crates/client-engine/src/lib.rs:763-835`（`hash_file_leaves`、`hash_file_full`）、`799` 附近（`hash_file` 256 KiB 读缓冲）、`323-325` 与 `3223-3241`（`leaves_cache` 类型与使用、`block_hashes` 生成）、`LocalFile.leaves` 定义处
- `crates/server/src/engine.rs:1055-1080`（`load_basis_blocks` cache miss 读文件算块哈希处）—— **注意**：`watcher.rs:162` 的 256 KiB 读缓冲留给 T12 改，本任务不改 `watcher.rs` 避免冲突。

**改动设计**：

1. **`core/src/hash.rs` 新增并行叶哈希函数（零新增依赖，用 `std::thread::scope`）**：
   - 函数签名：`pub fn hash_file_leaves_parallel(file: &std::fs::File, path: &Path, size: u64) -> Result<Vec<Digest>, String>`（`path` 用于各 worker 打开独立句柄；若调用方只有 `File` 也可每个 worker 用 `file.try_clone()` 但注意 Unix `dup` 共享文件偏移，**必须用位置读 `FileExt::read_at` 不用 `read`**，用 `path` 重新打开每 worker 一个 fd 更干净跨平台）。
   - 分块规则：
     - `let expected = expected_leaves(size);` 若 `expected <= 16`（≤16 MiB）直接走单线程顺序循环算叶（不付线程创建开销）。
     - `workers = std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(2, 8)`；窗口大小 `WINDOW_LEAVES: u64 = 16`（16 MiB），`num_windows = (expected + WINDOW_LEAVES - 1) / WINDOW_LEAVES`。
     - 预分配结果槽 `let slots: Vec<std::sync::OnceLock<Result<Vec<Digest>, String>>> = (0..num_windows).map(|_| OnceLock::new()).collect();`，共享 `next_win: AtomicUsize = 0` 与错误原子标志 `aborted: AtomicBool`。
     - `std::thread::scope(|s| { for _ in 0..workers { s.spawn(|| { 本 worker 打开 path 得到 File；loop { if aborted { break } let w = next_win.fetch_add(1, Relaxed) as u64; if w >= num_windows { break } 计算窗口内每个叶 [l*LEAF_SIZE, min((l+1)*LEAF_SIZE, size)) 的字节哈希：用 4 MiB 复用读缓冲按 `FileExt::read_at` 位置读（或逐 1 MiB `read_exact_at` 减少一次 4 MiB memcpy —— 直接对叶 1 MiB 缓冲 `read_at` 循环读满 `len` 后 `leaf_hash(&leaf_buf[..len])`，缓冲在本 worker 内只分配一次 1 MiB 复用！）；slots[w].set(Ok(vec)).ok(); } }) } })`。
     - 任一 worker 某窗口读失败 → 记录 `Err` 到该 `slot` 并置 `aborted = true`；`scope` 结束后按窗口顺序收集：任一为 `Err` 返回该 Err，否则拼成完整 `Vec<Digest>` 返回（长度校验 == `expected`）。
   - 复用范围：
     - 客户端 `hash_file_leaves`（`lib.rs`）与 `hash_file_full` 的大文件路径改调该函数；`hash_file_full` 拿到 `leaves` 后调用现有 `content_hash_from_leaves(size, &leaves)` 算总哈希（**保证外层哈希字节与 `ContentHasher` 流式结果 100% 一致**，用单测验证）。
     - 服务端 `load_basis_blocks` cache miss 时的逐叶循环（`engine.rs:1060-1068`）改用该共享函数（拿到 `Vec<Digest>` 后转原存储格式调 `save_block_hashes`）。
2. **客户端 `hash_file` 读缓冲调整（`lib.rs:799`）**：
   - 小文件（size < 1 MiB）读缓冲大小 `size.max(1)`；≥1 MiB 文件读缓冲固定 `LEAF_SIZE`（1 MiB）复用，使每次 `ContentHasher::update(buf)` 传入 `data.len() == 1 MiB` 命中 `hash.rs:100-107` 的直接切片哈希分支，消除每 1 MiB 一次 `extend_from_slice` 到 `leaf_buf` 的全量 memcpy。
3. **`leaves_cache` 改字节预算 LRU**：用字节预算（默认 32 MiB）+ `last_used` 时钟的简单 LRU 替换 256 条 `clear()`；命中更新时钟，超预算时按最久未用批量淘汰到 75%。`block_hashes` 按需生成已在上一轮交付，本任务不再改动。
**测试**：
- `hash.rs` 单测：`parallel_leaves_match_sequential_for_varied_sizes`：覆盖 `0`、`1` 字节、`1 MiB - 1`、`1 MiB`、`16 MiB - 1`、`16 MiB`、`16 MiB + 1`、`33 MiB + 12345`（跨越 16 叶窗口边界）、`80 MiB + 999` 等尺寸用 `std::thread::scope` 并行算出的 `Vec<Digest>` 与逐叶 `leaf_hash` 顺序结果逐元素相等，且 `content_hash_from_leaves` 与 `hash_file` 流式结果完全一致；非完整对齐尾块验证正确。
- `client-engine` 单测：`leaves_lru_evicts_oldest_by_bytes_and_keeps_hot_items`（小 `max_bytes` 注入测试，验证超预算时淘汰最久未用项、热项保留、总字节数不超限）。

**验收标准**：大文件首次扫描、finish 块哈希、重试补算叶哈希多核并行加速且哈希结果逐字节不变；跨 2000 条批次或重试不再因 256 条清空而集体重读文件；新建大文件不白算 `block_hashes`。

---

#### T11 下载重试不连坐、暂存复用与范围轮内重连

本任务把「少量坏文件导致整批/整库卡住」拆为 3 个可独立合入的子提交。**必须按 11a → 11b → 11c 顺序做**。

与旧方案的差别：原 T17c（`pending_downloads` 表 + 成功子集落盘推进游标）因回滚误删风险已整体移出本期（见 §3.2），失败文件沿用「暂存保留、下轮幂等重试、游标不推进」的既有语义。

##### 11a 下载重试不连坐与「前置失败二分隔离」

**涉及文件**：`crates/client-engine/src/lib.rs:2572-2690`（`SmallWorkQueue` 方法与单测）、`2725-2804`（`run_small_pipeline_on_conn`）

**改动设计**：

1. `SmallWorkQueueState` 现有 `attempts: Vec<u32>`、`failed_items: Vec<usize>` 保留。
2. `return_items` 增加参数 `charge_one: Option<usize>`（把原签名 `return_items(&mut self, batch_count, items, tasks, err)` 改为 `return_items(&mut self, batch_count, items, tasks, err, charge_one)`）：
   - 循环 `items` 里只有 `Some(idx) == charge_one` 时才 `attempts[idx] += 1`；只有被加次数的那一项在 `attempts[idx] >= MAX_ATTEMPTS`（现有 `attempts` 上限判断逻辑保持 `SMALL_ITEM_MAX_RETRIES + 1` 即最多 4 次）时才移入 `failed_items` 并写入 `last_item_error`（若多项旧逻辑一次检查多项，现在只有被 charge 项才可能因本次递增进入 failed，但为稳妥仍检查循环内所有项：只有 `idx == charge_one` 且 `attempts[idx]` 已达上限才进 `failed_items`，其它未达上限项一律重新拆批入队）。
   - 未 charge 的项**绝不增加 `attempts`**，直接连同入队项一起按常规批大小（≤32 文件 / ≤8 MiB）重新切批 push 到 `queue` 尾部并维护 `in_progress`（`in_progress` 减少 `batch_count`，新批数量按现有 `in_progress` 记账规则处理 —— **先读现有 `return_items` 对 `in_progress` 的处理**：现有 `return_items` 是把 items 拆成新批次还是平铺进队列由 `in_progress` 怎么扣？读代码 `lib.rs:2648-2671` 按原记账不变式精确保持：`in_progress` 表示已被 worker 领走未完成批次数，`complete_batch` 减 1；若 `return_items` 把归还 items 组成新批次放回 `queue`（不算 `in_progress`），则新拆批批数多少都不影响 `in_progress`，只需保持原 `in_progress -= batch_count` 的逻辑！读原函数确认后照原不变式实现）。
3. 新增无计次重排队方法 `requeue_split_no_charge(&mut self, batch_count: usize, items: &[usize], split_batch_files: usize, tasks: &[DownloadTask])`：
   - `split_batch_files = split_batch_files.max(1)`；将 `items` 按「每批文件数 ≤ `split_batch_files` 且每批字节 ≤ `SMALL_DL_BATCH_BYTES (8 MiB)`」重新切批 push 到 `queue` 尾部；不修改任何 `attempts`；`in_progress` 扣减 `batch_count`（与 `return_items` 相同的不变式）。
4. `run_small_pipeline_on_conn` 精确记录正在读取的项与起始头状态：
   - 维护 `current_task_idx` 与 `front_item_started: bool`：
     - `confirmed_front` 为当前队首批已确认完成项数；每次准备调用 `read_one_small_item` 前，设 `current_task_idx = in_flight.front().unwrap()[confirmed_front]`（注意：由于我们在批尾才统一等 fsync，若允许多个 item 网络读完后一起确认，`read_one_small_item` 每调用一次成功会立即推进已读位置 —— 简化建议：在 T4 的批内 fsync 结构里，把「正在读取位置」用独立变量 `next_read_offset` 跟踪：队首批内第 `k` 个待读位置是 `front[confirmed_front + batch_files.len()]`，错误发生时若错误来自 `read_one_small_item` 则 `attempted_idx = front[confirmed_front + batch_files.len()]`（**本次正要读/正在读的项**）；若错误来自 `send_small_batch_request`（请求尚未发送出去）则不属任何 item 读取失败，直接 `return_items(..., charge_one=None)` 无计次归还并换连接重试）。
   - 区分两类错误路径：
     - **A. 批次起始头阶段失败（服务端预检失败关连接的典型特征）**：`confirmed_front == 0 && batch_files.is_empty()`（即当前队首批**还没有任何一项收到数据或写入暂存**）且 `front.len() > 1`：调用 `requeue_split_no_charge(batch_count, &all_remaining_items, front.len() / 2, tasks)` 把未完成项按原队首批大小的一半切成更小批重新入队（不计 attempts），随后 `return Err(err)` 触发该 worker 断流重连。下一批二分直到 `front.len() == 1` 时落入分支 B 计次。
     - **B. 单文件批次起始失败、收到 `DownloadFileStart` 后中途失败、或队列中止**：调用原 `return_items(batch_count, remaining, tasks, err, charge_one)`，其中非 `is_aborted` 分支传 `charge_one = Some(current_reading_idx)`（正在读取失败的那一项；若错误发生在网络连接彻底断开且当前正等待第 `k` 项 chunk，则就是该项，传输错误给它计 1 次正常重试）；`queue.is_aborted()` 分支传 `charge_one = None`。
     - 防护死循环上限：分支 A 二分重连**总重连次数**仍受现有 `SmallWorkerResult` 的「连续建连失败上限 `SMALL_MAX_CONN_OPEN_FAILURES`」保护吗？注意分支 A 每次返回 `Err` 后 worker 会重连（`run_small_worker` 重连计数 `consecutive_open_failures` 是「建连失败」计数还是「pipeline Err」计数？核对 `run_small_worker`：若 pipeline 返回 `Err` 但重连 `open_stream_hello` 立刻成功，重连循环会继续执行下一轮 pipeline 领新切分的小批 —— 健康子批会很快下载成功，整个队列持续有进展直到只剩坏项，最终 `in_progress == 0` 且队列空退出。只要队列 `in_progress` 无泄漏就不会死循环，测试验证）。

**测试**：
- 单测：`small_queue_uncharged_items_keep_attempts_and_failed_item_isolated`：构造 32 项队列，模拟多次预检式 `requeue_split_no_charge`（32→16→8→4→2→1），断言健康项 `attempts` 恒为 0 且全部被重新领出完成；随后对 1 个坏项连续 `return_items(..., charge_one=Some(bad))` 4 次，断言第 4 次后只有 `bad` 进 `failed_items`，`in_progress` 归零 `should_stop` 成立。
- 集成测试（`network_sync.rs`）：构造 200 个正常文件 + 1 个在客户端下载开始时在服务端被删除（或权限不可读导致服务端预检失败）的文件：客户端 `sync_once` 下载流程对正常项完成落盘（结合 11b 的暂存复用），断言 200 个正常文件内容全部正确、坏项只在报告中出现有限失败信息、无无限重试。

##### 11b 进程内已验证小暂存复用缓存

**涉及文件**：`crates/client-engine/src/lib.rs`（`ClientEngine` 字段、`download_multi` 参数/暂存复核段 `lib.rs:1988-2007,2265-2277`、`ready_small` 落位段）

**改动设计**：
- `ClientEngine` 增加 `verified_small_parts: HashSet<PathBuf>`（容量软上限 20,000 条，超过时不再新增或清空一半 —— 用简单 LRU 不必，容量到 20,000 时 `clear()` 只是回退重哈希一次磁盘文件，零正确性影响）。在 `RoundContext` / `download_multi` 传 `&mut HashSet<PathBuf>`（或 `&Mutex<...>`，下载 worker 内不访问，只在下载前复核阶段和落位阶段主线程访问，单线程访问无需锁）。
- `download_multi` 开头复核已存在 `dl-one-*.part` 暂存（`2265-2277`）时：若 `verified_small_parts.contains(&tmp_path)`，直接视为「内容哈希已在本进程内验证过」加入可复用候选（仍需确认文件大小 `fs::metadata(&tmp).len() == task.size` 一次快速 stat 作为防呆检查），跳过全文件 BLAKE3 重读；若不在集合中，走现有全量重算哈希复核逻辑，通过后 `verified_small_parts.insert(tmp_path)`。
- 当小文件 `.part` 因落盘 `place_staged_file` 成功被 rename 移走（源路径不存在）时，从 `verified_small_parts.remove(tmp)` 清理条目；若 `read_one_small_item` 失败删除了 `tmp`，也 `remove`（虽然失败项本来不在集合里，幂等无害）。
- 跨进程重启缓存为空，首次仍全量哈希校验，跨进程防篡改语义不变。

**测试**：
- 集成测试：人为制造一轮小文件下载部分失败（例如混入 1 个随后恢复正常的暂时 404 文件或代理切断 1 次导致部分项未完成），第二轮 `sync_once` 复用上一轮已下好的小文件 `.part`，断言第二轮 `bytes_downloaded` 不包含第一轮已完成的那些小文件字节，且文件最终收敛一致。

##### 11c 大文件范围下载共享队列与轮内重连

**涉及文件**：`crates/client-engine/src/lib.rs:2422-2508`（大文件范围分组与 worker 执行段）以及 T2 的 `download_ranges_on_conn`

**改动设计**（在 11a–11b 合入后单独提交）：
- 用类似 `SmallWorkQueue` 的共享 `RangeWorkQueue` 替换静态 LPT 整组绑死一个连接的做法：
  - 队列项为 `RangeWork`（`task_index/start/end`，未完成的区间启动时按网格过滤 manifest 后入队）。
  - 共享状态（`Mutex`）：`queue: VecDeque<RangeWork>`、`in_progress_ranges: usize`（已领走未完成的区间总数）、`attempts: HashMap<(usize, u64), u32>`（键 `(task_index, start)`）、`failed: Vec<((usize, u64), String)>`、`aborted: Option<String>`。
  - 每个 worker（总数 `transfer_streams.clamp(1, 8)`，worker 0 用主会话流、其余用 helper 池流）循环：
    - 从队列原子领取一个**工作窗口**（优先同一 `task_index` 的最多 4 个区间、字节不超过 `RANGE_DL_REQ_BYTES`，这样每次领到的窗口可以直接喂给 T2 的单请求/小流水线窗口函数；领取即 `in_progress_ranges += 窗口区间数`）。
    - 在该 worker 的干净连接上调用 T2 的窗口处理函数处理这 1 个窗口：
      - 全部区间完成并已 `manifest.insert` → 归还窗口连接为干净流，队列锁内 `in_progress_ranges -= n`；循环领下一窗口。
      - 中途 `Err` → 当前连接立即废弃不复用；窗口中**已完成并写入 manifest 的区间**不再归还（用本地 `completed_in_window` 计数或检查 `manifest.contains` 得出已完成列表），剩余未完成区间通过 `requeue_ranges` 归还队列：`in_progress_ranges -= n`（完整窗口计数），其中只有**已开始下载失败的那一个区间**递增 `attempts` 并判断是否超限（达到 4 次记入 `failed` 并视为已处理完毕不再留在队列，同时递减相应计数 —— 注意 `in_progress_ranges` 记账要包含进入 `failed` 的区间视为完成处理，确保 `in_progress_ranges` 最终归零）；未开始的其余区间直接重排回 `queue` 不计 `attempts`。
      - worker 遇到断流后通过 `open_stream_hello`（走 helper 池/重连，首 helper 流若断不再占主会话）重新建连继续领取，连续**建连本身**失败上限沿用 6 次并指数退避（上限 5s），超限置 `aborted = Some(err)` 让全体 worker 退出避免永久卡死。
  - 外层 `download_ranges_multi` 在所有 worker 结束后汇总失败区间。存在失败区间的大文件本轮不落位，保留 `.part` 与清单供下轮续传；全部区间完成且整文件根哈希核验通过的文件按原逻辑落位。本轮游标不推进，下轮按事件幂等重拉，不产生反向误删除。

**测试**：
- 集成测试（代理注入断流，现有 `range_download_resumes_only_missing_ranges_across_rounds_after_connection_drop` 保留）：
  - 新增 `multi_range_download_survives_mid_round_connection_drops`：代理在累计转发若干 MiB 后切断大文件下载 helper 连接 2–3 次，断言轮内重连后继续领取缺失区间，最终文件字节正确；若仍有区间失败，则本轮按原语义返回失败并在下一轮续传，不丢失已验证区间。

**验收标准（T11 整体）**：批次预检失败不再让未开始下载的同伴累计重试次数；已验证小文件暂存在本进程内不重复全量哈希；大文件范围流断开后轮内自愈并只补缺失区间。任何失败都不推进未验证的游标，不改变“不落盘则不删除”的语义。

---

#### T12 服务端 watcher 退避调度修复与 reconcile 锁/stat 精简

**涉及文件**：
- `crates/server/src/watcher.rs:25-85`（退避常量、`RetryScheduler`）、`98-152`（`self_expected` 与 `matches_expectation`）、`155-175`（哈希缓冲）、`248-345`（`reconcile`）、`368-399`（事件 channel 与回调）、`405-491`（主循环）
- `crates/core/src/store.rs`：`query_live_entries_under`（`1893-1910`）去 BTreeMap 重排 + `ServerStoreReader` 暴露 `live_entries_under`；`apply_external_changes`（`1462-1535`）复核 CAS 入参语义

**改动设计**：

1. **`RetryScheduler` 修复（`watcher.rs:42-85`）**：
   - `ready` 方法拆分：
     - `is_ready(&self, path: &str, now: Instant) -> bool`：单路径判断 `self.state.get(path).is_none_or(|(_, at)| now >= *at)`。
     - 保留或删除批量 `ready(&self, pending, now)`（若主循环改用子集过滤则删除无调用方法防 dead_code）。
   - `next_retry_delay(&self, pending: &BTreeSet<String>, now: Instant) -> Option<Duration>`：
     - 只在 `pending` 中**存在于 `self.state` 且 `ready_at > now`** 的路径里找最早 `ready_at` 返回 `Some(ready_at - now)`；如果没有任何未来退避项返回 `None`（**绝不因新路径无退避记录返回 `Duration::ZERO`**！）；若存在已到期的项（`ready_at <= now`）返回 `Some(Duration::ZERO)` 交由外层统一判断（外层只有在需要 sleep 时才用，且若到期项已可 reconcile 就直接 reconcile 不 sleep）。
2. **主循环去抖与退避解耦（`watcher.rs:405-491`）**：
   - 先通读 `405-491` 原文，明确现有 `pending`、`overflow`、`retry_ready` 和 `sleep` 的结构。改造为目标逻辑：
     - `pending` 仍记录所有待核对路径；新增局部 `dirty_since: Option<Instant>`（每次收到新事件路径加入 `pending` 时更新为 `Some(Instant::now())`；完成一次 reconcile 后设为 `None`）。
     - 每轮计算睡眠时间 `wait`：
       - 若 `overflow`（channel 溢出需全量重扫标志）为 true → `wait = Duration::ZERO`（立即全量核对）。
       - 若 `dirty_since` 为 `Some(t)`：`elapsed = t.elapsed()`；若 `elapsed < DEBOUNCE`（120ms）→ `wait = DEBOUNCE - elapsed`（**只按去抖剩余时间睡，不再 `.min(retry_delay)` 掺入 0**）；否则去抖已满 → 准备立即处理就绪子集，`wait = 0`。
       - 若 `dirty_since` 为 `None`（上一轮已核对过，只剩退避未到期项 `pending` 或其它等待）→ `wait = retry.next_retry_delay(&pending, now).unwrap_or(Duration::from_secs(5)).min(Duration::from_secs(5)).max(Duration::from_millis(10))`（无退避项时最多 5s 醒一次检查 channel/stop，有退避项时睡到最近一个退避到期点，且**下限 10ms** 彻底消灭 1ms 忙循环）。
     - 用 `rx.recv_timeout(wait)` 收事件并 `rx.try_iter()` 排空当前到达事件（保持现有排空逻辑），收事件后正常把路径插入 `pending` 并更新 `dirty_since`；如果是因 `recv_timeout` 超时醒来则进入处理分支。
     - 处理分支：
       - `overflow` 为 true → 走原全量核对路径（清理 `pending` 或按原语义重扫）。
       - 否则计算 `ready_set: BTreeSet<String>` = `pending` 中所有满足 `retry.is_ready(p, now)` 的路径（**退避已到期的子集**）。若 `ready_set` 非空：只对 `ready_set` 调 `reconcile(&ready_set, ...)`（`reconcile` 已接收路径集合参数 —— 核对签名确认其按传入集合核对；`forget_missing` 只清理不在 `pending` 的退避记录，未到期留在 `pending` 的项保留它们的 `retry.state`！注意原 `retry.forget_missing(&pending)` 传全集 `pending` 保留未到期项，正确）。对 `ready_set` 中已完成或超过 5 次放弃的路径从 `pending` 移除（检查原代码 `reconcile` 如何移除已处理项：在 `470` 附近读原文 —— 原代码 `pending.retain(...)` 把已处理项移出，**只从 `pending` 移除本次 `ready_set` 中已处理的项，未到期项必须留在 `pending` 不被误删**）。将 `dirty_since = None`（若处理完仍剩未到期 deferred 项留在 `pending`，后续由 `next_retry_delay` 唤醒处理它们）。
   - **队头阻塞消除效果**：路径 A 退避 30s 未到期时留在 `pending`，路径 B 新事件 120ms 去抖后进入 `ready_set` 被立刻 reconcile 落库并广播，不再被 A 卡住 30s。
   - **周期兜底扫描（兑现注释 periodic rescan 与 5 次放弃补偿）**：
     - 记录 `last_periodic_reconcile: Instant`（初始化 `Instant::now()`）；在主循环里若 `last_periodic_reconcile.elapsed() >= Duration::from_secs(300)`（5 分钟）且当前 `pending` 为空（或一并处理）→ 触发一次与启动核对相同的全量 `reconcile` 扫描（`overflow` 分支扫描路径），更新 `last_periodic_reconcile`。
     - 先确认全量核对扫描是否对 mtime/size 未变的文件直接走 `db_entry` 快路径跳过重哈希（`watcher.rs:283-287` 提到对 `KIND_FILE` 有快跳）：确认它只对 stamp/mtime 变化的文件哈希；若未变文件不哈希，5 分钟一次的 WalkDir stat 扫描在 NAS 上开销可控（万级文件秒级内完成且在独立 watcher 线程）。若全量哈希则改为「只对不在 DB 或 size/mtime 不一致的文件哈希」的 stat 预筛后再跑（加上 stat 预筛保护 NAS）。测试里可把周期做成参数注入避免单测真等 5 分钟。
3. **事件回调不阻塞与 `before` 深拷贝消除**：
   - `watcher.rs:428` 的 `let before: BTreeSet<String> = pending.clone()`：改为直接收集本批事件涉及的 `touched: BTreeSet<String>` 路径集合，只对 `touched` 中的路径重置/更新 retry 相关状态（核对 `before` 原用途：若是比较事件前后 `pending` 差集来给「新进入 pending 的路径」初始化重试状态，直接用 `touched` 中此前 `!pending.contains(p)` 的路径或代码实际语义替代，不克隆整个 `pending`）。
   - `watcher.rs:368,373` 回调里 `tx.send`（容量 4096 `sync_channel` 阻塞 send）在 reconcile 慢时会堵死 notify 回调线程进而引发底层 inotify 队列溢出：改为回调用 `try_send`？`sync_channel::try_send` 满时会立即返回 `Full` —— 回调里一旦遇到 `Full` 立即设置共享 `overflow = true`（`Arc<AtomicBool>`）并丢弃后续事件直到主循环消费（不阻塞回调线程，天然触发一次受控全量重扫，比阻塞 notify 线程引发不可控内核溢出好）。由于现有代码已有 `overflow` 处理路径，加一个 `Arc<AtomicBool>` 回调置位、主循环每轮开头读取并入本地 `overflow` 标志即可（或者保留现有 channel 改更大容量 + 回调非阻塞转发线程；最小改动：保留原 `sync_channel`，把回调 `tx.send` 改为 `try_send`，`Full` 时置共享原子 overflow 标志并继续，`Disconnected` 直接忽略）。核对现有 `overflow` 触发链路保证主循环能看到标志。
4. **`reconcile` 与 `store.rs` 读路径精简**：
   - `query_live_entries_under`（`store.rs:1893-1910`）：SQL 本身 `ORDER BY path`，删掉塞进 `BTreeMap` 再转 `Vec` 的多余重排与 `path.clone()` 两次（直接 `query_map` collect 成 `Vec<EntryRecord>`，或若返回 `BTreeMap` 签名被多处依赖则先查调用点：若调用方只是 `.into_iter().collect::<HashMap>` 则把返回类型直接改 `Vec<EntryRecord>` 并同步改调用处，减少一次全量排序和 String 克隆）。
   - 给 `ServerStoreReader` 增加 `live_entries_under` 方法；`watcher.rs:248-260` 的基线查询改用 `runtime.reader()`（None 回退 `runtime.store()`），不再占用全局 writer `Mutex` 查只读 SQL。
   - `self_expected` 批量匹配（`watcher.rs:136-153`）：新增 `take_matching_batch(&self, paths: &[(String 或 &str)])` 或先收集候选相对路径 `Vec<String>` 一次计算后**单次加锁**遍历全局 `self_expected` 完成匹配和消费移除，返回命中的路径集合 `HashSet<String>`，扫描阶段查本地集合不再每文件加全局锁和重复分配 `String`。
   - `reconcile` CAS 落库段（`315-345`）：
     - 先读 `store.rs:1462-1535` `apply_external_changes` 确认它事务内部已对 upsert/delete 做 `current_entry` 检查（外部传入的 expected `entry_rev` 是否比对）。若内部已有基于 expected rev 的 CAS：在 `space_lock` 外先用 `entries_at_many`（reader 池）一次批量查出所有候选路径当前 `entry_rev` 构建 map，并用该 map 构造传给 `apply_external_changes` 的 expected 字段（删除 `322`/`334` 在 `space_lock` 内逐条 `entry_at` 的重复 SQL 点查）；`fs::symlink_metadata`/`is_file` 检查在 `space_lock` 外提前做完并缓存 bool 结果，进 `space_lock` 后只做极短的写事务提交。如果 `apply_external_changes` 内部并没有校验 expected rev，而是靠外层锁保证 CAS，则保留外层校验但把 `entry_at` 合并成一次 `entries_at_many` 批量预取放在拿 `space_lock` 前的 reader 上（缩小 `space_lock` 内只做写事务）—— **实施前必须先读代码确认是哪种，不可盲删 CAS 检查**，把核对结论写进 commit message。
   - 哈希缓冲 `watcher.rs:162` 从 256 KiB 改为 `LEAF_SIZE`（1 MiB），配合 `ContentHasher` 直哈希分支消除全量二次 memcpy；若外部修改的大文件哈希慢，单线程内 1 MiB 块哈希已足够（watcher 一次只哈希变化文件）。

**测试**：
- `watcher.rs` 单测（`RetryScheduler` 纯逻辑，不需要真等秒级时间，全部用 `Instant` 偏移构造）：
  - `retry_next_delay_ignores_new_pending_paths_without_state`：`pending` 含从未失败过的新路径时 `next_retry_delay` 返回 `None`（或期望值，断言不为 `Some(0)` 触发忙循环）。
  - `retry_mixed_backoff_never_spins_and_does_not_block_ready_paths`：路径 A `ready_at = now + 30s`、B 立即可就绪 → `is_ready` 对 B true、对 A false，模拟主循环就绪子集计算 `ready_set` 只含 B；睡眠间隔计算最小值 ≥ 到 B 处理间隔且不会算出 1ms 紧循环。
- 集成测试（服务端 watcher 测试或 E2E 脚本扩展单测）：
  - 构造一个路径处于 30s 退避期（可通过单测直接驱动主循环的调度纯函数，或往 retry state 插入未来 `ready_at` 再触发主循环处理函数）同时另一普通路径收到外部变更 → 普通路径在一个去抖周期级时间内（如 3s 内）完成 reconcile 落库，不等 30s。
  - 校验 `reconcile` 落库与 DB CAS 在并发提交下结果与原逻辑一致（现有 watcher 外部写入测试 + `smoke_server_e2e.py` 的「SMB/外部写入推送」检查必须通过）。

**验收标准**：新事件去抖窗口内不再 1ms 空醒 120 次；混合退避不出现持续 1ms 忙循环；单个退避路径不再阻塞其他外部变更入库；reconcile 基线与点查不再占用全局 writer Mutex。

---

#### T13 桌面停止响应与运行状态落库去重

**涉及文件**：
- `src/remote_tasks.rs:302-309`（`persist_row`）、`429-528`（`drain`）、`553-563`（`list`）、`702-714`（`pause`）、`751-773`（`shutdown`）
- `src/main.rs:163-195`（退出时调 `shutdown` 与托盘轮询处）
- `ui/app.js:505-540`（若改 `updated` 语义，核对卡片时间显示；不改则只注明影响）

**改动设计**：

1. **空闲轮不写 `tasks.sqlite3`**：
   - 在任务内部结构（`Item` 或 `Status` 旁）记录 `last_persist_signature: Option<PersistSignature>`，其中 `PersistSignature` 包含所有写入 `UPDATE server_tasks SET ...` 的非 `updated` 字段值（`name, bundle_path, local_root, auto, poll_ms, enabled, message, summary, server_addr, space_name, initialized, recent_files` 的序列化摘要或直接实现 `PartialEq, Eq` 的结构体/`String` 拼接比较 —— 直接存一份 `(bool, String, String, i64, ...)` 或存 `persist_row` 用的参数元组 `#[derive(PartialEq)]` 最直观；`recent_files` 比较用 JSON 字符串或结构 `PartialEq`）。
   - `drain` 中：
     - `persist_ids` 改为 `std::collections::BTreeSet<i64>`（同 id 同次 drain 去重，不再重复 UPDATE 多次）。
     - Round 事件只更新内存 `entry.status` 与速度/进度展示字段；是否把 id 加入 `persist_ids` 取决于该任务持久化字段签名是否相对 `last_persist_signature` 发生变化（`enabled`/`initialized`/`message`/`summary`/`recent_files` 等真正落库字段任一变化才加入并更新签名；无变化不加入、不改库）。
     - 配置保存（`save`/编辑）、暂停/恢复、启停等显式操作路径仍**无条件强制**执行一次 `persist_row`（不依赖签名判断），保证用户配置绝不丢失。
     - `updated` 时间戳：只在真正执行 `persist_row`（持久内容变化）或真实文件传输事件时更新，避免纯空闲轮刷新卡片「更新时间」（先看 `ui/app.js` 是否把 `updated` 显示为「最后同步时间」——若显示为最后同步时间，空闲轮不刷新它反而更准确）。
   - `tasks.sqlite3` 的 `synchronous` 保持默认 FULL 不改（保证配置落盘掉电安全，消除空闲写后性能已经够用）。
2. **`shutdown` 释放管理器锁后再 join 线程**：
   - 先读 `src/main.rs:163-195` 和 `src/remote_tasks.rs:751-773` 原文确认调用上下文：`main.rs` 在退出回调/托盘菜单事件里 `if let Ok(mut mgr) = remote_tasks.lock() { mgr.shutdown(); }`（类似模式），`mgr.shutdown()` 内部逐个 `handle.join.join()` 阻塞，而 `join` 会等引擎当前轮跑完，锁一直被占导致 UI 其它 `list_server_tasks`（`src/main.rs:54-56` 也抢同一把 Mutex）全部卡死。
   - 拆成两步：
     - `RemoteTasks::stop_all(&mut self) -> Vec<std::thread::JoinHandle<()>>`：在锁内对每个运行中任务发送 `stop` watch 信号（原 `shutdown` 里发信号逻辑）、把任务标记为停止中、从各任务结构里 `take()` 出 `JoinHandle` 收进返回 Vec，**不做 join**。
     - 调用方（`src/main.rs` 退出处）写法：
       ```rust
       let handles = {
           let mut mgr = state.remote_tasks.lock().unwrap_or_else(|e| e.into_inner());
           mgr.stop_all()
       }; // Mutex guard 在此作用域结束立即释放
       for h in handles {
           let _ = h.join();
       }
       ```
       若 `shutdown(&mut self)` 还被其它地方或测试直接调用（grep `\.shutdown()` 在 `src/` 和测试里），保留 `pub fn shutdown(&mut self)` 调用 `let handles = self.stop_all(); for h in handles { let _ = h.join(); }` 供不持外层 Mutex 的调用点/测试使用；主退出路径和 `Drop`（若有）改用先放锁再 join 的两段式。同时检查 `pause` 是否也有类似阻塞 join —— 之前核查 `pause`（`702-707`）只发 watch 不 join，若实际有 join 一并改两段式。
   - 改善效果：点「退出/停止」时其它 UI 状态查询不再被管理器互斥锁卡死；线程 join 在锁外等待，不阻塞 Tauri 主命令锁。轮内取消 token 留作非目标（§3.2 第 8 条），UI 可继续把状态显示为「正在停止…」直到后台线程退出。

**测试**：
- `remote_tasks.rs` 现有单测全过；新增 `idle_round_does_not_persist_or_touch_updated`：驱动 `drain` 喂入多个无字段变化的空闲 Round 事件，断言 `persist_ids` 为空（或数据库 `total_changes` 增量为 0）、`updated` 不被推进；喂入带进度变化或消息变化的 Round 后只持久化一次（同 id 多个事件也只 UPDATE 一次）。
- 停止测试：构造一个在引擎线程内 sleep（模拟慢轮）的任务，调用外层「`stop_all` 释放锁后后台 join」逻辑，断言 `stop_all` 立即返回（< 100ms）且期间其它线程能立即获取管理器锁执行 `list`。

**验收标准**：多任务长时间空闲时 `tasks.sqlite3` 无周期性写入和 fsync；退出/停止时 UI 管理器锁不被 join 占用。

---

## 5. 推荐实施顺序与提交切分

| 顺序 | 任务 | 提交说明建议 |
| --- | --- | --- |
| 1 | T0 | `test(perf): 扩展同步基准场景并支持延迟限速中继与重复取中位数` |
| 2 | T1 | `perf(frame): 大载荷字段改 Bytes 零拷贝解码并合并帧头体单次写入` |
| 3 | T3 | `perf(server): 下载读盘按请求合并阻塞任务并复用读缓冲` |
| 4 | T2 | `perf(download): 大文件范围合并多区间流水线请求并去除 seek 锁` |
| 5 | T4 | `perf(proto): 裁剪提交响应冗余条目并仅在过滤版本变化时下发规则` |
| 6 | T5 | `perf(db): 循环 SQL 预编译与 json_each 固定批量查询并优化客户端 PRAGMA` |
| 7 | T6 | `perf(batch): 空拉取走只读快路径并将大跨度增量按字节预算分页` |
| 8 | T7 | `perf(prepare): 收窄 space_lock 并将差量预填改为连续块位置写` |
| 9 | T8 | `perf(fs): 精简路径与过滤重复系统调用及提交落盘开销` |
| 10 | T9 | `perf(gc): 保留期清理改线性主键删除并补齐墓碑块缓存清理与 TCP keepalive` |
| 11 | T10 | `perf(hash): 多核并行计算大文件叶哈希并按字节 LRU 缓存` |
| 12 | T11a | `fix(download): 批次预检失败二分隔离且预取同伴不累计重试次数` |
| 13 | T11b | `perf(download): 进程内复用已验证小文件暂存免重复全量哈希` |
| 14 | T11c | `perf(download): 大文件范围改共享队列动态领取与轮内断流重连` |
| 15 | T12 | `fix(watcher): 修复退避忙循环与全局退避队头阻塞并精简核对锁内 IO` |
| 16 | T13 | `perf(desktop): 空闲轮跳过任务库写入并在管理器锁外等待停止线程` |

依赖关系：T1 的 `Bytes` 类型供 T2、T3 使用；T2 的区间流水线依赖 T11c 的共享队列来做轮内重连，但两者可分别合入（T2 先在单连接内完成，T11c 再引入队列）。T4 的 `filter_json` 条件在 T6 中沿用。T11 的三个子任务按 11a → 11b → 11c 顺序提交。

每个提交必须独立编译通过、相关测试通过，不夹带无关格式化改动。

---

## 6. 验收门禁与基准对比判定标准

### 6.1 门禁

```bash
TMPDIR=/private/tmp cargo test --workspace --locked --all-targets
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
cargo clippy -p hoping-sync-client --no-default-features --locked --all-targets -- -D warnings
cargo build --release --locked -p hoping-sync-client -p hoping-sync-server --no-default-features --bins
python3 scripts/smoke_server_e2e.py --server-bin target/release/hoping-sync-server --client-bin target/release/hoping-sync-client
python3 scripts/bench_sync.py --suite all --server-bin target/release/hoping-sync-server --client-bin target/release/hoping-sync-client
git diff --check
```

T0 完成前，默认套件沿用现有参数。T9 增加 `socket2` 直接依赖时先不带 `--locked` 运行一次 `cargo check` 更新 `Cargo.lock`，确认只增加依赖边、不引入新版本，后续门禁恢复 `--locked`。

### 6.2 性能 A/B 方法

1. 基线与候选分别用 Release 二进制，按 A→B→B→A 交替运行，小文件场景重复 5 轮、长轮询场景 3 轮，取中位数。
2. 先跑回环默认套件确认无倒退，再用中继跑 RTT 80ms 场景。
3. 任何场景退化超过 5% 时，先定位原因再决定保留、调整常量或回退该任务，并在 9.3 节记录。

### 6.3 验收方向

- `default` 套件各场景不低于当前基线（小文件上传 1.76–1.82 秒、下载 3.54–3.87 秒，128 MiB 上传 0.30–0.32 秒、下载 0.26–0.29 秒）。
- `ranged_dl_rtt`：吞吐提升或贴近限速值；注入断流后轮内重连可收敛。
- `longpoll_fanout`：可见延迟 p50/p95 下降，空闲 CPU 下降。
- 50 万行 GC 的 `changes` 与 `processed_ops` 清理时间显著缩短，期间客户端小批提交不长时间阻塞。

---

## 7. 兼容性与回滚

| 客户端 \ 服务端 | 旧服务端 | 新服务端 |
| --- | --- | --- |
| 旧客户端 | 原行为 | 按能力协商。逐页应用时若路径跨页被覆盖，回退快照；旧 `run` 可收敛，独立 `sync-once` 需改用 `run` 或升级 |
| 新客户端 | 兼容：多区间请求使用现有 `items` 列表；无相应能力时回退 | 完整启用 |

线上行为变化包括：

- 次版本 1.2 沿用 `Hello.max_minor` / `Welcome.minor`。增量按编码字节预算分页，1.2 客户端连续追到首页 head，再按路径合并落地；快照改为一致性事务内流式分页。

- `AckItem.server_entry` 在 `detail_path == request_path` 时不填；客户端仅在冲突副本和 `pull_server` 分支读取，后者有 `item.entry` 回退。
- `ClientBatchResult.filter_json` 仅在 `need_snapshot` 或过滤版本变化时下发；客户端只在同样条件下读取。

数据库回滚：服务端只新增索引 `pending_ops_kind_space_created`，客户端只新增索引 `outbox_space_seq` 并调整 PRAGMA，均保持 schema 版本号不变，旧版二进制可直接打开。本期不新增 `pending_downloads` 表，不存在“游标已新、本地文件不全”的回滚误删风险。

范围清单 `.ranges.log` 已在上一轮交付，旧客户端忽略该文件并重新下载未完成部分，不影响已落位文件的正确性。

---

## 8. 实施陷阱核对清单

1. 不得用 `timeout(select! recv)` 取消正在读半帧的 `framed.recv`；需要超时的等待必须针对取消安全的 channel 或独立连接。
2. 不得裁剪 `EventOp` 或跳号分页：客户端检查 `event.rev == cursor + 1`，不连续即触发快照。
3. `SnapshotPage.filter_json` 必须每页携带：客户端取最后一页的值。
4. 不得省略 `AckItem.detail_path` 或修改 `outcome` 字符串，客户端直接读取这两个字段。
5. 未落盘的下载路径不得推进 `base_entries` 和游标，否则旧版客户端会把缺失文件当作本地删除。
6. 修改 watcher 的 CAS 前必须确认 `apply_external_changes` 是否已校验 expected rev。
7. `file_blocks` 的键是整文件 `content_hash + block_index`，值是单叶哈希，二者不可混用。
8. 并行叶哈希只并行计算叶摘要，外层仍调用 `content_hash_from_leaves`；多线程读文件必须用独立句柄或 `read_at`，不能共享 seek 游标。
9. `client_pull_snapshot_tx` 必须在同一个只读事务中读取 `head_rev`、`min_change_rev` 与事件。
10. 墓碑清理必须在删除 `changes` 的同一事务内更新 `min_change_rev`，否则落后客户端可能漏掉已删除事件。

---

## 9. 验证结果与实测记录

### 9.1 门禁结果

- T0 基准脚本（2026-12-29）：`--suite default` 冒烟通过且输出键与历史一致；`--suite extra` 四场景全部通过；`--suite extra --repetitions 2` 汇总路径通过（8 runs / 4 scenarios）；`--only` 单场景通过；`python3 -m py_compile` 与 `git diff --check` 通过。
- 基线 JSON 已保存：`/private/tmp/bench-baseline-default.json`、`/private/tmp/bench-baseline-extra.json`、`/private/tmp/bench-baseline-ranged.json`，关键中位数回填 9.2。
- Release 二进制：`cargo build --release --locked --offline --no-default-features -p hoping-sync-client -p hoping-sync-server --bins` 通过。
- T1 门禁（2026-12-29）：无默认特性工作区 124 项通过（客户端 bin 1 + 引擎 13 + network_sync 33 + core 39 + server 26 + server cli_flow 3 + net 3 + proto 6）；两套 Clippy 零告警。
- T3 门禁（2026-12-29）：全工作区测试 126 项全绿（server 新增 `download_stream_tests` 2 项：整批预检拒绝零字节流出、正常流式 Start/Chunk/End 顺序）；两套 Clippy 零告警；Release 基准大文件下载 0.276 s（464 MiB/s），不低于 T1 基线。

- T2/T3 补充（2026-12-29）：叶聚合、34 项网络同步及 3 项服务端流式测试通过。单流 256 MiB + 777 字节覆盖第 5 批补发。Unix 原本已用位置写，Windows 改用 seek_write，未在 Windows 实机验证。发送失败关闭通道并等待磁盘任务退出。
- T4：6 项批次恢复测试通过。2000 项已同步重放（不含增量事件）响应从 378089 降至 241322 字节（−36.2%）；不能外推为含事件的新提交整体降幅。冲突、重放、pull_server、过滤版本不匹配均覆盖。
- T5：42 项核心测试与两套严格 Clippy 通过。检查 0/1/500/501/2000 路径、SQL 查询计划、1500 条 outbox 幂等确认、跨 Space 日志与未预取的冲突候选。原规划已有批量预取，保留冲突命名接口的 BTreeSet，候选独立查询 kind 与 entry_rev，避免覆盖库中既有副本。coding-bridge 未提供审查工具，采用本地验证。

- T6：空拉取走 reader 同事务逐行读到字节上限，不预建 5000 行列表；有恢复日志则回到锁内恢复。50,001 次同路径更新单轮下载最终版本，10,005 条快照并发修改仍保持 11 页一致，旧式逐页拉取与恢复测试通过。旧二进制跨页同路径的复测和修复见本节最终门禁。工作区全量测试（含 35 项网络、43 项 core、32 项 server）、无默认特性检查、两套严格 Clippy、Release 构建与 5 项 E2E 通过。

- T7：实际基线已在复制前释放 Space 锁。复用基准句柄，最多每 64 项回锁一次复核会话与基准版本，在一个事务内写预填记录。连续块按最多 4 MiB 位置读写，逐叶验证，失败回退缺失区间。预填与并发复核测试通过。
- T8：合并目录检查和创建，去掉扫描与落位重复工作。保留每次路径遍历的祖先检查，不跨文件缓存活目录，防止外部将其替换为链接。保留 COM0/LPT0 拒绝规则。
- T9：连续过期前缀按主键顺扫、区间删除，同事务更新下界；已处理操作按时间索引取主键后精确删除。墓碑只清理低于下界的行，待恢复空间跳过；块缓存按复合键分页。回收目录锁内改名、锁外删除。TCP keepalive 60 秒，系统支持时探测间隔 15 秒。
- T10：超过 16 叶时最多 8 线程位置读，按序合成根哈希。叶缓存按实际容量限制 32 MiB，超限淘汰至 75%；只对已有文件基线且达到阈值的变更发送叶清单。边界与缓存淘汰测试通过。
- T11：小文件预检失败二分，未开始项不消耗重试预算。Unix 进程内按已刷盘文件身份复用暂存，其他平台回退完整内容核验；大文件范围共享队列动态分配，失败连接淘汰，未完成项归还。测试覆盖单流持续断开后只补 64 MiB、多流连续三次断开后轮内恢复、范围清单写失败回滚。
- T12：调度按路径退避，仅读取到期子集，去抖 120 ms、持续变化最多积压 1 s。基线读走 reader；因 `apply_external_changes` 不验证期望版本，Space 锁内保留批量复核和最终 stat。混合退避、外部重建和删除竞态测试通过。
- T13：按持久化字段去重，临时进度只用于展示，同一轮同一任务仅写一次；退出先取工作线程句柄再放锁等待，保留 enabled。空闲写入计数、阻塞线程下查询与启动恢复通过。
- 第一轮全量：工作区 167 项通过，无默认特性检查、两套严格 Clippy、Release 构建、5 项 E2E、全套基准 3 轮共 15 次场景均通过。

### 9.1.1 最终门禁（2026-12-29）

- 修复分页、长轮询、暂存复用和 GC 让行后：`--workspace --all-targets --locked --offline` 共 171 项通过（桌面 17、引擎 19、网络同步 35、core 50、net 4、proto 6、server 37、CLI 3）。无默认特性检查、两套 `-D warnings` Clippy 和无头 Release 构建通过。服务端打包 9/9、E2E 5/5、`--suite all` 五场景均通过。
- 混跑：1.2 客户端 + 1.1 服务端、1.1 客户端 + 1.2 服务端分别通过 `--only default`。同路径 50,001 次修改，早期内容已被替换：新端一次下载到 50001；旧端首次 `sync-once` 游标 0、下载 0，旧 `run` 自动快照并核对最终字节。不能依赖反复启动旧 `sync-once` 进程保存内存中的快照请求。
- 回归覆盖：长轮询单字节、取消、EOF；watcher 遇待恢复批次不写库；4096 字节路径批次预算；同大小同修改时间替换暂存失效；本地缓存无变更不建事务；暂停后保留已完成统计并拒绝迟到进度；墓碑回收后同路径重建且在线端仅推进一个版本。
- 评审：当前环境未提供 coding-bridge 的 `review_plan` / `review_code`，未获独立评审结论。采用本地代码核对、自动测试与交替对照。

### 9.2 性能 A/B 中位数对比表

基线 A 为 T3（62a9108），候选 B 为 T2、T3 补充与 T4–T13 首轮验收工作树（1.2 兼容修订与 GC 批间让行前），均为 Release。ABBA 耗时负值为改善；单独标明的历史单次与三轮套件只作参考，不按 A/B 归因。

| 场景 | 参数或每端样本数 | A | B | 耗时变化 |
| --- | --- | --- | --- | --- |
| 1500×16 KiB 上传 | 10 | 1.91355 s | 1.82225 s | −4.77% |
| 1500×16 KiB 下载 | 10 | 3.836 s | 3.8941 s | +1.51% |
| 增量 150 项 | 10 | 0.2991 s | 0.28555 s | −4.53% |
| 空闲轮 | 10 | 38.65 ms | 37.40 ms | −3.23% |
| 128 MiB 上传 | 10 | 0.30285 s | 0.25405 s | −16.11% |
| 128 MiB 下载 | 10 | 0.2861 s | 0.26955 s | −5.78% |
| 跨路径秒传 | 10 | 0.17445 s | 0.09845 s | −43.57% |
| 5000×2–8 KiB 上传/下载 | 历史单次 / 套件 3 轮 | 5.69 / 16.81 s | 5.7459 / 16.4225 s | 非交替 |
| 2 万×1 KiB 上传 | 历史单次 / 套件 3 轮 | 27.49 s | 24.0537 s，831.5 文件/s | FD 峰值 62，残留 0 |
| 7 接收端×200 文件 p50/p95 | 6 | 247.9 / 266.75 ms | 242.95 / 258.40 ms | −2.00% / −3.13% |
| 256 MiB，80 ms / 100 Mbps，4 流 | 2 | 26.42665 s | 24.57275 s | −7.02% |
| 同条件单流，固定候选服务端 | 2 | 22.5806 s | 21.95525 s，约 97.85 Mbps | −2.77% |
| GC：50 万条 changes | 2 | 1888.22 ms | 226.30 ms | −88.0% |
| GC：50 万条 processed_ops | 2 | 1331.92 ms | 1097.54 ms | −17.6% |

单流用隔离构建的无头入口，唯一配置差异为 transfer_streams=1，四次均一次完成且校验一致。GC 在临时 WAL/NORMAL 文件库调用两版 ServerStore，各表 50 万条全过期记录，100 批×5000 条，changes 时间戳递增，processed_ops 时间戳按整数除以一万分组，核对空表与游标；候选单批 p95 分别约 2.2 和 21.9 ms，不等于并发提交的延迟。

### 9.2.1 兼容修订与并发验收

- 空闲 CPU：真实服务端和 7 个 `run --poll-ms 200` 进程，ABBA 各运行 3 个 4 秒采样窗，按服务端 `ps` 累计 CPU 时间差除以墙钟时间。单核占用中位数约 1.50% → 1.12%；窗口短且计时精度有限。
- 并发 GC：临时 WAL 库两表各 50 万行过期，真实 `ServerRuntime::run_retention_pass` 与 TLS `ClientEngine::sync_once` 并发，每次新增 1 KiB、间隔 5 ms。未让行时 3 轮各仅完成 1 次，等待 1273–1378 ms。改为满批清理后在锁外暂停 500 µs，3 轮分别完成 38、38、39 次，单轮提交 p95 为 56.49、63.99、55.19 ms，最大 122.36 ms；不清理时 p95 为 9.05–11.79 ms。总清理窗口从 1.28–1.38 s 变为 1.43–1.50 s，包含额外前台提交。逐次核对文件、游标，结束核对日志与幂等表仅保留新记录。
- 最终单轮 `--suite all`：256 MiB / 80 ms / 100 Mbps 一次完成，22.3169 s、96.2 Mbps；2 万文件上传 25.8516 s，FD 峰值 62、无残留。1500 小文件上传 2.0608 s、下载 3.6607 s，长轮询 p95 395.5 ms；因单次数据波动，另用同机 ABBA 复核。

### 9.2.2 最终版交替复核

同机 T3（62a9108，1.1）与最终无头 Release（1.2）按 A→B→B→A 交替，表内均为各端中位数。两轮测量的绝对耗时不同，只在同轮内比较。小文件每段 5 次，长轮询每段 3 次；另以每段 2 次复核 5000 文件场景。

| 场景 | 每端样本数 | A | B | 耗时变化 |
| --- | --- | --- | --- | --- |
| 1500×16 KiB 上传 | 10 | 2.20915 s | 2.08395 s | −5.67% |
| 1500×16 KiB 下载 | 10 | 4.00785 s | 3.74315 s | −6.60% |
| 增量 150 项 | 10 | 0.33650 s | 0.30145 s | −10.42% |
| 空闲轮 | 10 | 51.3 ms | 44.4 ms | −13.45% |
| 128 MiB 上传 | 10 | 0.41380 s | 0.35230 s | −14.86% |
| 128 MiB 下载 | 10 | 0.38505 s | 0.36900 s | −4.17% |
| 跨路径秒传 | 10 | 0.26860 s | 0.12600 s | −53.09% |
| 长轮询可见延迟 p50 / p95 | 6 | 249.75 / 273.05 ms | 245.75 / 269.75 ms | −1.60% / −1.21% |
| 5000×2–8 KiB 上传 | 4 | 5.95155 s | 5.85190 s | −1.67% |
| 5000×2–8 KiB 下载 | 4 | 16.78640 s | 16.98925 s | +1.21% |

结论：交替对照无超过 5% 的退化。绝对耗时部分高于 §6.3 参考区间，尤其是大文件上传；同期基线也较慢，不把该轮结果外推至真实 NAS、Windows 或公网。保留 GC 批间让行以控制前台等待。未模拟无 RST 断网直至内核 keepalive 最终判死，也未做 Windows 实机测试。图标和托盘相关并行改动不属于本次验收范围。

### 9.3 实测中未达预期或回退的项

- **中继实现经历三次修正**：按连接独立令牌桶会线性放大多流总带宽（实测 333 Mbps > 100 上限）→ 全局令牌桶在持续满载下饿死新 TLS 握手（15s 超时、6 次重试）→ 最终采用全局 pacing 时钟 + BDP 积压准入 + 轮转调度：单次尝试完成、wire 字节精确、总带宽被限制在限速值内。
- T2 初次连续三轮对照中位耗时 22.4166 → 58.2433 s；直连上传也出现 45.77 s 异常值，原因未确认。早期固定服务端交替复测 +2.85%；最终 ABBA 与单流见 9.2。另跑三轮套件，4 流中位 22.0933 s / 97.2 Mbps，最慢 31.557 s，均一次成功。
- 长轮询 p95 在非交替三轮中为 265.7–464.9 ms，交替对照没有复现稳定退化；结果包含客户端轮询和本机负载，不能保证真实网络尾延迟。
- `ranged_dl_rtt` 场景对断流具备容忍重试（进度保留在暂存区，续传只补缺失区间），`download_attempts` 计入指标。
- **T1 实施中发现并修复一个拼接事故**：脚本化补丁曾把服务端下载循环的 `offset += count as u64;` 重复成两行，导致服务端每发两个 1 MiB 块就跳过一个偏移，客户端报「下载块偏移或长度超出请求范围」、9 个大文件下载集成测试失败；通过在校验点临时注入 offset/data_len 诊断字段定位后修复，并已还原诊断代码。教训：脚本拼接代码块后必须立刻 `sed -n` 复核边界行。
- **T3 实施中发现并修复一个真实死锁**：初版把读盘任务写成 `runtime.disk(...)` 的 future 却先 `rx.recv().await`——async fn 的 `spawn_blocking` 只在被 poll 时才启动，读盘任务从未运行、`tx` 被 future 持有导致通道永不关闭，双方互等（`sample` 栈采样定位到 `blocking_send`/`recv` 互等）。修复：直接 `tokio::task::spawn_blocking` 并先取信号量许可，保证读盘任务立即启动；同时发送失败后关闭接收端并等待读盘任务退出，避免读盘任务阻塞在 `blocking_send` 上。教训：**async fn 包裹 spawn_blocking 的返回值必须被 await 才会执行**，测试需设超时防挂死。
