# hoping-sync 服务端同步协议与实现现状

本文描述内置双向同步引擎（`hoping-sync-client` ↔ `hoping-sync-server`）的协议契约、代码实际行为与当前边界。桌面界面中的「双向同步」模式即本文引擎（原界面名「服务器同步」），代码内部表名与类型名保留 `server_` 前缀。

## 1. 命名、包结构与数据文件

| 角色 | 包名 / 二进制名 | 说明 |
| --- | --- | --- |
| 仓库 / 工作区 | `hoping-sync` | 根目录为 Cargo workspace 与桌面应用根包所在处 |
| 客户端 | `hoping-sync-client` | 根 Cargo 包；默认 feature `gui` 产出 Tauri 桌面二进制；`--no-default-features` 产出无 GUI/WebKit 链接的同名无头二进制。GUI 二进制带 `init`/`status`/`protocol-version`/`sync-once`/`run` 子命令时也直接无头执行 |
| 客户端同步引擎 | `hoping-sync-client-engine` | `crates/client-engine`（Rust 库名 `hoping_sync_client_engine`），桌面后台任务与无头 CLI 共用 |
| 服务端 | `hoping-sync-server` | `crates/server`，产出 `hoping-sync-server` 二进制与服务端库 `hoping_sync_server` |
| 共享协议 | `hoping-sync-proto` | `crates/proto`，Protobuf 消息、帧编解码、版本协商、能力位与错误码 |
| 核心算法与存储 | `hoping-sync-core` | `crates/core`，BLAKE3 哈希、区间集合、路径与过滤规则、三方合并、SQLite 存储 |
| 网络传输 | `hoping-sync-net` | `crates/net`，TLS 1.3 配置、证书生成与 `FramedStream`、停机信号 |

数据与配置文件位置：

- **桌面端**：Tauri `identifier` 保持 `local.hoping.sync` 不变。当前任务表 `server_tasks` 与日志表 `sync_log` 位于系统应用数据目录下的 `tasks.sqlite3`（WAL、`busy_timeout=5000`）。每个双向任务的本机索引位于 `<应用数据目录>/server_tasks/<任务ID>/client_index.sqlite3`，窗口状态位于同目录 `window.json`。无头客户端默认在 `--data-dir` 下使用客户端索引数据库（`db_path_for(data_dir)`）。从旧版升级的数据库中可能仍存在历史遗留的 `tasks`、`server_migrations` 表或未使用的 `server_tasks.migrated_from` 列，代码不再读写它们，也不主动删除用户数据。
- **服务端**：数据目录（`--data-dir`，默认系统数据目录或 `/var/lib/hoping-sync-server`）包含 `server.toml`（`listen`、`durability_strict`）、`server.sqlite3`（WAL 元数据库）、`ca.pem` / `ca-key.pem`（私有根 CA，私钥 `0600`）、`server.pem` / `server-key.pem`（服务端证书与私钥）。
- **Space 目录内的内部项**：`.hoping-sync-stage-srv/<transfer_id>.part`（上传暂存稀疏文件，协议处理中保留，消费后清理）、`.hoping-sync-trash/<batch_id>/<原路径>`（删除回收）、服务端可能生成同名前缀临时项；以 `.hoping-sync-` 开头的名称全部排除在扫描与过滤之外。客户端本机对应目录为 `.hoping-sync-stage/` 和 `.hoping-sync-trash/`。
- **注册文件（Enrollment Bundle）**：JSON 字段为 `server_addr`、可选 `server_addrs`（同一服务器的额外候选地址数组，缺省为空）、`space_name`、`device_name`、`auth_token`、`ca_pem`、`ca_sha256`，其中 `auth_token` 为明文（`hs1_...`），文件以 `0600` 创建。客户端每次建立新会话（首次连接或断线重连）时，若配置了 `bundle_path` 会重新读取该文件中的地址列表、CA、令牌和 Space 名（文件暂不可读或格式错误时沿用当前有效配置重试）；移动或删除文件后，运行中的任务在已打开连接存续期间仍沿用当前连接，重连时沿用当前已加载配置。

## 2. 协议版本与能力协商

- 协议版本为 `PROTOCOL_MAJOR = 1`、`PROTOCOL_MINOR = 2`，与 Cargo 包版本（`0.7.0`）解耦。
- 客户端在 `Hello` 中发送 `min_major`、`max_major`、`max_minor`、`capabilities` 以及期望的 `space_name`、`last_server_rev`、`filter_version`、`device_name`、`client_id`、`auth_token`。服务端回 `Welcome { major, minor, space_id, head_rev, filter_version, max_frame, capabilities, root_identity, filter_json, client_id }`。
- 版本区间协商取双方主版本交集的最高 `major`（低于任一方 `min_major` 则拒绝，报 `VersionIncompatible`），次版本取 `min(client.max_minor, server.max_minor)`。1.2 表示客户端能跨页合并增量后再落位；不新增消息字段、能力位或哈希格式。
- 能力位常量定义在 `crates/proto`：`CAP_QUIC = 1<<0`、`CAP_ZSTD_SMALL = 1<<1`、`CAP_FASTCDC = 1<<2`、`CAP_CAS = 1<<3`、范围下载 `CAP_RANGE_DOWNLOAD = 1<<4`、小文件压缩下载 `CAP_ZSTD_SMALL_DOWNLOAD = 1<<5`、目标叶清单 `CAP_DOWNLOAD_BLOCKS = 1<<6`、并行上传 `CAP_PARALLEL_UPLOAD = 1<<7`。**自协议 1.1 起双方在握手中发送实际支持的位**：客户端 `Hello.capabilities` 为 `SYNC_CAPABILITIES`，服务端返回自身能力与客户端能力的交集，因此新客户端可直连旧服务端，缺少对应能力时自动走兼容路径；`CAP_QUIC`、`CAP_FASTCDC`、`CAP_CAS` 仍为 `0`，仅作预留。客户端只有在 `Welcome.capabilities` 含 `CAP_ZSTD_SMALL` 时才走小文件聚合上传，含 `CAP_RANGE_DOWNLOAD` 时才走范围并行下载与断点续传，含 `CAP_ZSTD_SMALL_DOWNLOAD` 时才请求压缩下载包，含 `CAP_DOWNLOAD_BLOCKS` 时才读取目标叶清单，含 `CAP_PARALLEL_UPLOAD` 时才让辅助连接加入主连接已准备的上传。同一 `protocol_major` 内新增字段使用新 tag 的默认值/可选字段保持向后解码。
- 握手鉴权失败（令牌错误、Space 不存在、客户端已吊销等）通过拒绝握手返回错误，不进入后续帧状态机。

## 3. 字节流帧格式（`crates/proto/src/frame.rs`、`crates/net`）

所有控制消息与文件数据在同一条 TLS 流上按请求阶段顺序收发 `FramedStream` 帧：

```text
[ u32 大端负载长度 N ][ N 字节 Protobuf 编码负载 ]
```

- 允许 `N = 0`（空消息编码后为 0 字节）。
- 默认上限 `MAX_CONTROL_FRAME = 2 MiB`（`FramedStream::new` 默认值）；`MAX_DATA_HEADER = 64 KiB` 为常量；线上 `serve` 会话与客户端会话均使用 `FramedStream::with_max_frame(..., MAX_STREAM_FRAME)`，实际帧上限为 **`MAX_STREAM_FRAME = 4 MiB`**，`Welcome.max_frame` 同样回 `4 MiB`。
- 干净 EOF（帧边界处 0 字节可读）返回 `Ok(None)`；帧头半包或负载截断返回 `UnexpectedEof`；`N > max_len` 立即返回 `InvalidData` 并中止该帧读取，避免超大分配。

## 4. 信封、条目与操作类型（`crates/proto/src/messages.rs`）

- `ClientEnvelope` 的 `oneof payload`：`Hello`（tag 1）、`ClientBatch`（2）、`PrepareUploads`（3）、`UploadChunk`（4）、`FinishUploads`（5）、`DownloadFiles`（6）、`GetSnapshot`（7）、`SmallPackUpload`（8，协议 1.1 新增）。
- `ServerEnvelope` 的 `oneof payload`：`Welcome`（1）、`PreparedUploads`（2）、`UploadsFinished`（3）、`ClientBatchResult`（4）、`SnapshotPage`（5）、`DownloadFileStart`（6）、`DownloadChunk`（7）、`DownloadFileEnd`（8）、`Error(ErrorReply)`（9，`{ code, message, retry_after_ms }`）。
- 条目 `kind`：`1 = file`（`KIND_FILE`）、`2 = dir`、`3 = deleted`（墓碑）。
- `ClientOp` 字段：`op_id`、`path`、`op`、`base_kind`（`0 = 客户端此前不存在/absent`、`1 = file`、`2 = dir`、`3 = 墓碑`）、`base_size`、`base_hash`、`size`、`mtime_ns`、`content_hash`、`transfer_id`。
- `ClientOp.op`：`1 = PUT`、`2 = MKDIR`、`3 = REMOVE`。
- 版本日志 `changes` 的事件 `kind`：`1 = UPSERT_FILE`、`2 = UPSERT_DIR`、`3 = DELETE`、`4 = FILTER_RESET`。

## 5. BLAKE3 内容哈希与扫描缓存 stamp（`hoping-sync-core::hash`）

统一使用 BLAKE3-256（协议 `bytes` 与 SQLite `BLOB` 存原始 32 字节，接口展示或 `transfer_id` 才用 hex）。

- 叶块大小固定 `LEAF_SIZE = 1,048,576`（1 MiB）。叶 `i` 的哈希为 `leaf_hash[i] = BLAKE3(leaf_bytes_i)`；空文件定义为一个空叶块 `BLAKE3("")`。
- 叶数 `L = if size == 0 { 1 } else { ceil(size / 1,048,576) }`。
- 文件内容标识：
  ```text
  content_hash = BLAKE3("hoping-sync-file-v1\0" || u64_le(L) || leaf_hash[0] || ... || leaf_hash[L-1])
  ```
- `ContentHasher` 按 1 MiB 缓冲流式更新叶哈希，内存上界约 1 MiB，无需把文件整体读入内存。需要从磁盘计算完整叶列表时，Unix 和 Windows 上超过 16 叶的文件按可用并行度分段位置读，最多 8 个线程，每线程复用至多 1 MiB 读缓冲；始终按原顺序聚合叶哈希。
- 客户端本地扫描哈希缓存的 stamp 在 Unix 上为 `"{ino}:{size}:{mtime_ns}"`（不含 `ctime` 与 `dev`）：元数据 stamp 不变时可复用文件总哈希。另按内容哈希缓存叶列表，按实际分配容量计费，超过 32 MiB 时按最近使用顺序淘汰至预算的 75%。

## 6. 断点续传区间与确定性 `transfer_id`

- 续传按半开字节区间 `[start, end)` 记录在 `ingest_ranges`，相邻或重叠区间在入库时合并；已接收叶的哈希单独存 `ingest_chunks(transfer_id, idx, offset, size, leaf_hash)`。`ingest_sessions` 记录 `state`（未完成 / `1` 已校验完成）、`expected_size`、`expected_hash` 等。
- **`transfer_id` 实际生成公式**（客户端 `make_outbox_put`）：
  ```text
  tr_material = space_key.as_bytes() || [0x00] || local_client_id.as_bytes() || [0x00] || path.as_bytes() || content_hash(32 字节)
  transfer_id = "tr-" || lowercase_hex(BLAKE3(tr_material))
  ```
  其中 `local_client_id` 是本机 `client_index.sqlite3` 持久化的 UUID（区分不同客户端安装，不随重连变化）。它**不包含随机数**：同客户端同路径同内容在进程重启后重新生成相同 `transfer_id`，可命中服务端保留的 `ingest_sessions` 与 `ingest_ranges` 只补传缺失区间；而不同客户端即使上传相同路径、相同内容也得到不同 `transfer_id`，不会共享暂存 `.part` 或互相清理对方会话。服务端另外按连接维护 `ingest_owners` 与 `conn_id` 注册表：只允许向当前连接 `PrepareUploads` 注册过的 `transfer_id` 写 `UploadChunk`；若旧格式 outbox 遗留的同名 `transfer_id` 被其他活跃连接持有，提交时保留其会话行（引用计数保护）；上传失败且无人共享时清理会话与 `.part` 避免带毒区间导致空重传死循环。服务端在启动时及每 1 小时清理超过 24 小时且无人持有的 `state=0` 孤儿 ingest 会话与孤立 `.part` 文件。
- **落盘频率（按实际代码）**：`PrepareUploads` 批量创建/核对会话使用 `prepare_ingest_batch` 在**单个 SQLite 事务**中完成；数据面 `recv_upload_stream` 在当前连接缓存已打开的暂存文件句柄与 `expected_size`，用位置写 `write_at` 写块字节，计算叶哈希后在内存累积：单 tid 达到 **32 MiB** 或全部暂存 tid 合计达到 **128 MiB** 时通过 `record_ingest_leaf_batches_multi` **单事务批量写入所有 `ingest_chunks` 并用 `RangeSet` 内存合并区间后批量替换 `ingest_ranges` 与精确 `received_bytes`**；`FinishUploads` 前把所有剩余 pending 跨 tid 合并为一次单事务落库。全程保持“先写文件数据，后提交 SQLite 记录”的不变量。
- **小文件 zstd 聚合上传（`CAP_ZSTD_SMALL`，协议 1.1）**：客户端把“整文件缺失且 `0 < size <= SMALL_PACK_MAX_FILE`（256 KiB）”的文件按未压缩总量约 `SMALL_PACK_TARGET_BYTES`（2 MiB）切包，以 zstd level 1 压缩为单帧 `SmallPackUpload { codec = "zstd", uncompressed_size, payload, entries[] }`；每个 `SmallPackEntry { transfer_id, path, size, mtime_ns, content_hash, offset }` 描述该文件在解压缓冲中的位置。打包帧与 `UploadChunk` 一样只是数据帧（不单独回包），其 `transfer_id` 并入**同一条 `FinishUploads`**——上传流收到第一个 `FinishUploads` 即结束，所以打包项不得提前单独 `FinishUploads`，否则后续块帧无处可写。打包按连接各自进行：主会话连接与每条辅助并发流都只打包本组文件（保持多流并行度），不跨连接合并。服务端收到打包帧后先完整校验再落盘：`codec` 必须为 `zstd`、`entries` 非空、`0 < uncompressed_size <= SMALL_PACK_MAX_UNCOMPRESSED`（32 MiB）、每个条目 `0 < size <= SMALL_PACK_MAX_FILE`、`offset + size <= uncompressed_size`、条目区间互不重叠，并逐条核对会话归属（本连接 `PrepareUploads` 注册）、`space_id`/目标路径/`expected_size`/`expected_hash`/`mtime_ns` 与会话一致；随后以 `uncompressed_size` 为解压上限调用 `zstd::bulk::decompress`（压缩炸弹在此被拒），全部通过后才按条目 `write_at_pos` 写入暂存并登记 pending，走与 `UploadChunk` 相同的叶哈希、落库与 `FinishUploads` 收尾校验。
- `UploadChunk` 校验：非空、不超出声明 `expected_size`，落库批量接口统一校验 `offset` 为 1 MiB 整数倍、块 ≤ 1 MiB、非最后一个叶块满 1 MiB。
- `FinishUploads` 先释放对应缓存文件句柄，再在 `spawn_blocking` 线程中并发校验本批文件（整批总核验预算 `FINISH_VERIFY_TIMEOUT` 120s；到达预算后尚未出结果的剩余排队任务会被 `abort`，其中已在运行的阻塞哈希任务跑完即丢弃结果、不会写新核验任务；未核验项留在 `state=0` 由客户端重试。客户端等待 `UploadsFinished` 的专用超时为 180s，大于服务端 120s 预算以避免两侧同时超时重试），每条连接最多同时进行 16 个（一个完成即补下一个，不按固定批次等待）：核对区间覆盖完整、设置 mtime 并 `sync_all`，优先用 `ingest_chunks` 已有叶哈希聚合计算 `content_hash`（缺叶清单时如跨路径克隆则从暂存文件按位置读取并计算全部叶哈希）并与 `expected_hash` 比对。**全部文件校验并刷盘之后**，才在单个事务内把通过校验的会话的叶哈希缓存进 `file_blocks`（`INSERT OR IGNORE`）并一并置 `state=1`；因此 `state=1` 仍然只在暂存内容已刷盘之后出现，校验阶段只走只读连接、不占用写锁。哈希或尺寸不符的文件单独记为失败，无人共享的暂存会话与 `.part` 会被清理，不影响同批其他文件。

## 7. 冲突与删除裁决（`hoping-sync-core::merge`）

客户端本地索引保存 `base_entries`（该路径最近一次与服务端达成一致的共同祖先），上报 `ClientOp` 携带 `base_kind/base_size/base_hash`。服务端在 Space 短提交锁内按**路径级状态与 CAS**（`entries.entry_rev` 与 `base` 状态比较）裁决，不以全局 `head_rev` 作为冲突条件（避免无关文件变动造成误冲突）。

`decide_server_op` 的裁决结果映射为服务端动作与 ack `outcome`（见 `merge.rs`）：

- `PUT`：
  - 服务端已是相同 `content_hash` 与 `size` 的活文件 → `AlreadyConverged`（幂等成功，不分配新版本）。
  - 服务端自 `base` 以来未变、或服务端无此活文件（不存在或墓碑）→ `Apply`（写入/覆盖原路径，或把修改版恢复到原路径）。
  - 服务端当前为同名目录（路径类型冲突）→ `RejectPathTypeConflict`（不覆盖目录）。
  - 双方都改且内容不同 → 原路径保留服务端版本，上传内容写入冲突副本 `<stem>（冲突-<device>-<hash前10位><序号>）<ext>`；客户端通过 ack 中的 `detail_path` 与 `entry` 同时保留两份并收敛基线。`processed_ops` 幂等表保证同一 `op_id` 重试不会重复生成冲突副本。
- `REMOVE`：
  - 服务端已无此活文件 → `AlreadyConverged`。
  - Space `delete_propagation = false`（`protect` 保护删除，默认）→ `RejectAndPullServer`：不删除服务端文件，ack 携带服务端版本让客户端拉回恢复本地误删。
  - `delete_propagation = true`（`propagate`）且服务端文件相对 `base` 未变 → `Apply`：服务端把文件原子 `rename` 移入 `.hoping-sync-trash/<batch_id>/<原路径>` 并写墓碑事件；客户端应用远端删除事件时同样把本机未改动副本移入本机 `.hoping-sync-trash/` 而非直接物理删除。
  - `delete_propagation = true` 但服务端文件相对 `base` 已修改 → `RejectAndPullServer`（修改优先于删除，拉回修改版）。
- Space 删除策略存在 `spaces.delete_propagation`，客户端每次 `ClientBatch` 提交都在锁内读取最新 `spaces` 行，因此 `space set-policy` 改策略下一轮立即生效。
- **外部中心删除边界**：`delete_propagation` 只约束客户端协议 `REMOVE`。服务端根目录被外部直接删除（SMB/本地 `rm`）时，服务端 watcher 走 `apply_external_changes` 把该路径写成墓碑并广播 `DELETE` 事件；客户端拉取时把本机未改动副本移入本机回收目录，本机有本地未同步修改时不直接抹除。
- 路径安全：`validate_relative_path` 拒绝 `..`、反斜杠、冒号、控制字符、`.hoping-sync-` 内部前缀、单组件超 255 字节及 Windows 保留名；`path_norm`（NFC + lowercase）唯一约束拦截大小写/规范化冲突。磁盘落盘/读取路径使用 `checked_join` **逐组件 `symlink_metadata` 检查拒绝符号链接与越界**（不是 `openat2`），并对根目录 `dev:ino` 做身份校验。

### 7.1 操作幂等 `op_id` 与文件系统副作用顺序

- **客户端 `op_id` 表示一次用户变更意图**：首次写入持久 `outbox` 时分配 `op-<UUIDv4 simple hex>`（32 位 hex）。同一 `(space_id, path)` 在 `outbox` 中仍是**同一意图**（`same_intent` 比较 `space_id, path, kind, size, hash_hex, base_kind, base_size, base_hash_hex, transfer_id`，不比较 mtime）时，扫描重复入队保留原 `op_id`，断网重连重发因此可被去重。ack 后从 `outbox` 移除，之后再次发生的修改/删除属于新意图，分配新 `op_id`，不会误命中旧 `processed_ops` 缓存。
- **重放与冲突**：按 `(client_id, op_id)` 批量查 `processed_ops`，重放不再落盘或产生新版本。普通 `AckItem` 只携带 `entry`；冲突副本的 `detail_path != request_path` 时另附原路径的 `server_entry`。`pull_server` 优先读取 `server_entry`，缺失时读取 `entry`。`ClientBatchResult.filter_json` 只在要求快照或过滤版本不匹配时携带，`SnapshotPage` 每页仍带完整规则。
- 崩溃恢复 `recover_pending_batches`（启动时与提交前触发）重放 `pending_ops` 批次日志时同样先过滤已出现在 `processed_ops` 中的 `op_id`，只补做尚未提交的 FS 动作和幂等 DB 提交，再清理日志与已消费 ingest 会话。

## 8. 错误码与真实重试行为（`crates/proto/src/error.rs`）

结构化错误体：

- Rust 内部与返回给调用方的是 `ProtocolError { code: ErrorCode, message: String, retry_after_ms: u64 }`；协议信封错误帧是 `ErrorReply { code: u32, message: String, retry_after_ms: u64 }`（`ServerPayload::Error`）。线上部分内部错误（如文件变化导致整轮失败）也通过断连/错误字符串在客户端 `run_loop` 捕获重试。

`ErrorCode` 枚举值与 `retryable()` 分类：

- `RetryableNetwork=1`、`RateLimited=2`、`SpaceBusyTransient=4`、`BatchStale=13`：`ErrorCode::retryable()` 返回 `true`。
- 其余码：`AuthFailed=3`、`PermissionDenied=5`、`PathInvalid=6`、`CursorTooOld=7`、`FilterMismatch=8`、`ConflictReload=9`、`InsufficientSpace=10`、`SourceChanged=11`、`VersionIncompatible=12`、`InvalidFrame=14`（未知数值 `from_code` 也映射为 `InvalidFrame`）。

**实际客户端循环行为**（以 `client-engine` 代码为准）：

- `run_loop` 每轮执行 `sync_once_sync()`。若返回 `Err`，把 `backoff_ms` 从 `500` 起翻倍退避（500 → 1000 → 2000 → …，**上限 30,000 ms，没有随机 jitter**，睡眠期间可被 `shutdown` 立即打断），成功后 `backoff_ms` 重置为 500 并重试整轮。部分可重试码若返回给循环同样走这套整轮退避，没有按码细分 `retry_after_ms` 调度器。
- **SourceChanged 的实际表现**：上传前/上传中或扫描后复核发现源文件 `(size, mtime_ns)` 在读取期间变化时，当前这轮 `sync_once` 返回错误，按上述退避进入下一轮，下一轮全量扫描重新读取最新内容（不会“只标脏单文件且不中断当前轮其余提交”地继续本轮后半段）。
- **游标与过滤快照恢复**：`ClientBatch` 的 `filter_version` 与服务端 `space.filter_version` 不一致时，服务端直接回 `ClientBatchResult { ack: None, need_snapshot: true, filter_version, filter_json, ... }`（不执行本批操作）。游标越界、日志裁剪导致缺失或增量不连续时回退快照。正常拉取按约 2,500,000 字节预算（含 ack）返回连续事件，不因跨度超过 50,000 版本强制快照。1.2 客户端固定首页 head，以空 ops 续页，逐条验证 rev 后仅处理每条路径的最终状态；未收齐、无进展或过滤版本改变时不提交游标，改走快照。
- **旧客户端分页**：协商次版本低于 2 时，服务端在同一读事务检查未到末页的路径。若本页有路径的当前版本高于页末游标，就清空本页事件并返回 `need_snapshot`，避免逐页落地时索取已覆盖内容；否则按原顺序续页，不跳号。旧版 `run` 下一轮自动对齐；独立的旧版 `sync-once` 进程不保留快照请求，需改用 `run` 或升级。

## 9. 网络会话与持久循环

### 9.1 传输加密与客户端认证

- 线上底层是 **TLS 1.3（`rustls` + `ring`）over TCP**（`serve_tcp` 监听 TCP socket），默认地址 `0.0.0.0:8443`。不是 QUIC，也未接入 mTLS。
- 服务端 `init` 生成私有根 CA 与服务器证书（SAN 固定为 `hoping-sync-server`）。客户端用 `bundle.ca_pem` 构建只信任该 CA 的 `RootCertStore`，并用固定域名 `hoping-sync-server` 做 TLS ServerName 校验（因此客户端连任意 IP / Tailscale 地址都无需 IP SAN）。bundle 里的 `ca_sha256` 字段只是签发时输出供人工核对的摘要，客户端代码不单独读取校验它，实际信任锚就是钉住的 `ca_pem` 证书本身。
- 本地索引中的空间键 `space_key` 为 `"ca-{CA证书DER的SHA256十六进制}#{Welcome.space_id}"`，与连接使用的 IP/端口解耦：同一服务端数据目录（同一 `ca.pem` 与 `space_id`）在公网 IP、内网 IP、Tailscale 等地址之间切换时复用同一本地游标、`base_entries`、`local_entries` 和 `outbox`。旧格式 `"{server_addr}#{space_id}"` 的本地 Space 会在以该地址实际 TLS 握手成功后原子迁移到规范键（校验本机根目录标识一致后，游标/base 同源更新，`outbox` 的 `space_id` 行字段、JSON 内 `space_id` 及由 `space_key` 派生的 `transfer_id` 同步改写并保留原 `op_id`）；仅迁移本次实际连上的地址对应旧键，其他历史地址遗留行保持隔离且不会被当前批次读取。本机根目录身份 `local_identity` 存于客户端 `spaces_state.root_identity`：macOS 为 `macvol:<卷UUID十六进制>:<ino>`（通过 `getattrlist(ATTR_VOL_UUID)` 获取，避免重启后 `st_dev` 动态变化导致误判；获取失败回退 `dev:ino`），其他 Unix 为 `dev:ino`，Windows 为 `win:<创建时间ns>`。macOS 下旧版 `dev:ino` 记录在 `ino` 一致时视为同一目录并自动改写为新格式；若同一 `data_dir` 绑定的本机目录被换成另一个挂载/目录（或卷 UUID / inode 不一致），会报「本机同步目录标识已变化」拒绝继续。
- 连接候选顺序为：上次成功连接且仍在 bundle 候选列表中的地址优先，其次是 bundle 的 `server_addr`，再依次是 `server_addrs`（去重）；所有上传/下载辅助流在主会话选定可用地址后沿用该地址（失败时也可回退候选列表）。客户端 `run_round` 读取 outbox 与清理陈旧 outbox 均严格限定当前 `space_key`，不会把同一 `client_index.sqlite3` 中其他服务器或旧 IP 遗留队列混入同一 `ClientBatch`。
- 管理员用 `client invite` 签发令牌（`hs1_...`），服务端数据库只保存令牌的 BLAKE3 哈希及对应的 `space_id`、`device_name`、`client_id` 和吊销标记。令牌在加密通道内的 `Hello.auth_token` 提交；服务端校验后把该令牌的 `client_id` 作为权威身份返回在 `Welcome.client_id`（覆盖客户端自报 `client_id`），`device_name` 同样以签发记录为准用于冲突副本命名。`changes` 事件记录 `origin_client = client_id`；下发 `EventOp` 时额外携带 `origin_device`（tag 7，由 `origin_client` 关联 `clients.device_name` 得到，服务端外部写入为空），供客户端展示具体操作来源。
- `client revoke --client-id <id>` 把令牌标记吊销，**新连接握手立即失败**；已建立的持久 TLS 连接不主动断开，直到客户端因网络/空闲策略自行断开重连或服务端重启。

### 9.2 持久连接上的消息状态机

连接建立后发送 `Hello` → 收 `Welcome`（握手内完成 TLS、版本协商、令牌鉴权、Space 匹配与 `filter_version` 同步）。随后一轮 `sync_once` 按固定顺序执行：

1. （`session.need_snapshot` 或本地未初始化基线时）`GetSnapshot` → 服务端在单个 SQLite 一致性读事务中取 `(head_rev, entries)`，按路径游标流式查询，每页最多 1,000 条并限制编码字节数，通过容量为 2 的通道回 `SnapshotPage`（最后一页 `done = true`）。客户端据此做快照三方对齐（本机基线、服务端快照、本地扫描）。
2. 有待上传项时发 `PrepareUploads { items: [PrepareItem { transfer_id, path, size, mtime_ns, content_hash, block_hashes }] }` → 服务端回 `PreparedUploads`（每项含缺失区间 `missing_ranges` 与 `skip_upload`）。
   - 目标路径已是相同 `size + content_hash` 活文件：`skip_upload = true`，客户端不发字节，`reused_bytes += size`。
   - 否则在 `.hoping-sync-stage-srv/<transfer_id>.part` 准备稀疏暂存并打开/复用 `ingest_sessions`（`prepare_ingest_batch` 单事务批量处理；≥4 MiB 且带 `block_hashes` 时可在服务端预填未变叶，见第 10 节）。
   - 返回的 `missing_ranges` 是扁平 `[start, end)` 列表，客户端只上传这些区间对应的叶数据。
3. 客户端按缺失区间连续发送 `UploadChunk { transfer_id, offset, data }`（无逐块确认响应）；整文件缺失的小文件在服务端声明 `CAP_ZSTD_SMALL` 时改由 `SmallPackUpload` 帧承载。本批结束后发 `FinishUploads { transfer_ids }` → 服务端逐叶写盘、校验并回 `UploadsFinished`。
   - 多流并发上传时：支持 `CAP_PARALLEL_UPLOAD` 的双方先在主连接做一次统一 `PrepareUploads`（此时已完成差分/秒传计算与 `missing_ranges` 分配），`PreparedUploads.upload_id` 标识该批共享上传会话。小文件按 LPT 分组，单个大文件的缺失区间可拆到多条连接；辅助连接完成 `Hello` 后发送 `JoinUpload { upload_id }`，只向共享暂存写各自区间，不再重复执行完整准备。主连接也发送自己分到的区间，随后统一发送 `FinishUploads` 并等待全部写入、校验和刷盘完成，再发送 `ClientBatch` 提交。共享批次按客户端身份和 Space 隔离，辅助流异常不会提前提交半成品，失败项留在 `outbox` 下轮重试。旧端缺少该能力时，辅助连接仍先对本组发送 `PrepareUploads` 再发块与 `FinishUploads`，保持原有状态机。
4. `ClientBatch { client_cursor, filter_version, ops, wait_ms }`（可为空 `ops` 用于纯拉取/长轮询）→ 空操作先在只读事务内检查遗留日志、过滤版本、head、保留下界并读取事件；有遗留日志时退回锁内恢复。非空提交在**该 Space 短提交锁**内依次：
   - 重读 `space` 并校验 `filter_version`（不一致直接回 `need_snapshot = true`，`ack = None`）；
   - 恢复崩溃遗留批次（重放前先过滤 `processed_ops`）；
   - 查 `processed_ops` 剔除已处理 `op_id` → `plan_client_batch` 三方裁决 → 非空计划写 `pending_ops` 恢复日志；
   - `apply_batch_fs`：暂存文件 `rename` 原子落盘（覆盖走 rename 替换）、`mkdir`（并发 `AlreadyExists` 复查非链接目录后继续）、删除项移入 `.hoping-sync-trash/<batch_id>/`；
   - `commit_planned` 单事务更新 `entries`（路径 `entry_rev` CAS）、写 `changes` 与 `processed_ops`、推进 `head_rev`；
   - 清理已消费 `ingest` 会话与 `pending_ops` 日志，释放锁并触发 `commit_signal` 唤醒长轮询；
   - 回 `ClientBatchResult { ack, events, head_rev, need_snapshot, filter_version, filter_json }`。
5. 需要下载的事件文件通过 `DownloadFiles`（非空列表）拉取：服务端预检路径安全与普通文件属性（校验阶段只用 `metadata` 不长期持有文件句柄，发送循环内再逐个 `File::open`）后按顺序回 `DownloadFileStart` → `DownloadChunk*` → `DownloadFileEnd`。
   - **字段与范围语义**：`DownloadItem { path, expected_hash, mtime_ns, offset (tag 4), length (tag 5) }`、`DownloadFileStart { ..., offset (tag 6) }`。`offset = 0, length = 0` 表示整文件（旧客户端默认值，行为完全不变），服务端要求 `offset <= size` 且 `end = (length == 0 ? size : offset + length)` 满足 `end <= size` 且无 `u64` 溢出；非零 `offset` 搭配 `length == 0` 会被服务端拒绝（只有 `offset = 0, length = 0` 表示整文件）。`DownloadChunk.offset` 始终是文件内的绝对字节偏移。
   - **`DownloadFileEnd.content_hash` 语义**：整文件请求（`offset == 0 && length == 0`）返回 `expected_hash`（协议内容哈希）；范围请求返回服务端**实际发送的范围字节**的普通 BLAKE3 摘要，客户端边收边算并核对。
   - **客户端范围下载与断点续传（`CAP_RANGE_DOWNLOAD`）**：`session.server_caps` 含 `CAP_RANGE_DOWNLOAD` 时启用；否则回退到原有的按文件整文件下载路径。启用时 ≤ 32 MiB 的文件作为单范围下载到按 `(path, hash)` 命名的临时文件 `dl-one-<path_tag12>-<hash16>.part` 并用 `ContentHasher`（空文件核对空叶内容哈希）核对完整内容哈希，同时核对单范围响应 `DownloadFileEnd` 的原始字节 BLAKE3 摘要；小文件按大小降序切批后进入共享批次队列，由 `transfer_streams` 条流动态领取。支持 `CAP_ZSTD_SMALL_DOWNLOAD` 时，单文件 ≤256 KiB、单包 ≤32 项且原始载荷 ≤2 MiB 的小文件通过 `DownloadPack` 请求；服务端用 zstd level 1 压缩，压缩无收益时返回原始载荷，客户端按声明尺寸限制解压并逐文件核对内容哈希，不满足条件或缺少能力时仍走 `DownloadFiles`。每批**最多 32 个文件或 8 MiB（超预算单文件独立成批）合并为一次多 item `DownloadFiles` 请求**串流接收，且同一条连接上流水线预发后续批次（窗口最多 8 批、常规在途字节预算 16 MiB、至少保留 2 批在途；服务端按顺序回包、每批 `index` 从 0 起，客户端按在途批队列顺序消费）。单条流发生发送/接收/校验错误时立即废弃该流（绝不复用残留未读帧的 TLS 流），把当前批未完成项与已预发未读批的项归还共享队列重试，健康流继续领取任务。多文件批次尚未开始接收就预检失败时，二分重排以隔离问题项；未开始的同伴不计次。单文件失败最多重试 3 次（共 4 次尝试）后计入本轮失败，主会话流出错时换用新干净连接并在结束时替换回 `session_framed`（无法提供干净替换则本轮失败并由外层丢弃 session）；下载小文件单帧超时 60s，TCP connect 与 TLS 握手超时各 15s，Hello/Welcome 超时 30s。全局下载限速 `download_limit_kbps`（1 kbps = 125 B/s，GCRA 时隙预约模型：共享一条 `next_time` 时间游标，下次读块前按预期块大小预约 `[start, start+incr)` 时隙并睡到 `start`，各流时隙互不重叠，`now >= next_time` 即链路自然慢于限速时不额外 sleep；多流共享同一预算，0 不限）同时作用于小文件、范围、压缩包与回退整文件下载；失败轮保留已验证的小文件临时件。Unix 上同一引擎最多记住 20,000 个已刷盘暂存，目标哈希、大小、修改时间、设备号、inode 与 ctime 均匹配时免重复哈希；缓存未命中、重启或非 Unix 平台重新核验内容后才复用（进度计数包含已复用暂存，`bytes_downloaded` 仍只计真实网络字节）。
   - **本地复用与目标叶清单**：下载前先按 `(size, content_hash)` 查找同内容本地活文件，独立克隆或复制到暂存并校验完整哈希；命中时文件载荷为 0，不建立硬链接，修改任一副本互不影响。支持 `CAP_DOWNLOAD_BLOCKS` 且目标文件的 1 MiB 叶清单足够小时，客户端用 `GetBlocks` 获取叶哈希，用同路径旧版本在相同偏移填充未变块，仅下载缺失区间；旧文件损坏、清单过大或缺少能力时回退完整范围下载。
   - **大文件范围与续传清单**：> 32 MiB 的文件按 32 MiB 切分，共用预分配的 `.hoping-sync-stage/dl-ranged-<path_tag12>-<hash16>.part`。每连接按序预发最多 4 批、合计不超过 256 MiB，每批限同一文件、最多 8 项和 64 MiB。批内 `index` 从 0 起，按 FIFO 接收并检查路径、偏移、大小、范围摘要及整文件哈希。Unix 用 `write_at`、Windows 用 `seek_write` 按位置写入，避免多连接共享 seek 光标，边下边增量计算 1 MiB 叶哈希。每完成一个范围把该范围的叶哈希列表写入旁边的 `dl-ranged-*.part.ranges.json`：前 4 条及 2 的幂次位置写完整 JSON 检查点，其余追加到 `.log`；加载时兼容旧 JSON 并忽略损坏的日志尾部。下轮续传时只信任清单中且磁盘字节重算叶哈希与记录一致的区间，不一致的从清单剔除并落盘，未记录的残缺区间整段重下。
   - **统一落盘与校验**：已校验文件通过有界队列交给独立刷盘线程，网络线程可继续接收；所有刷盘线程完成后统一放置文件并保留逐文件 `sync_all`。大文件缺失范围通过共享队列分给 `transfer_streams`（1–8）条独立 TLS 连接。断流时保留已记入清单的范围，未完成范围归还队列并在本轮重连，只有出错的范围计次；帧边界干净、Space、客户端身份和能力均一致的辅助连接可复用，否则淘汰。每个文件的全部范围叶哈希在内存中按顺序拼成完整叶列表，用 `content_hash_from_leaves` 核对 `task.hash`；不符则删除该暂存文件与清单防止坏缓存死循环。**本轮所有任务全部验证通过之前，不把任何文件移入同步根目录**；全部通过后才统一设置 mtime 并 `rename` 到目标路径、删除清单。全部所需下载与 ack 对齐处理成功后才在一个本地 SQLite 事务中提交 `base_entries` / `local_entries` 并推进 `last_server_rev`；失败不推进游标，下轮按事件与哈希幂等重放；7 天未动的无主 `dl-ranged-*` / `dl-one-*` 暂存文件会被自动清扫。

### 9.3 常驻循环 `run_loop` 与空长轮询（最终语义）

`ClientEngine::run_loop_with` 的结构为「**正常同步轮 `sync_once_sync`（内部发 `ClientBatch` 恒带 `wait_ms = 0`）→ 成功后进入一轮独立纯空长轮询**」：

- 每轮 `sync_once_sync` 绝不被服务端长轮询挂起，完整执行 outbox 上传、事件拉取、下载和基线/游标提交，并向 `on_round` 回调汇报真实 `SyncReport`。
- 成功后若 `long_poll_ms > 0`（引擎层再钳制 `min(long_poll_ms, 25_000)`；桌面「长轮询挂起上限」默认 `2000` ms、UI 允许 100–15,000 ms；无头 `run --poll-ms` 默认 `1000` ms，加载配置时把 `long_poll_ms` 钳制到 50–15,000，`--poll-ms 0` 表示关闭长轮询、改用纯定时轮询），调用 `idle_long_poll_sync`：
  - 复用或建立当前 `session` 的 TLS 连接，取本地 `last_server_rev` 和 `session.filter_version`，发送一个 `ops` 为空的 `ClientBatch` 并带 `wait_ms`。
  - 服务端对 `wait_ms > 0` 的空批次订阅 `commit_signal`（订阅先于 `head_rev` 检查，不漏唤醒）并 `select!` 等待：任一客户端提交或服务端外部 watcher 提交推进 `head_rev`、或达到 `wait_ms` 超时、或客户端连接断开，都会结束挂起。挂起期间只以可取消的单字节读取监听对端；EOF、读错误或任何意外数据均结束连接。超时或提交唤醒不会丢失半帧。服务端 TCP keepalive 空闲时间设为 60 秒，支持时探测间隔 15 秒，实际断开时间由系统决定。
  - 客户端 `idle_long_poll_sync` 在 `timeout(wait_ms + 5000 ms)` 内 `select!` 四路：服务端响应帧、本地 watcher `wakeup.notified()`、停止信号 `shutdown_rx.changed()`、超时。
  - 若**完整收到一帧服务端响应**：保留当前 TLS 连接在 `session_slot` 中，并把响应缓存到 `Session.polled`；下一轮只有游标未变且期间没有本机提交时才直接消费缓存的 ack/events，否则丢弃缓存并按当前游标重新请求，避免重复拉取，也不漏掉本机操作产生的响应。
  - 若是本地 watcher 唤醒、收到停止信号、超时或连接错误：直接丢弃当前 TLS 连接（`session_slot = None`，避免取消 `recv` 留下半帧破坏帧边界）。本地唤醒/超时后下一轮立即开始；停止信号则在循环顶部立即退出。
- `long_poll_ms == 0` 时退化为纯定时轮询，间隔 `max(poll_interval_ms, 50)` ms（无头 `sync-once` 只跑单轮不进入循环）。
- 本机 `notify` 监听只在 `run_loop_with` 中懒启动（`sync_once` / 桌面只读预览不启动本地 watcher）：约 40ms 检查一次待处理状态、静默 120ms 去抖触发一次唤醒，忽略 `.hoping-sync-` 路径；事件积压时按节拍触发而不是无限攒事件。监听器收集变更路径，正常轮优先做增量扫描；首次、监听失效、事件溢出、过滤规则变化或超过 60 秒时完整扫描核对。手动 `sync_once` 始终完整检查，监听仍只是加速器，远端事件和定期全量扫描共同保证正确性。
- 桌面卡片 `summary` 只在非空闲轮（有上传/下载/删除/冲突等）或首次同步时更新，不被随后的空轮覆盖成 0。临时进度只用于内存展示；持久化字段不变的空闲轮不写任务库，不刷新更新时间。暂停后迟到的进度不会覆盖停止状态；错误信息记入卡片状态 `连接/同步重试中：...` / `同步失败：...`。

### 9.4 服务端目录外部修改监听与自写抑制

服务端为每个 Space 启动递归 `notify` 监听，并在启动时先做一次全量核对覆盖停机期间的外部修改：

- 忽略 `.hoping-sync-` 内部目录和 Space 过滤规则排除项；目录纯 mtime 元数据事件忽略。
- 忽略全部 `EventKind::Access(_)` 事件（`notify` 在 Linux 默认监听 `IN_OPEN`，不排除会导致 `hash_stable` 自己 `File::open` 触发下一轮 `pending` 无限自反馈哈希）；保留 Create/Modify/Remove 与文件元数据变更。
- 去抖窗口 120ms，持续写入最多积压 1s 强制出一批；事件通道溢出或 `notify` 报告 `need_rescan` 时触发整根重扫。空闲时每 5 分钟兜底核对，扫描出错 5 秒后重扫。核验失败的路径单独退避，其他已到期路径继续处理。
- 自写抑制按 Space 隔离，用**预期状态比对**：协议提交在 FS 操作前记录目标路径预期的 `(ino, size, mtime_ns)` 或删除项的 `Absent`（TTL 30s）。去抖扫描时对比实际磁盘 `stat` 状态，相符才跳过。父目录事件合并子路径时逐文件比对，不会把外部并发写入误判为自写而漏掉。
- 外部变更按脏路径子树归并扫描，使用只读连接查询基线，与 `entries` 缓存的 `(size, mtime_ns)` 比对复用哈希，仅对新/变文件流式算 BLAKE3；算哈希前后校验 `size/mtime_ns` 不变，写库前在 Space 短锁内排除待恢复日志，批量复核路径版本并再次 `stat`。有遗留日志时推迟核对，不把恢复中的文件误记为外部修改。根目录 `dev:ino` 与 Space 创建时记录不一致（根被替换/挂载切换）时跳过提交，绝不把根目录缺失误判为全量删除。
- `apply_external_changes` 在单事务内跳过内容/大小未变的 upsert 和本就不存在/已墓碑的 delete，因此重复或冗余 watcher 事件不生成重复版本日志；只有真实变更才推进 `head_rev` 并触发 `commit_signal` 唤醒长轮询。

## 10. 块级差分、整文件秒传与多流并发

在不改变文件 `content_hash` 规范的前提下，上传准备阶段支持服务端本地块复用：

- **`PrepareItem.block_hashes`（tag 6）**：仅当本地基线为文件、上传大小 ≥ 4 MiB 且清单 ≤ 1.5 MiB 时，客户端尝试发送每个 1 MiB 叶的 32 字节 BLAKE3 哈希紧凑拼接。新建文件不发清单。服务端校验叶数等于 `expected_leaves(size)` 且由叶列表算出的外层哈希等于 `content_hash` 后才使用。
- **跨路径 / 跨客户端整文件秒传**：仅对 `received_bytes == 0` 的全新会话，若 `entries` 中已有同 `size` 且同 `content_hash` 的其他活文件，服务端通过 `clone_or_copy_file` 将基准文件克隆到暂存 `.part`：优先使用写时复制克隆（macOS `clonefile`、Linux `FICLONE` ioctl，零数据拷贝且 inode 独立，不使用硬链接以免 `set_times` 污染源文件 mtime），不支持 CoW 时回退 4 MiB 缓冲顺序复制并原子 `rename` 替换临时文件。成功预填只登记一行 `(0, expected_size)` 到 `ingest_ranges`，不写逐叶 `ingest_chunks`，在 `FinishUploads` 阶段读取暂存文件校验完整哈希并回填 `file_blocks`。命中时文件载荷为 0 字节，非全新会话按 `missing_ranges` 续传或收尾。
- **准备阶段锁粒度**：批量查询路径、创建或核对会话并登记归属后，释放 Space 锁执行克隆、复制和预填。每组最多 64 项，需登记预填或续传时回锁，在 `apply_ingest_prefills` 单事务内复核会话及基准版本、登记有效区间并返回缺失范围。所有项均为未命中预填的新会话时直接返回待传范围。
- **大文件固定叶块差分**：客户端发送了 `block_hashes` 且目标路径在服务端已有旧版本活文件时，服务端比较旧文件叶哈希与新文件 `block_hashes`（旧文件叶哈希缓存在 `file_blocks` 表，以基准 `content_hash` 为键；首次读取基准时校验其读前/读后 `size/mtime_ns` 不变且总哈希与索引一致；定期清理不再对应活文件的孤儿缓存），把相同下标的未变叶通过 `verified_copy_leaves` 按连续区段从同一基准句柄位置读写（每段至多 4 MiB），逐叶核验实际字节后写入稀疏暂存。客户端只收到变化叶的 `missing_ranges` 并仅上传这些字节。
  - 预填叶哈希来自服务端写暂存时实际验证过的内存字节，绝不直接采信客户端或缓存哈希；`FinishUploads` 再由 `ingest_chunks` 的已验证叶哈希算总哈希核对。
  - `apply_ingest_prefills` 只允许写入 `received_bytes == 0`（尚无任何区间记录）的全新会话，防止覆盖已有续传进度。预填完成后未变区间已进入 `ingest_ranges`，若后续中断重连，缺失区间仍只含未上传的变化块。基准文件读取/校验异常或预填写入失败时在不写预填记录的前提下退回常规区间上传（返回当前缺失区间，不导致整批 `PrepareUploads` 失败）。
  - 当前差分为**固定 1 MiB 偏移**：对文件头插入导致后续内容整体偏移的场景命中率有限（FastCDC 可变长分块列为后续增强）。
- **复用指标**：`SyncReport.reused_bytes` 累加 `skip_upload` 免传整文件字节与差分免传未变叶字节（`size - needed`）。桌面卡片摘要格式为 `上传 {} · 下载 {} · 删除保护/回收 {} · 冲突 {} · 实际上传 {} · 下载字节 {} · 版本 {}`，当 `reused_bytes > 0` 时末尾追加 ` · 本地复用省传 {} 字节`。
- **多流分组原则**：客户端 `transfer_streams` 默认 4、钳制 1–8。协商 `CAP_PARALLEL_UPLOAD` 后，小文件仍按 LPT 分组，单个大文件的缺失区间按 32 MiB 互斥分配到多条连接，共享一个上传批次并由主连接统一 `FinishUploads`，避免并发收尾竞态；旧端回退为按文件独占连接。小文件下载按大小降序切批后进入共享队列动态领取，避免静态分组中单条慢流拖住整组或出错后整组剩余批次被放弃。
- **单批规模**：`MAX_BATCH_OPS`（2000，定义在 `crates/proto`）是服务端接受的单个 `ClientBatch` 操作数上限，客户端取有序前缀时还按 3 MiB 预算估算确认开销，逐项预留路径字节数的 4 倍、操作 ID 字节数和 768 字节余量；准备请求另按编码长度限批。长路径或大叶清单可能提前分批，旧客户端仍受 4 MiB 帧上限约束。
- **变更日志保留与游标保护**：每个空间记录 `min_change_rev`，即变更日志中仍保留的最早版本号（初始为 0，表示日志完整）。服务端每小时执行一次保留期清理：按 Space 和版本主键顺扫，遇到首个未满 30 天的事件即停止，因此删除的总是日志开头的连续一段，保留下来的事件不会出现空洞；每次最多删除 5000 条、每批一个事务，并在同一事务内把 `min_change_rev` 推进到剩余最早事件的版本号；该值不会超过当前 `head_rev`。客户端发来的 `client_cursor` 小于 `min_change_rev` 时，服务端返回 `need_snapshot = true`，客户端通过快照重新对齐，因此不会漏掉已裁剪的变更。已处理操作记录同样保留 30 天，按时间索引分批取键删除。连续清理批次在锁外短暂停顿，让前台写入有机会执行。
- **墓碑和块缓存**：跳过待恢复的 Space，只删除 `entry_rev < min_change_rev` 的墓碑。按 `(content_hash, block_index)` 翻页清理孤立 `file_blocks`，缓存缺失可重新计算。
- **回收目录**： `.hoping-sync-trash` 以批次为单位清理：批次目录自身的修改时间（即服务端创建它执行删除的时刻）早于 `tombstone_ttl_secs`（默认 30 天，为 0 时不清理）时，该批次被删除。不使用其中文件的修改时间——文件移入时保留内容原来的修改时间，且时间来自客户端，可能不代表删除时刻。有待恢复日志时跳过该空间。持有 Space 提交锁时将过期批次改名为 `.deleting-` 前缀，释放锁后再递归删除；每轮每个空间最多删除 200 个批次，超出部分留到下一轮；不跟随符号链接。

## 11. 桌面集成、日志与托盘

桌面端双向任务由 `src/remote_tasks.rs` 的 `RemoteTasks` 管理：每个启用且自动运行的任务有独立 OS 工作线程，内部跑 2 worker 的 multi-thread Tokio runtime 驱动 `ClientEngine`；工作线程通过 `WorkerEvent` 回传预览或每轮 `SyncReport`，由 `drain()` 合并到内存状态并持久化到 `server_tasks` 与 `sync_log`。

- `server_tasks` 表只存 `bundle_path`（注册文件路径）等配置和状态，**不存 `auth_token`**；前端查询的 `RemoteTaskStatus` JSON 也不含令牌。令牌在每次 `engine_config` 构造和连接时从 `bundle_path` 读取。
- 首次创建或修改本机目录后，任务 `initialized = false`，必须先执行只读预览：调用 `ClientEngine::preview_migration`（只连接 `Hello` + `GetSnapshot` + 本地扫描，不调用 `PrepareUploads`、不写暂存、不修改任何本地或服务端文件）。预览把两端同名不同内容计为“冲突保留两份”，与首次同步 `base_kind = 0` 触发服务端冲突副本规则一致。确认预览后执行首次同步，成功才把 `initialized` 置 `true` 并开启自动循环。预览样本明细最多 200 条，统计数量覆盖全部路径。
- 本机目录不能与任何其他已保存双向任务的本机目录相同或互相包含；保存时拒绝文件系统根目录。普通「移除任务」只删除 `server_tasks` 行与本机索引目录，不修改两端同步文件。
- **文件事件明细与删除计数**：`SyncReport.items` 记录 `up`（上传提交成功）、`down`（下载完成）、`del_up`（本机删除返回 `outcome="deleted"`）与 `del_down`（远端删除在本机生效）。每项 `SyncFileItem` 含 `path`、`size`、`direction` 以及 `rev`（对应 `entry_rev` 或删除事件 `rev` / 快照版本）和 `source`（来源标签：本机设备名、远端设备名（旧服务端未下发 `origin_device` 时回退为 `origin_client` 或 `其他设备`）、`服务端`、`服务端外部写入`、`服务端恢复`、`冲突副本`、`服务端快照`）。`report.deleted_files` 统计 `del_up` 与 `del_down` 总数，摘要标签为「删除 N」；`protect` 拒绝删除后 `pull_server` 拉回文件计为下载。服务端批次响应中的 `events` 可能包含本批次刚写入的事件，客户端事件循环先推进连续游标 `cursor`，再对 `event.origin_client == session.server_client_id`（取 `Welcome.client_id`，即服务端令牌身份）的事件跳过重复处理，避免同一删除被 ack 与事件计两次。
- **最近记录与同步日志**：`merge_recent_files` 把每轮 `report.items` 逆序后并入 `recent_files` 头部（记录写入时间 `time` 及透传 `rev`、`source`，三个字段均有 `#[serde(default)]` 兼容旧库 JSON），截断保留最新 100 条（`RECENT_FILES_LIMIT = 100`），空闲轮不动它。前端按 `recentViewState`（每个任务记录 `count`/`scrollTop`/`scrollLeft`）把最近记录渲染为固定表头 + 双表并排结构：外层 `.srvRecent` `overflow: hidden` 限高 360px，表头在滚动区外始终固定；中间 `.srvRecentBody` 统一纵向滚动（`overflow-y: auto; overflow-x: hidden`），内部左侧 `.srvRecentPathScroll` 包裹单列路径表（`width: max-content; min-width: 100%`，`white-space: nowrap` 不省略截断）独占横向滚动，右侧固定宽（共 430px）的 `.rtMetaTable` 按 `table-layout: fixed` 渲染时间、来源、大小、操作 4 列（不显示版本列，最新版本号见上方摘要行）不参与横向滚动（来源列超出宽度省略、悬浮提示全名）。路径横向滚动时通过 `transform: translateX(-scrollLeft)` 使表头文字跟随平移（避免表头裁剪容器宽度差导致 `scrollLeft` 被钳制不同步）。右侧 4 列支持手动调宽：表头各列左缘有 `.rtColResizer.left`（「操作」列另有 `.rtColResizer.right`）拖拽手柄，拖动只改右侧列的 px 宽度并同步所有 `.rtMetaTable` 的 `<col>` 与表格总宽，文件路径区靠 flex 自动吸收剩余宽度（至少保留 96px，各列有 min/max 钳制）；宽度共享存于 `recentMetaWidths` 并持久化到 `localStorage`（键 `recentMetaColWidthsV1`），双击手柄恢复该列默认宽；默认 `count = 20`，`.srvRecentBody` 滚动接近底部（距底 48px 内）时 `count` 每次加 20 直到不超过已保存条数，「加载更多」提示放在两表之外的 `.srvRecentMore` 避免左右行数错位。轮询重建 DOM 后用 `requestAnimationFrame` 恢复纵向与路径横向滚动位置。`main` 去掉 `max-width` 居中限宽，外侧上下左右内边距统一缩小为 `14px`（与 `header` 的 `padding: 14px 4%` 纵向留白一致）。`report.deleted_files` 参与 `non_idle` 判断，因此纯删除轮会更新卡片摘要并写入 `sync_log`（标签 `双向同步 · <任务名>`）。`insert_log` 把 `report.messages`（含删除与冲突路径，每轮前 50 条）附加到摘要后，按字符边界截断到 1024 字节。`sync_log` 由触发器保留最近 200 条。
- **启动恢复与版本号**：`stop_all()` 在管理器锁内设置退出状态、发停止信号、递增任务代次并取走句柄，释放锁后 `join`，再回锁调用 `finish_stop()` 清理运行态。退出不改变 `enabled`，所以用户主动暂停的任务在数据库中仍是 `enabled=false`，自动任务仍为 `enabled=true`；下次 `RemoteTasks::open()` 对 `enabled=true` 的任务自动调用 `spawn_worker(id, true)` 恢复自动循环。界面标题下的版本号通过 `app_version` Tauri 命令返回 `CARGO_PKG_VERSION` 拼接。
- **托盘菜单**：`src/main.rs` 中托盘 `"now"`（立即同步全部已启用双向任务）和 `"pause"`（暂停全部双向任务）调用 `RemoteTasks::all(action)`。`all("pause")` 对启用或运行中的任务执行 `pause`；`all("now")` 对已初始化且未运行的任务按 `job.auto` 执行 `start` 或 `once`（已运行中的任务不重复启动）。托盘线程每 400ms 读取任务状态更新「已启用 N · 处理中 M」与最多 5 条活动任务标签。托盘 `"quit"` 设置 `AppState.quitting`，监控线程检测到后按上述流程停止全部工作线程，再保存窗口状态并退出进程。

## 12. 当前限制与未实现项汇总（如实清单）

以下能力在当前代码中**未实现**，不要误读前文中的预留常量或字段：

1. 无 `.hoping-sync-versions` 历史版本归档：覆盖直接原子替换，只保留冲突副本和删除回收目录。
2. 服务端有保留期清理（见第 10 节），不是历史版本备份。回收批次过期后无法由该目录找回；客户端 `.hoping-sync-trash` 需自行管理。超过 24 小时的无主上传暂存另有定期清理。
3. 令牌 bundle 明文落盘（依赖文件权限 0600 保管）；无 mTLS 客户端证书；令牌吊销不主动踢掉已建立连接。
4. 传输仅 TLS 1.3 over TCP，无 QUIC / 多路复用单连接多流；多流靠多条独立 TCP/TLS 连接。
5. 差分是固定 1 MiB 偏移（非 FastCDC），文件头插入导致整体偏移时命中率有限。
6. 下载复用需要本地已有同内容文件或同路径旧版本；全新环境仍需传输完整文件，压缩下载也只对可压缩的小文件有收益。
7. Space 过滤只能在 `space add --filter-json` 设置，没有事后更新过滤规则的 CLI 子命令（也没有桌面 Space 过滤编辑 UI）；桌面任务设备名来自 bundle（`--device` 指定），不能单独在桌面表单改 Space 设备名。
8. 尚无 failpoint 断电/崩溃注入测试矩阵；CI 已覆盖 x86_64 musl 静态构建与 Docker amd64 镜像 E2E，未覆盖 aarch64 musl 交叉、`--musl-both`、`buildx --push` 多架构推送、ARM64 实机与 Windows 桌面实机。
