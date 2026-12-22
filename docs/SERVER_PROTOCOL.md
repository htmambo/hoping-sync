# hoping-sync 服务端同步协议与命名规范

本文描述新引擎（`hoping-sync-client` ↔ `hoping-sync-server`）的协议契约与当前分支已实现范围。旧 rsync/NAS Agent 协议（`agent/` 与 `endpoint.sh`）继续独立演进，直到旧任务迁移完成。

## 1. 产品与包命名

| 角色 | 包名 / 二进制名 | 说明 |
| --- | --- | --- |
| 仓库 / 工作区 | `hoping-sync` | 根目录即工作区根，仓库名保持不变 |
| 客户端 | `hoping-sync-client` | 根 Cargo 包；默认 feature `gui` 产出 Tauri 桌面二进制 `hoping-sync-client`；`--no-default-features` 产出无 GUI/WebKit 依赖的同名无头二进制 |
| 服务端 | `hoping-sync-server` | 位于 `crates/server`，产出 `hoping-sync-server` 二进制与服务端库 `hoping_sync_server` |
| 共享协议 | `hoping-sync-proto` | `crates/proto`，Protobuf 消息、帧编解码、版本协商与错误码 |
| 核心算法与存储 | `hoping-sync-core` | `crates/core`，BLAKE3 哈希、区间集合、路径规则、三方合并与两端 SQLite 存储 |
| 字节流传输 | `hoping-sync-net` | `crates/net`，跨传输帧流抽象 |
| 旧 NAS 监听 Agent | `hoping-sync-agent` | 位于 `agent/`，仅服务旧引擎，预编译清单规则不变 |

**数据目录兼容性**：桌面端 Tauri `identifier` 保持 `local.hoping.sync` 不变，已有用户的 `tasks.sqlite3`、`window.json` 与同步日志位置不受影响。新引擎独立使用客户端本地索引文件 `client_index.sqlite3` 和服务端元数据库 `server.sqlite3`，不与旧基线混写。

## 2. 协议版本与能力协商

- 协议版本由独立的 `PROTOCOL_MAJOR` / `PROTOCOL_MINOR` 表示（当前 `1.0`），与 Cargo 包版本（当前 `0.4.1`）解耦，不要求客户端与服务端 App 小版本完全一致。
- 握手双方交换 `VersionRange { min_major, max_major, max_minor }`：
  - 取交集内最高主版本 `major = min(client.max_major, server.max_major)`；若该 `major` 小于任一方 `min_major` 则返回 `VersionIncompatible`。
  - 次版本取 `min(client.max_minor, server.max_minor)`，通过 `Hello` / `Welcome` 交换 `capabilities` 位图（QUIC、小文件 zstd、FastCDC、CAS 等能力位预留）。
- 同一 `protocol_major` 内新增字段必须使用新 field tag 的 `optional`/默认值字段，保持向后解码兼容。

## 3. 字节流帧格式（`crates/proto/src/frame.rs`）

适用于 `sync-net` 封装的所有控制与 RPC 流：

```text
[ u32 大端负载长度 N ][ N 字节负载（Protobuf 编码或原始字节） ]
```

- `max_len` 由流类型限定：控制流默认 `MAX_CONTROL_FRAME = 2 MiB`；原始数据负载头不超过 `MAX_DATA_HEADER = 64 KiB`。
- 允许 `N = 0`（空 Protobuf 消息编码后即为 0 字节）。
- 干净 EOF（在帧边界 0 字节可读）返回 `Ok(None)`；帧头半包、负载截断返回 `UnexpectedEof`；`N > max_len` 立即返回 `InvalidData` 并停止读取该帧，防止超大分配攻击。

## 4. 条目类型、操作类型与事件类型

- 条目 `kind`：`1 = file`、`2 = dir`、`3 = deleted`（墓碑）。
- `ClientOp.base_kind`：`0 = 客户端此前不存在`、`1 = file`、`2 = dir`、`3 = 墓碑`。
- `ClientOp.op`：`1 = PUT`、`2 = MKDIR`、`3 = REMOVE`。
- 版本日志 `changes.kind`（事件类型）：`1 = UPSERT_FILE`、`2 = UPSERT_DIR`、`3 = DELETE`、`4 = FILTER_RESET`。

## 5. 内容哈希规范（`hoping-sync-core::hash`）

全引擎统一使用 BLAKE3-256（32 字节原始二进制，协议 `bytes` 与 SQLite `BLOB` 均存原始 32 字节，不存 hex）。

- 叶块大小固定 `LEAF_SIZE = 1 MiB = 1,048,576` 字节。叶块 `i` 的哈希：`leaf_hash[i] = BLAKE3(leaf_bytes_i)`；空文件定义为一个空叶块 `BLAKE3("")`。
- 叶块数量 `L = (size == 0) ? 1 : ceil(size / 1,048,576)`。
- 文件内容标识 `content_hash`：
  ```text
  content_hash = BLAKE3( "hoping-sync-file-v1\0" || u64_le(L) || leaf_hash[0] || ... || leaf_hash[L-1] )
  ```
- 该定义允许读取端/写入端按 1 MiB 叶块并行或按流式 1 MiB 缓冲计算（`ContentHasher` 内存上界约 1 MiB），无需在写盘后再回读全文校验。
- 哈希缓存的快速 stamp 采用 `size + mtime_ns + file_id`（不含 `ctime`），mtime 校正不使已确认内容哈希失效。

## 6. 断点续传区间与确定性 transfer_id

- 续传按半开字节区间 `[start, end)` 记录，相邻或重叠区间在入库时增量合并（`ingest_ranges`），查询缺失区间返回有序无重叠区间列表。
- 续传进度按阈值批量落盘（实现目标：每 4~8 MiB 或每 1 秒，断开/完成时强制落盘），禁止逐网络小帧写 SQLite 事务。
- `transfer_id` 由文件稳定身份确定（`space_id + path_norm + size + content_hash` 的 BLAKE3 hex），客户端重启后再次发起同一文件上传可命中同一 `ingest_sessions` 记录并只补传缺失区间。

## 7. 冲突与删除裁决（`hoping-sync-core::merge`）

客户端本地索引保存 `base_entries`（该路径最近一次与服务端达成一致的共同祖先），上报 `ClientOp` 携带 `base_kind/base_size/base_hash`。服务端按**路径级 CAS**（`entries.entry_rev` 与 `base` 状态）在短事务中裁决，不使用全局 `head_rev` 作为冲突条件（避免其他无关文件变动造成误冲突）。

- `PUT`：
  - 服务端已是相同内容哈希与大小 → `AlreadyConverged`（幂等成功，不分配新版本）。
  - 服务端自 `base` 以来未变、或服务端无此文件（含墓碑）→ `Apply`（新写入/覆盖，或恢复修改版到原路径）。
  - 服务端存在同名目录 → `RejectPathTypeConflict`（保持现有“文件与目录同名需先处理”的安全边界）。
  - 双方都改且内容不同 → 原路径保留服务端版本；传入文件内容写入冲突副本 `<stem>（冲突-<device>-<hash前10位><序号>）<ext>`。`op_id` 幂等表保证重试不会生成重复冲突副本。
- `REMOVE`：
  - 服务端已无此文件 → `AlreadyConverged`。
  - Space `delete_propagation = false`（保护删除默认策略）→ `RejectAndPullServer`（拒绝删除服务端文件，客户端拉回服务端版本）。
  - `delete_propagation = true` 且服务端文件相对 `base` 未变 → `Apply`（服务端将文件移入回收目录并写入墓碑事件）。
  - `delete_propagation = true` 但服务端文件已被修改 → `RejectAndPullServer`（修改优先于删除，客户端拉回修改版）。
- 路径安全：所有路径通过 `validate_relative_path`（拒绝 `..`、反斜杠、冒号、控制字符、`.hoping-sync-` 内部前缀、单组件超 255 字节及 Windows 保留名），并以 `path_norm`（逐路径 NFC + lowercase）部分唯一索引拦截大小写/规范化冲突；冲突时整个批次回滚。

## 8. 错误码与重试（`hoping-sync-proto::error`）

协议返回结构化 `ProtocolError { code, message, retry_after_ms }`，不依赖 stderr 文本匹配：

- 可重试：`RetryableNetwork`、`RateLimited`、`SpaceBusyTransient`、`BatchStale`（配合指数退避与随机抖动）。
- 需重规划/重同步：`FilterMismatch`（重拉 Space 过滤配置与快照）、`CursorTooOld`（拉取一致性快照后从 `snapshot_rev` 重新订阅）、`ConflictReload`（重读 `entries` 后重新规划）。
- 不可自动重试（直接报告）：`AuthFailed`、`PermissionDenied`、`PathInvalid`、`InsufficientSpace`、`SourceChanged`（源文件读取期间变化，仅重新标脏该文件进入下一轮去抖，不中断整任务）、`VersionIncompatible`、`InvalidFrame`。

## 9. 当前分支实现进度

本分支（`feat/client-server-architecture`）已完成并验证：

- 工作区包与二进制命名切换、`gui` feature 隔离、无头客户端二进制（无 WebKit/Tauri 动态库链接）。
- `hoping-sync-proto` 帧编解码、Protobuf 消息定义、版本区间协商、结构化错误码。
- `hoping-sync-core` 哈希、区间合并、路径/过滤/冲突命名、三方合并纯函数、`RevTracker` 水位线。
- 服务端 SQLite 存储（Space/客户端/条目/版本日志/游标/上传会话与区间/`pending_ops`/`processed_ops` 幂等重放）与客户端 SQLite 索引（`client_id`、`base_entries`、`local_entries` 持久 `outbox`、游标 CAS 推进）。
- `hoping-sync-net` 通用帧流（已在真实 loopback TCP 上测试）。
- `hoping-sync-server` CLI（`init`、`space add/list`、`status`）与无头 `hoping-sync-client` CLI（`init`、`status`、`protocol-version`）。

尚未在本里程碑实现（后续按 M2/M3 接入）：mTLS/邀请码网络握手与证书签发、QUIC/TLS 网络监听与 `serve` 常驻 RPC 循环、服务端文件摄入暂存与 `pending_ops` 原子 rename 执行器、客户端 watcher 与实际上传下载会话、FastCDC/CAS/小文件压缩。现有 `hoping-sync-server` 与无头客户端 CLI 不会伪装成已在执行同步；旧桌面 GUI 同步链路保持原行为可用。
