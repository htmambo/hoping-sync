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

### 7.1 操作幂等 `op_id` 与文件系统副作用顺序

- **客户端 `op_id` 表示一次用户变更意图**：首次写入持久 `outbox` 时分配 UUID（`op-<32位hex>`）。只要同一 `(space_id, path)` 在 `outbox` 中还是**同一意图**（目标类型/内容哈希/基准哈希一致），周期扫描重复入队只刷新元数据而**保留原 `op_id`**，断网重连或服务端未确认时的重发因此可被服务端幂等去重。一旦收到 ack 从 `outbox` 移除后再次发生相同内容的新删除/修改（例如保护删除恢复后又改策略再删一次），属于**全新意图**，分配全新的 `op_id`，绝不会命中旧 `processed_ops` 缓存。
- **服务端先过滤已处理项再碰磁盘**：`handle_client_batch` 在任何 `plan`、`pending_ops` 日志写入和 `apply_batch_fs`（原子 rename、移入回收目录）之前，先批量查询 `processed_ops` 剔除已经提交过的 `op_id`；这些重放项直接返回缓存的 `OpResult` 组装 ack，不产生任何文件系统动作或新版本。崩溃恢复重放 `pending_ops` 时同样跳过已出现在 `processed_ops` 中的项。这样从结构上杜绝“物理文件已移动但 DB 命中旧缓存未更新”的错位。

## 8. 错误码与重试（`hoping-sync-proto::error`）

协议返回结构化 `ProtocolError { code, message, retry_after_ms }`，不依赖 stderr 文本匹配：

- 可重试：`RetryableNetwork`、`RateLimited`、`SpaceBusyTransient`、`BatchStale`（配合指数退避与随机抖动）。
- 需重规划/重同步：`FilterMismatch`（重拉 Space 过滤配置与快照）、`CursorTooOld`（拉取一致性快照后从 `snapshot_rev` 重新订阅）、`ConflictReload`（重读 `entries` 后重新规划）。
- 不可自动重试（直接报告）：`AuthFailed`、`PermissionDenied`、`PathInvalid`、`InsufficientSpace`、`SourceChanged`（源文件读取期间变化，仅重新标脏该文件进入下一轮去抖，不中断整任务）、`VersionIncompatible`、`InvalidFrame`。

## 9. 网络会话与流式消息（M2 已实现）

### 9.1 传输加密与客户端认证

- 网络底层当前为 **TLS 1.3（`rustls` + `ring`）承载的 `FramedStream`**，控制消息与文件数据在同一条持久 TLS 流上按请求阶段顺序收发；`MAX_STREAM_FRAME = 4 MiB`。
- 服务端首次 `init` 生成私有根 CA（`ca.pem`/`ca-key.pem`）与服务器证书（`server.pem`/`server-key.pem`，SAN 固定为 `hoping-sync-server`）。客户端使用钉住（只信任）该 `ca.pem` 的 `RootCertStore` 和固定域名 `hoping-sync-server` 完成服务端身份认证，不依赖公共 CA 或 IP SAN。
- 管理员通过 `hoping-sync-server client invite` 为指定 Space 与设备签发高熵令牌（`hs1_...`），数据库只保存令牌 BLAKE3 哈希。令牌在 TLS 加密通道内的 `Hello.auth_token` 中提交；服务端校验哈希、`space_id` 和客户端未吊销状态，得到服务端分配的 `token client_id` 与 `device_name`（客户端不能伪造冲突命名设备名）。令牌认证当前非 mTLS；吊销后新连接立即拒绝。
- 建议每台客户端设备使用独立签发的令牌：`changes.origin_client` 记录令牌对应的 `client_id`。

### 9.2 持久连接上的消息状态机（`ClientEnvelope` / `ServerEnvelope`）

连接建立后客户端发送 `Hello`，服务端回 `Welcome`（含协商版本、`space_id`、`head_rev`、`filter_version`、`filter_json`、服务端分配 `client_id`）。之后一个轮次按固定序列执行：

1. （需要时）`GetSnapshot` → 服务端在单个 SQLite 一致性读事务中取 `(head_rev, entries)` 快照，再按 1,000 条分页连续回 `SnapshotPage`（最后一页 `done=true`）。
2. `PrepareUploads`（含 `transfer_id, path, size, mtime_ns, content_hash` 列表）→ 服务端回 `PreparedUploads`（每项含展平的缺失 `[start, end)` 区间 `missing_ranges` 和 `skip_upload`）。
   - 若服务端目标路径已是相同尺寸与哈希的活文件 → `skip_upload=true`，客户端不发字节。
   - 服务端为其他文件在 Space 内 `.hoping-sync-stage-srv/<transfer_id>.part` 预建稀疏文件并打开 `ingest_sessions`（已存在会话保留已写区间实现跨进程续传）。
3. 客户端连续发送 `UploadChunk { transfer_id, offset, data }`（无逐块响应，`data` 按 1 MiB 叶块对齐且非末叶满 1 MiB），随后发送 `FinishUploads { transfer_ids }` → 服务端回 `UploadsFinished`。
   - 服务端收到每个叶块即写入文件 offset 并在同一 SQLite 事务内记录叶哈希与合并区间；完成时对全部叶哈希按序计算 `content_hash` 比对、`sync_all` 后置 `state=1`。
   - 校验失败的暂存文件被清理，下一轮重传；连接中途断开已记录区间保留，重连后只补传缺失字节。
4. `ClientBatch`（可为空以纯拉取变更）→ 服务端在**该 Space 的短提交锁**内执行：恢复未完成批次 → 过滤版本检查（不一致回 `need_snapshot`）→ `plan_client_batch` → 写 `pending_ops` 批次恢复日志 → 暂存文件 `rename` 原子落盘、删除项 `rename` 移入 `.hoping-sync-trash/<batch_id>/<原路径>` → 单事务 `commit_planned`（路径 `entry_rev` CAS + `processed_ops` 幂等）→ 清理日志与已消费上传记录 → 释放锁后回 `ClientBatchResult`（`ack` + `events` + `head_rev`）。
   - 进程崩溃遗留的 `client_batch` 日志在服务端启动或下次提交前按相同顺序重放文件 rename 和幂等 DB 提交，再清理日志。
5. `DownloadFiles`（非空项）→ 服务端先预检全部路径安全与普通文件属性，再按顺序流式回 `DownloadFileStart` → `DownloadChunk*` → `DownloadFileEnd`。
   - 客户端写入本地 `.hoping-sync-stage/` 临时文件并流式 `ContentHasher` 校验，核对总哈希后设置 mtime 并原子 `rename` 到目标路径；所有下载成功后才在一个 SQLite 事务中提交 `base_entries`/`local_entries` 并推进 `last_server_rev`（失败不推进游标，下轮按哈希幂等重放）。

常驻循环（`hoping-sync-client run` 或引擎 `run_loop`）复用同一条持久 TLS 连接进行**服务端长轮询推送**：客户端发送空 `ClientBatch` 并携带 `wait_ms`（默认上限 15~20s），服务端订阅提交信号 `commit_signal` 后先检查一次 `head_rev` 再挂起等待（订阅先于检查，不会漏唤醒）；只要有任一客户端提交或服务端 watcher 提交产生新版本，等待立即返回并下发增量事件。客户端 `run_loop` 的结构为「正常同步轮（`wait_ms=0`，绝不中断，完整汇报真实传输摘要）→ 空闲时进入两轮之间的独立纯空长轮询」。客户端启用本机 `notify` 监听（约 120ms 静默去抖，忽略 `.hoping-sync-` 内部目录），空长轮询的 `select!` 同时监听服务端响应、本地 watcher 唤醒和 `run_loop` 停止信号：收到远端推送时完整消费响应帧后马上进入下一轮正式同步拉取增量事件；收到本地变更信号、超时或停止信号时丢弃当前 TLS 连接（避免取消半包破坏帧边界）并立即返回循环。服务端长轮询同样 `select!` 客户端读端，客户端断开即刻回收挂起任务。暂停/退出信号在空长轮询中立即生效。本地监听仅作延迟加速器，正确性由每轮本地全量扫描差分兜底；卡片摘要只在有实际传输的非空闲轮次更新，不被随后的空闲轮覆盖成 0。网络异常时连接丢弃并按 0.5s 起指数退避（上限 30s）重连。

### 9.3 服务端目录外部修改监听与自写抑制

服务端为每个 Space 启动递归 `notify` 监听（含服务端启动时一次全量核对以覆盖停机期间的外部修改）：

- 忽略所有 `.hoping-sync-` 内部目录（协议暂存 `.hoping-sync-stage-srv`、回收目录等）与 Space 过滤器排除项；目录纯 mtime 元数据事件忽略。
- 去抖窗口 120ms（持续写入最多积压 1s 强制出一批），事件通道满或 `need_rescan` 触发整根增量重扫，进程不会退出。
- 自写抑制采用**预期状态比对**而非盲时间窗：协议提交在 rename 前记录目标路径预期的 `(ino, size, mtime_ns)` 或删除项的 `Absent`（TTL 30s），去抖扫描时比对实际磁盘状态相符才跳过。即使父目录事件合并了子路径，逐文件比对也不会漏掉外部并发修改。
- 外部变更按“脏根归并子树扫描 + 与 `entries` 缓存 `(size, mtime_ns)` 比对复用哈希、仅对新/变文件流式算 BLAKE3”计算候选 upsert/delete；读哈希前后校验 `size/mtime` 不变，写入 DB 前在 Space 短锁内再次 `stat` 复核，避免把哈希旧内容的竞态写回覆盖新提交。
- `apply_external_changes` 在单事务内跳过内容与大小未变的条目和已墓碑/不存在的删除项，因此重复或冗余 watcher 事件不会生成重复版本日志；只有真实变更才推进 `head_rev` 并通过 `commit_signal` 唤醒长轮询。根目录 `dev:ino` 校验失败（挂载被替换/卸载）时跳过提交，绝不把目录缺失误判为全量删除。



## 10. 块级差分与整文件秒传（已实现）

在不改变文件 `content_hash`（固定 1 MiB 叶哈希列表外层 BLAKE3）规范的前提下，上传准备阶段支持服务端本地块复用：

- **`PrepareItem.block_hashes`**（tag 6）：客户端对 ≥ 4 MiB 的上传文件发送按 1 MiB 切分的叶 BLAKE3 哈希（每叶 32 字节紧凑拼接）。服务端校验数量等于 `expected_leaves(size)` 且叶列表外层哈希等于 `content_hash`。
- **批量建会话**：服务端 `PrepareUploads` 用 `open_ingest_batch` 在**单个 SQLite 事务**里创建/核对本批所有 `ingest_sessions`（替代原先每文件一个事务），小文件大批量上传时消除大量 SQLite 事务开销。
- **跨路径 / 跨客户端整文件秒传**：若 `entries` 中已有同 `size` 且同 `content_hash` 的其他活文件，服务端从该基准文件**同一个打开的文件句柄**逐叶读取字节、在内存计算 `leaf_hash` 并核对与期望叶哈希一致后才写入稀疏暂存文件（`verified_copy_leaves`），再一次性写入 `ingest_chunks` 与 `ingest_ranges`。客户端收到的 `missing_ranges` 为空，**网络传输 0 字节**即完成 `FinishUploads` 与原子落盘。
- **大文件固定叶块差分**：当客户端发送了 `block_hashes` 且目标路径在服务端已有旧版本文件时，服务端把旧文件的 1 MiB 叶哈希缓存在 `file_blocks` 表（以基准文件 `content_hash` 为键，首次读取时校验基准文件在读取前后 `size/mtime_ns` 不变且总哈希与索引一致；服务端启动时清理 `file_blocks` 孤儿缓存）。比较新旧叶哈希找出相同下标的未变块，通过 `verified_copy_leaves` 按同一基准句柄读取并经内存逐叶验哈希后写入稀疏暂存（未变区间在 `ingest_ranges` 与 `ingest_chunks` 记录），客户端只收到变化块的 `missing_ranges` 并仅上传这些字节。
  - **自写哈希不信任缓存**：预填进数据库的叶哈希一律来自写入暂存文件时实际校验过的内存字节哈希，绝不直接采用客户端或缓存声称的哈希；`FinishUploads` 再由已验证叶哈希集合计算 `content_hash` 核对，零额外整文件回读。
  - **与断点续传互斥且可组合**：`prefill_ingest_leaves` 仅允许写入尚未有任何区间记录的全新会话（否则报错拒绝覆盖）；预填完成后基准块已记入 `ingest_ranges`，后续中断重连的 `PrepareUploads` 即使跳过再次预填，缺失区间仍只包含尚未上传的变化块。任何基准文件变动/复制异常都会在不写入预填记录的前提下自动退回整文件/区间常规上传。
  - 当前差分基于固定 1 MiB 偏移叶块（对同偏移未变内容收益最大）；跨块位移敏感的可变长内容定义分块（FastCDC）列为后续增强。
- **复用指标**：`SyncReport.reused_bytes` 表示本轮通过 `skip_upload`、跨路径秒传或块级差分而免除了网络传输的字节数；桌面任务卡片摘要显示「本地复用省传 N 字节」。

### 10.1 多流并发传输与同批重复内容暂存隔离

- 客户端配置 `transfer_streams`（桌面与无头默认 4，钳制 1–8）。多文件上传在统一 `PrepareUploads` 之后按剩余待传字节 LPT 均衡分组：第 1 组在主会话连接上传，其余组通过 `std::thread::scope` 并发打开各自独立的辅助 TLS 连接（同样携带令牌 Hello 握手、先对本组发送 `PrepareUploads` 进入服务端上传状态机，再发送 `UploadChunk` 与 `FinishUploads`），按文件独占分组保证任意 `transfer_id` 只由一条连接负责完成校验，避免跨连接 `FinishUploads` 竞态。辅助组失败只标记该组文件留待 outbox 下轮重试，不影响其他已完成分组提交。
- 多文件下载同样按文件大小 LPT 分组到多条独立 TLS 流并发拉取 `DownloadFiles`；全部成功才推进本地游标，失败则不推进游标，下轮事件重放时按本地哈希跳过已落盘文件。
- `transfer_id` 由 `(space_key, path, content_hash)` 推导：不同路径的相同内容在同一批中拥有各自独立的暂存 `.part` 文件，不会互相 rename 抢占（跨路径秒传仍通过服务端按哈希查找已有活文件完成）。

## 11. 当前分支实现进度与后续里程碑

已完成并验证：

- 工作区包与二进制命名切换、`gui` feature 隔离、无头客户端二进制（无 WebKit/Tauri 动态库链接）。
- `hoping-sync-proto` 帧编解码、Protobuf 消息与信封、版本区间协商、结构化错误码。
- `hoping-sync-core` 哈希、区间合并、路径/过滤/冲突命名、三方合并纯函数、`RevTracker`，以及服务端/客户端 SQLite 存储与 CAS/幂等/恢复接口。
- TLS 1.3 证书初始化与钉住 CA 客户端连接、令牌签发/鉴权/吊销。
- 服务端 `serve` 常驻监听与完整上传、摄入续传、原子提交/恢复日志、删除回收、事件与快照下发、下载流。
- 服务端目录外部修改（SMB/本地直写）watcher、自写期望抑制、停机/溢出重扫、无回声版本写入，以及 `commit_signal` 长轮询即时推送。
- 客户端 `hoping-sync-client-engine` 与无头 CLI `sync-once` / `run`：本地扫描缓存、快照三方对齐、持久 outbox、流式上传下载、冲突双版本保留与收敛、保护删除恢复与传播删除回收。

桌面 GUI 已接入（独立 `server_tasks` 表与 `src/remote_tasks.rs` 后台任务管理器，每个任务独立 Tokio runtime 线程运行 `ClientEngine`）：

- 注册文件中的 `auth_token` 仅从原 JSON 文件按路径读取，不写入 `tasks.sqlite3`、`server_tasks` 表或返回给前端的 `Status` JSON（有专门单测验证）。
- 新建或迁移任务首次必须只读预览（`ClientEngine::preview_migration`：仅 `GetSnapshot` + 本地扫描，不调用 `PrepareUploads`、不写暂存、不改本地文件）。预览中同名不同内容记为“冲突保留两份”，与首次同步时 `base_kind=0` 触发服务端冲突副本规则一致。
- 迁移不删除旧 `tasks` 行也不改写 `baseline` 列：单事务将旧任务 `enabled=0` 且 `job.sync_mode="paused"`，记录 `server_migrations.prev_message` 后刷新旧内存任务。回退发送停止信号后删除高速任务行并恢复旧任务为暂停态（旧任务原配置完整保留）。旧任务和高速任务共享 `tasks.sqlite3`（开启 WAL 和 `busy_timeout`），旧调度 `tick` 与高速任务工作线程互斥隔离。

尚未实现（后续里程碑）：mTLS 证书认证替换令牌、QUIC 与 TCP 端口自适应多路复用（当前多流基于多条独立 TLS/TCP 连接）、单个大文件的跨流并行分片上传、可变长 FastCDC 分块（当前为固定 1 MiB 偏移叶块差分）、小文件聚合压缩、failpoint 断电级故障注入矩阵。旧 GUI 既有 rsync 任务仍走旧引擎，需经显式迁移切换。
