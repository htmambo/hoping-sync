# 同步性能与速度第三轮优化实施方案

状态：**方案已就绪，待实施**（仅落地实施计划，尚未改业务代码）

创建日期：2026-12-28

代码基线：`fa4a5bc`（`fix(client): 忽略本地只读打开事件避免长轮询自激重连`）

协议基线：`PROTOCOL_MAJOR = 1`、`PROTOCOL_MINOR = 1`（`crates/proto/src/lib.rs:9-10`），已声明能力位 `CAP_ZSTD_SMALL (1<<1)`、`CAP_RANGE_DOWNLOAD (1<<4)`（`lib.rs:13-20`）。

关联历史记录（已完成的优化不在本方案重复做）：

- [服务端同步性能第二轮优化与传输内核加固](Archive/2026-12/SERVER_SYNC_PERF_V2_PLAN.md)
- [小文件 zstd 聚合上传方案](Archive/2026-12/SMALL_PACK_ZSTD_PLAN.md)
- [小文件每文件固定开销优化方案](Archive/2026-12/SMALL_FILE_FIXED_COST_PLAN.md)
- [下载按范围分片与断点续传方案](Archive/2026-12/DOWNLOAD_RANGE_RESUME_PLAN.md)
- [小文件下载抗断流、流水线预取与全局限速方案](Archive/2026-12/DOWNLOAD_DERP_RESILIENCE_PLAN.md)
- [hoping-sync 下一阶段演进方案](SYNC_NEXT_PHASE_PLAN.md)（P3 中的 FastCDC、单大文件跨流上传、小文件下载打包仍留在该演进路线，见本文「非目标」）

---

## 1. 背景、目标场景与当前瓶颈结论

本轮分析基于对当前源码的逐行核查（不是历史报告复述）。确认当前仍存在的核心瓶颈：

1. **高 RTT / DERP 中转链路空窗与停顿**
   - 现场链路特征（见 DOWNLOAD_DERP_RESILIENCE_PLAN）：Tailscale DERP 中转空载 RTT 29–38ms，同步负载下 DERP ping 升至 131ms–1.27s，外层吞吐受中转瓶颈限制（约 1.5–3.4 Mbps）。在此类链路上，RTT 空窗、重连握手、失败重传放大比纯内存拷贝更影响速度。
   - 大文件范围下载一次 `DownloadFilesRequest` 只发 1 个 32 MiB 区间，严格收完才请求下一区间（`crates/client-engine/src/lib.rs:2104-2112,2173`），每区间多一个 RTT 空窗；静态 LPT 分组无轮内重连和工作窃取。
   - 小文件下载在收包循环内逐文件 `file.sync_all()`（`lib.rs:2941`），阻塞读取 socket；流水线窗口 8 批 / 16 MiB（`lib.rs:2568-2571`），平均 1 KiB 小文件实际在途仅约 256 KiB。
   - 小文件下载用 `length = task.size` 被服务端视为范围请求，导致服务端和客户端各算两遍 BLA3（`engine.rs:1848-1876`、`lib.rs:2898-2916`）；范围下载每 MiB `split_off` 后重新分配 1 MiB 缓冲并拷贝（`lib.rs:2185-2190`）。
   - 长轮询复用主会话：本地唤醒取消 `recv` 因半帧风险直接丢弃主连接重连（`lib.rs:348-397`），服务端收到长轮询期间任何入站帧即关闭连接（`engine.rs:968-978`）；远端事件到达时长轮询响应内容被丢弃，下一轮重发空 `ClientBatch` 重拉（`lib.rs:384`）。
   - 空闲长轮询默认 2s（桌面 `poll_ms=2000`，UI 标签即「长轮询挂起上限」）或 1s（无头）超时即触发完整全量轮（全树 `WalkDir`、两次全量读 `local_entries`、全量读 `base_entries`、空 `ClientBatch`）。
   - 辅助流每轮新建即弃，单候选 IP connect 超时 15s 串行尝试（`lib.rs:1078-1129`）；主会话先全量 `PrepareUploads`（`lib.rs:3251`），辅助流又各自重复 `PrepareUploads`（`lib.rs:1727`）。

2. **帧编码与内存放大**
   - `UploadChunk.data`、`DownloadChunk.data`、`SmallPackUpload.payload` 均为 `#[prost(bytes = "vec")] Vec<u8>`（`crates/proto/src/messages.rs:296,368,407`），每 1 MiB 块在发送侧 `to_vec` + `encode_to_vec` 两次拷贝，接收侧 `vec![0u8; len]` 清零后再经 prost `Vec<u8>` 解码拷贝一次。
   - `write_frame` / `write_frame_no_flush` 先写 4B 头再写 body（`crates/proto/src/frame.rs:56-57,74-75`）。tokio-rustls 每次 `poll_write` 立即把密文写到 TCP，导致 4B 头单独成为一个 TLS record 和一个独立小 TCP 包；`send_no_flush` 在无缓冲 `TlsStream` 上并无缓冲效果。

3. **服务端并发与 `space_lock` / 写锁争用**
   - 上传 `recv_upload_stream` 的写盘、zstd 解压、SQLite 事务（`engine.rs:1337-1416`），下载 `handle_download_files` 的 `lstat`/`open`/`read`（`engine.rs:1822-1882`），`GetSnapshot` 的全量查询物化（`engine.rs:999-1021`）都在 async Tokio worker 线程上同步执行。低核 NAS 上数条传输流即可卡满 worker。
   - `PrepareUploads` 全程持 `space_lock`（`engine.rs:1144-1265`）做秒传复制和差量预填 `verified_copy_leaves`（逐 1 MiB 叶 4 次 seek/read/write 系统调用，`engine.rs:1102-1117`），阻塞所有客户端提交。
   - 空 `ops` 长轮询/空拉取走完整 `handle_client_batch_sync`：抢 `space_lock` 与全局 writer `Mutex`，查 4 次 `space_by_id`、2 次 `min_change_rev`，最多一次拉 50,001 条 `changes_since`（`engine.rs:1778-1805`）。既放大锁串行，又因 `MAX_STREAM_FRAME = 4 MiB`（`engine.rs:887`、`lib.rs:1091`）存在单帧超限风险。
   - 增量跨度 `span > MAX_INCREMENTAL_SPAN (50_000)`（`engine.rs:41,1777`）直接强制全量快照，而不是按游标分页增量。

4. **SmallPack 上传接收与 SQLite 写路径**
   - 服务端 SmallPack 分支在持有全局 `ingest_owners` Mutex 期间逐 entry 查 `ingest_info`（`engine.rs:1368-1389`），写盘循环对同一 tid 再查一次（`1393`）；SmallPack 分支不检查全局 128 MiB flush 阈值、也无定时 flush（`1355-1360` 只在 `UploadChunk` 分支检查）；`open_files` 句柄常驻到 `FinishUploads` 才关闭（`1310,1410-1413`）。
   - rusqlite 0.38 的 `query_row` / `execute` / `tx.execute` 每次重新 `sqlite3_prepare_v2`，不走 statement cache。2000 op 提交事务内约 8000 次 prepare；动态 `IN (...)` 拼 SQL 字符串无法被 `prepare_cached` 命中。
   - `file_blocks` 对所有小文件也写随机 BLOB 主键行（`store.rs:1350-1374`），`prune_file_blocks` 只在启动跑一次且 SQL 是大 `NOT IN` 单大事务（`store.rs:1626-1630`）。
   - 保留期 GC 使用 `DELETE ... WHERE (k1,k2) IN (SELECT ... LIMIT 5000)` 外层全表/全索引扫，`prune_changes` 每批重算 `MIN(rev)` 扫过期前缀（`store.rs:1713-1758`）；`prune_trash` 在 `space_lock` 内 `remove_dir_all`（`engine.rs:229-239`）；`entries` 墓碑永不删除。
   - `ServerStoreReader` 的 `MAX_IDLE=8` 只限制归还后的空闲 Vec，不限制并发连接数，超出的连接用完即 `sqlite3_close` 下波再重开（`store.rs:2037-2068`）。finish 每文件校验借还池 3 次并重复查 `ingest_info`（`engine.rs:1530-1558`），每上传连接各自并发 16 做 `sync_all`，4 流可达 64 个并发 fsync。
   - 服务端 `recv_msg` 无超时也无 TCP keepalive，死连接长期持有 `ingest_owners`，导致孤儿 ingest 清理被跳过（`engine.rs:260,1316`）。

5. **客户端哈希、重试与本地存储**
   - 文件哈希读缓冲 256 KiB（`lib.rs:799`、`watcher.rs:162`），进不了 `ContentHasher` 的 `>= 1 MiB` 零拷贝直哈希分支（`crates/core/src/hash.rs:100-117`）；叶哈希全部单线程计算。
   - `leaves_cache` 到 256 条直接 `clear()`，且非差分文件（目标无 basis）也算 `block_hashes`（`lib.rs:3223-3241`）。
   - 下载重试连坐：一个坏文件导致服务端关连接，客户端 `return_items` 给最多 7 个预发批所有未完成项全部 `attempts+1`（`lib.rs:2658-2660,2795-2800`）；任一失败则整轮 `Err`，所有已验证文件不落盘、游标不推进、主会话清空，下轮全量重读复核 `.part`（`lib.rs:2532-2540,608-610`）。
   - `RangeManifest` 每完成 32 MiB 持 `io_lock` 把全部区间哈希转 hex 重写整棵 JSON + `sync_all` + rename（`lib.rs:1928-1960`），O(N²) 编码且多线程串行等 fsync。
   - 客户端 SQLite 未设 `cache_size`（默认约 2 MiB）/`mmap_size`（默认 0）/`temp_store=MEMORY`（`client_store.rs:147`）；`outbox` 缺 `(space_id, seq)` 索引；`enqueue_outbox_batch` 对 `same_intent` 未变化项仍 UPSERT（`client_store.rs:505-546`）。
   - 服务端 watcher `RetryScheduler` 存在确定性 1ms 忙循环与全局退避队头阻塞（`crates/server/src/watcher.rs:44-58,419-463`），单次失败路径最长阻塞其他外部变更入库 30s，放弃重试后注释承诺的周期全量重扫并不存在。

---

## 2. 目标与不可破坏的不变量

### 2.1 目标

- **高 RTT / 弱网时延与吞吐**：消除大文件范围下载区间/批间停等、小文件收包循环内同步 fsync、本地事件触发的断主连接重连、远端事件二次拉取；小批次同步不再每轮支付重复建连和重复 `PrepareUploads`。
- **海量小文件吞吐**：上传 SmallPack 与下载小文件在 SQL 查询、FD 占用、fsync、哈希遍数上的每文件固定开销显著下降；断流后已落盘进度可续传。
- **服务端承载与稳定性**：数据面阻塞 IO/解压/事务移出 Tokio worker；空轮询不抢 `space_lock`；`space_lock` 内不做大文件复制；GC 与快照不长时间占用全局 writer 锁或物化全表。
- **部分失败收敛**：少量持续下载失败的文件不再阻塞其余健康文件落盘与游标推进，且绝不因账本错位产生反向误删除。
- **可验证**：所有收益以 release 二进制 A/B 基准与定向集成测试为准，不以「理论上更快」代替实测结论。

### 2.2 硬不变量（任何任务不得违反）

1. **线上协议与哈希规范不变**：
   - `PROTOCOL_MAJOR = 1`、`PROTOCOL_MINOR = 1` 不变；不新增消息 tag、不新增 capability 位、不新增必填字段。
   - 1 MiB `LEAF_SIZE` 叶哈希规范与 `content_hash_from_leaves` 外层计算定义完全不变（`crates/core/src/hash.rs:50-62`）。任何哈希并行化只并行计算各叶 32 字节摘要，最终仍调用 `content_hash_from_leaves`。
   - `bytes = "vec"` 改为 `bytes = "bytes"` 只改变 Rust 字段类型，prost 编解码的 wire 字节完全相同，必须用测试逐字节断言。
2. **新旧客户端/服务端双向混跑兼容**：本期改动允许「新客户端 + 旧服务端」「旧客户端 + 新服务端」任意组合正常工作。凡旧客户端依赖现有字段行为的（见 §3 非目标与 §8 陷阱清单），一律保留线上行为。
3. **掉电与崩溃恢复不变量**：
   - 服务端 ingest `state=1` 只在暂存文件刷盘后写入；journal 预写先于 `apply_batch_fs`，业务提交事务在文件落位之后。这两个事务顺序不可合并。
   - 客户端正式文件落位前的 `file.sync_all()`（小文件在 fsync 池完成后、大文件在最终叶哈希核对通过后）保留；落位仍走统一 rename 语义（经 T17 改造的「已验证成功子集」也可落盘）。
   - `RangeManifest` 取消每区间 fsync 的正当性依据：当前代码本就只对 manifest 文件 fsync、从不对 `.part` 数据文件按区间 fsync，恢复时必走 `read_range_leaves` 重读磁盘字节核对叶哈希（`lib.rs:2378-2389`），且最终落位前有 `b.file.sync_all()`（`lib.rs:2514`）。因此取消每区间 manifest fsync 不降低掉电安全性。
4. **游标连续性不变量**：客户端事件循环要求 `event.rev == cursor + 1` 严格连续，遇到空洞会置 `need_snapshot = true`（`lib.rs:3474-3477`）。因此服务端**严禁**按 `origin_client` 过滤掉中间事件后不填空洞，也严禁跳号分页。
5. **防反向误删除不变量（T17 核心）**：客户端 diff 会把「`base_entries` 存在文件但 `local_entries`/本地扫描不存在」解释为本地删除并生成 `remove` 上传给服务端（`lib.rs:3186-3201`）。因此：任何下载失败而未落盘的路径，若要推进 `base_entries` 和 `last_server_rev`，**必须**同时写入 `pending_downloads` 表，并在两个 diff 循环（含 `local_map` 侧与 `base_map` 侧）中无条件跳过这些路径。未登记 `pending_downloads` 时，禁止对未落盘路径更新 `base_updates` 并推进游标。
6. **读事务与 reader 池回退**：所有新增 `ServerStoreReader` 方法及其调用点，在 `runtime.reader()` 为 `None`（内存库 `open_memory`，`store.rs:366-372`）时必须回退到 `runtime.store()`（全局 writer 连接），保证现有单元测试与内存测试可用。
7. **async 取消安全**：不得为了加超时或定时 flush 在 `tokio::select!` / `tokio::time::timeout` 中取消正在 `read_exact` 半帧的 `framed.recv(...)`。定时 flush 在阻塞工作线程内用 channel `recv_timeout` 实现；服务端 TCP keepalive 用内核机制实现，不包用户态读超时。
8. **SQLite schema 版本号不变，支持二进制直接回滚**：`SERVER_SCHEMA_VERSION = 1`（`store.rs:11`）与 `CLIENT_SCHEMA_VERSION = 1`（`client_store.rs:8`）均保持不变。所有表/索引新增一律使用 `CREATE TABLE IF NOT EXISTS` / `CREATE INDEX IF NOT EXISTS` 追加到现有 `SCHEMA_SQL` / `CLIENT_SCHEMA_SQL`（两者都在 `init` 时无条件执行）。不 `ALTER TABLE DROP`、不改已有列含义，使旧版二进制可直接打开同一数据库回滚运行（多余的表/索引对旧代码透明）。

---

## 3. 范围与非目标

### 3.1 本期范围

覆盖 §4 中阶段 0–4 的 T0–T19（其中 T17 含 17a–17d 四个可独立合入的子提交），全部不需要新协议消息或能力位，不需要数据库 schema 版本迁移。

### 3.2 非目标（明确不在本期实施，附原因）

1. **FastCDC / 偏移映射差分（`CAP_FASTCDC`）**：需要新增传输块到目标叶偏移的映射协议与服务端暂存重构，属于协议 1.2 独立演进（见 SYNC_NEXT_PHASE_PLAN P3.1）。本期只消除固定偏移差分的本地/服务端执行浪费。
2. **单个大文件跨流并行上传**：服务端 `recv_upload_stream` 目前「任一连接收到 `FinishUploads` 即收尾」、所有权按 `conn_id` 注册，跨流共传需引入轻量 `ClaimUploads` 新消息与按区间 Finish 模型。下载方向已由本期多区间合并与动态队列受益，上传跨流留作下一阶段独立任务。
3. **下载方向 `SmallPackDownload` 压缩打包新消息**：属于新增 `ServerPayload` tag 的协议扩展，可留作 DERP 带宽场景的下一个独立任务。本期先靠多 item 流水线、合并帧写、`Bytes` 零拷贝、免双哈希把下行固定开销降下来。
4. **QUIC 替换 TCP/TLS**：传输层整体替换，仍按原演进计划 P4.3 要求先积累公网/弱网基准数据再决策。
5. **裁剪 `ClientBatchResult.events` 中本客户端自产事件**：受 `event.rev == cursor + 1` 连续性检查约束（`lib.rs:3474`），且冲突/跳过路径不一定占用连续 rev 预期位置，裁剪极易误触发 `need_snapshot`。本期保留全量连续 `events`（分页后单页体积已受控），只做 `AckItem.server_entry` 冗余裁剪和 `ClientBatchResult.filter_json` 条件下发。
6. **不改 `SnapshotPage.filter_json` 的携带方式**：当前客户端 `fetch_snapshot` 在 `page.done` 那一页直接取 `let json = page.filter_json; return Ok(..., json, ...)`（`lib.rs:1322-1333`），即**只返回最后一页的 `filter_json`**。若服务端改成只在首页携带，旧版客户端会拿到空字符串导致过滤规则丢失。因此 `SnapshotPage.filter_json` 保持每页原样携带。
7. **上传/下载并发全双工同时进行**：主会话协议状态机在 `PrepareUploads` 与 `DownloadFiles` 之间串行切换，跨连接并行上传+下载收益依赖辅助连接池先落地；本期通过「减少上传前重复 Prepare、辅助连接跨阶段复用、独立长轮询控制连接」已消除大部分空等，全双工调度留待基准后再评估。
8. **桌面引擎轮内取消 token 全面贯通**：在 `run_round` 所有 IO 点穿取消信号改动面大，本期只修「`shutdown` 持锁 join 卡 UI」和「空闲轮重复写 `tasks.sqlite3`」两处低风险高收益点（T18）。

---

## 4. 分阶段任务详细设计

每个任务独立可编译、可测试、独立 commit。文中行号均对应基线 `fa4a5bc`，实施时以函数名与上下文定位为准。

### 阶段 0：基准扩展与基线采集（T0）

#### T0 基准脚本扩展、延迟注入中继与基线数据

**涉及文件**：`scripts/bench_sync.py`（现有 200 行左右，纯标准库），必要时新增 `scripts/bench_netem.py` 辅助模块（或全部放在 `bench_sync.py` 内，避免新增文件，优先放 `bench_sync.py` 内保持单文件脚本）。

**现状问题**：`scripts/bench_sync.py` 目前只有回环无延迟直连场景（1500×16KiB 小文件上传/下载、增量上传、128 MiB 大文件上传/下载、跨路径秒传，`scripts/bench_sync.py:94-103`）。无法衡量高 RTT 下的范围下载流水线、4 KiB 小文件下载窗口、SmallPack 海量小文件固定开销和长轮询扇出。

**改动设计**：

1. 保持现有默认行为与 JSON 字段完全不变（无参数运行时仍输出原有场景与指标名，便于和历史数据对比）。
2. 新增 CLI 参数：
   - `--suite {default,extra,all}`：默认 `default`（现有场景），`extra` 只跑下面 4 个新增场景，`all` 全跑。
   - `--json-out PATH`：把最终 metrics dict 同时写入 JSON 文件（用于基线 `baseline.json` 与候选 `candidate.json` 归档和脚本化对比）。
   - `--repetitions N`：默认 1；>1 时每个场景重复 N 次（每次用独立干净子目录和独立客户端 data_dir），metrics 输出中位数 `median` 及全部样本数组。
3. 新增 4 个 `extra` 场景（全部用真实 release 二进制，服务端子进程由脚本启动管理）：
   - `tiny_dl_4k`：在服务端 Space 预生成 `5000` 个平均 `4096` 字节（大小在 2–8 KiB 随机抖动）的随机内容文件，客户端先做一次完整初始上传同步（不计入下载指标），再用**全新 local_root + data_dir** 客户端执行下载收敛，记录下载墙钟秒数、文件/秒、`bytes_downloaded`。同时提供参数 `--tiny-dl-files`（默认 5000）与 `--tiny-dl-size`（默认 4096）可调。
   - `ranged_dl_rtt`：启动一个脚本内嵌的 **Python 双向延迟/限速 TCP 中继**（见下方设计），客户端 bundle 中的 server 地址替换为中继监听地址（bundle JSON 里 server 地址字段名以 `hoping-sync-server client invite` 生成的 bundle 结构为准；若不方便改 bundle，让服务端监听中继上游地址、客户端 bundle 用中继地址生成 —— 检查 `client invite` 参数支持 `--addr`/`--server` 指定外部地址，直接让 invite 生成指向中继端口且 TLS CA/hostname 匹配的 bundle；若证书 SAN 绑定 IP 地址，使用中继监听在 `127.0.0.1` 而 invite `--addr 127.0.0.1:<relay_port>`，上游用同机服务端实际端口即可，SAN 仍是 `127.0.0.1`，证书完全匹配）。数据集：单个 `256 MiB`（`--ranged-large-mib` 可调）随机文件 + 少量小文件。场景参数：`rtt_ms=80`（双向各 40ms）、`limit_mbps=100`。客户端先预置文件到服务端（通过另一客户端上传，不计时），计时客户端下载收敛。
   - `smallpack_mass_upload`：`20000` 个 `1024` 字节随机小文件（`--pack-files` / `--pack-size` 可调），首次上传收敛，记录墙钟秒数、文件/秒；服务端记录连接峰值 FD（Linux 下读取 `/proc/<server_pid>/fd` 数量采样最大值，macOS 下用 `lsof -p <pid> | wc -l` 可选或跳过记 `null`），并记录结束后 ingest 残留数（`server status`/sqlite 只读查询 ingest 会话与 `.part` 清理情况）。
   - `longpoll_fanout`：启动 `N=8` 个（`--fanout-clients` 可调）无头客户端 `run` 子进程挂长轮询同步同一 Space，第 1 个客户端作为写入者每秒提交 20 个小文件（共 20 轮），其余 7 个为只读接收方；通过各客户端目录文件落盘 mtime 测量「写入者提交完成 → 其他客户端本地文件出现且内容正确」的端到端可见延迟，报告 p50 / p95 / max（单位 ms）。测完终止所有 `run` 子进程（`terminate()` + 超时 `kill`）。
4. **内嵌延迟/限速 TCP 中继的正确实现要求**（写进代码注释防误改）：
   - 禁止在双向 pump 循环里简单 `recv(); sleep(delay); send()`——这会把并发数据流按 chunk 串行化、人为压低吞吐。
   - 用 `selectors.DefaultSelector()` 非阻塞事件循环（单线程同时管理所有活跃连接的上下游方向，或每条流两个方向各一个线程 + 延迟队列）。推荐单线程 `selectors` 事件循环：维护上行、下行两个 `deque` 元素 `(deliver_at: float, dst_socket, bytes)`；收到 socket 数据时入队 `now + delay_one_way`；循环按「最近一个到期项时间」计算 `select` 超时，只把 `deliver_at <= now` 的字节流 `send` 给目标 socket（处理 partial send 余量缓冲）；限速用简单令牌桶（`rate_bytes_per_sec` 按单调时钟补充令牌，只有令牌足够时才从入队侧 `recv`，从而施加背压而不是无界内存缓冲）。
   - 中继线程在场景结束通过 `threading.Event` 立即停止，所有 daemon 线程有界退出，不泄漏到后续场景。

**验收标准**：
- `python3 scripts/bench_sync.py --suite default` 输出指标键与基线版本一致。
- `python3 scripts/bench_sync.py --suite all --repetitions 3 --json-out /tmp/bench_base.json` 一次跑通无异常，中继场景结束后中继端口释放、无残留子进程。
- 用 `fa4a5bc` 构建 `cargo build --release --locked` 二进制采集一份基线 JSON 保存在临时目录（不入 git 大 JSON 文件，只把关键中位数回填到本文 §9 表格）。

---

### 阶段 1：帧编码、内存拷贝与下载传输热路径（不改线上协议）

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

#### T2 大文件范围下载：同连接流水线多区间请求、`write_at` 去锁、免双哈希与叶缓冲复用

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
3. 新接收函数 `recv_one_item_range_from_server`（替代 `recv_range_from_server`，若无其它调用方则替换；保留一个薄封装或直接内联进 `download_ranges_on_conn`）：
   - 校验 `DownloadFileStart`：`s.index == expected_index`、`s.offset == start`、`s.size == task.size`、`s.content_hash == task.hash.as_slice()`（`Bytes`/`Vec` 比较用切片）。
   - 循环收块：校验 `DownloadChunk` `c.index == expected_index`、`c.offset == start + received`、`!c.data.is_empty()`、`received + c.data.len() <= len`；`limiter.throttle(...)` 位置保持读块前（与原 `2124-2126` 一致）。
   - `DownloadFileEnd`：校验 `end_msg.index == expected_index`，随后 `break`。**不再计算客户端 `range_hasher`、不再比对 `end_msg.content_hash`**。
     - 安全性依据（写进代码注释）：传输完整性由 TLS 1.3 AEAD 保证；磁盘写入偏移与字节正确性由每个 1 MiB 叶哈希以及整文件完成后 `content_hash_from_leaves(task.size, &all_leaves) == task.hash`（`lib.rs:2512`）强校验；服务端对 `length > 0` 请求返回的范围 BLAKE3 只是重复摘要，客户端不核对它不降低端到端一致性保证。若最终根哈希不符，现有逻辑已会删除暂存与 manifest 下轮全量重下（`lib.rs:2520-2527`）。
   - `received != len` 报错不变。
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

#### T3 `RangeManifest` 改追加式二进制日志（兼容旧 JSON 迁移）

**涉及文件**：`crates/client-engine/src/lib.rs:1886-1965`（`RangeManifest` 定义、`load/get/insert/write_atomic/remove_file`）、`2380-2410`（加载与清理损坏区间调用 `write_atomic` 处）、`2520-2560`（`manifest.remove_file()` 调用处）

**改动设计**：

1. 路径与文件格式：
   - 新日志路径：`PathBuf::from(format!("{}.ranges.log", stage_path.display()))`；旧 JSON 路径记为 `legacy_json_path`（`...ranges.json`）。
   - 文件头固定 8 字节：`MAGIC = b"HSDLMG01"`。
   - 每条记录格式（全部小端序）：
     - 定长头 28 字节：`start: u64`（8B）+ `end: u64`（8B）+ `leaf_count: u32`（4B）+ `tag`（8B，取 `blake3::hash(payload_bytes)` 的前 8 字节，其中 `payload_bytes` 定义为 `start_le || end_le || count_le || leaves_raw`）。
     - 紧随其后 `leaf_count * 32` 字节原始叶哈希（不做 hex、不转 String）。
     - 编码时直接构造一个 `Vec<u8>`（大小 `28 + count*32`，32 个叶只需 1024 字节，极小）：先写 `start/end/count` 占位，拷贝各 32B 摘要，最后算 tag 写入 `[20..28]`。
2. 结构改为单锁，消除原 `io_lock` 与 `entries` 双锁嵌套：
   ```rust
   struct RangeManifest {
       path: PathBuf,              // .ranges.log
       legacy_json_path: PathBuf,  // 旧 .ranges.json（只用于 load 迁移与清理删除）
       inner: std::sync::Mutex<ManifestInner>,
   }
   struct ManifestInner {
       entries: BTreeMap<(u64, u64), Vec<Digest>>,
       file: File,                 // 以 read(true) + OpenOptions append 模式打开，写指针始终位于已解析的有效末尾
   }
   ```
3. `load(stage_path)`：
   - 打开（不存在则 `create(true).read(true).append(true)` 并写入 `MAGIC`；已存在则先只读解析有效前缀）：
     - 若文件为空（长度 0）：写入 `MAGIC`。
     - 否则若前 8 字节不是 `MAGIC`：视为损坏文件，备份不必留，直接覆盖重建为新空日志（解析结果回退读 legacy JSON，若有）。
     - 从偏移 8 起循环解析：剩余不足 28B → 停止；解析 `start/end/count`（检查 `count <= 1_048_576` 防垃圾值越界分配）；剩余不足 `count*32` → 停止；算 tag 不符 → 停止；校验 `end > start` → 插入内存 `entries`（同区间后出现的记录覆盖先出现的，后写优先）；记录最后一个有效结束位置 `valid_end`。
     - 若 `valid_end < file_len`：打开时先 `set_len(valid_end)` 截断残缺/损坏尾巴再 `SeekFrom::Start(valid_end)` 定位（`OpenOptions` 用 `.append(true)` 时 Unix 写永远到 EOF，因已 `set_len(valid_end)` 故 EOF 即 `valid_end`，天然一致；同时去掉 `.append` 只用 `write` + 手动定位也可，统一用 `append(true)` + `set_len(valid_end)` 最稳）。
   - 若 `legacy_json_path` 存在：读取旧 JSON 解析（沿用原 `parse_range_key`、`digest_from_hex` 解析逻辑），对 `.log` 中不存在的区间补入，然后调用一次 `compact_inner` 把合并结果重写为新 `.log` 并删除旧 `.json`。
   - 保留 `load` 之后由调用方执行的「按网格白名单过滤 + `read_range_leaves` 重读磁盘核对」（`lib.rs:2378-2389`）完全不变。
4. 方法签名与行为：
   - `contains(&self, start: u64, end: u64) -> bool`：锁内 `entries.contains_key` 不 clone Vec。`get` 若只剩测试使用保留 `#[cfg(test)]` 或普通方法，调用处 `2176` 改用 `contains`。
   - `insert(&self, start: u64, end: u64, leaves: Vec<Digest>) -> Result<(), String>`：编码单条记录 → 锁内 `inner.file.write_all(&rec)?`（**不调用 `sync_all`**，注释写明 §2.2 第 3 条的依据）→ `inner.entries.insert((start, end), leaves)`（先写日志成功后更新内存；若写失败返回 Err，该区间未记录成功下轮重下）。不需要 `io_lock` 外部排序，单锁已保证记录原子追加不交错。
   - 原 `write_atomic(&self, json: &str)` 调用点改为 `compact(&self) -> Result<(), String>`：锁内新建 `<log>.tmp`（用 `legacy_json_path.with_extension("tmp")` 或 `path.with_extension("log.tmp")`，确保与旧清理路径一致）写入 `MAGIC` + 遍历当前 `entries` 顺序写所有记录 → `tmp.sync_all()`（压实极少发生，保留一次刷盘）→ `fs::rename(tmp, &self.path)` → 用 `OpenOptions` 重新打开新文件 `append` 并把新 `File` 存入 `inner.file`（后续 append 写到新 inode 而非已 unlink 旧 inode，**这一步不可漏**）。
   - `remove_file(&self)`：删除 `.log`、`.log.tmp` 以及 `legacy_json_path`。注意 `remove_file` 后 `inner.file` 句柄可能仍开着（Unix 下删除无碍），若调用方之后不再使用 manifest（当前 `remove_file` 都在收尾/放弃分支），在锁内可选关闭由 Drop 处理。原 `.with_extension("tmp")` 清理逻辑同步改成正确的新临时文件名。
   - **7 天 TTL 暂存清扫同步覆盖**：`.hoping-sync-stage` 的定期清扫逻辑目前按 `dl-ranged-`/`dl-one-` 前缀和扩展名筛选文件（grep 现有清扫函数确认条件），把 `.ranges.log` 和 `.log.tmp` 后缀加入白名单清理条件，确保失败任务遗留的孤儿清单在 7 天后一并清理，不永久残留。

**测试**：
- 单元测试 `manifest_append_log_ignores_torn_tail_and_recovers`：插入 10 个区间，手动往文件末尾 append 半条垃圾字节，重新 `load` 后 10 个区间全在且文件长度被截回有效末尾，继续 `insert` 第 11 个区间再 `load` 全部可读。
- 单元测试 `manifest_legacy_json_migrates_and_deletes_json`：按旧格式写 `.ranges.json`，`load` 后 `.log` 存在、`.json` 被删除、数据一致；清理删除后 `.log` 不存在。
- 单元测试 `manifest_concurrent_inserts_and_compact_do_not_lose_records`：4 线程并发 `insert` 不同区间同时另一轮触发一次 `compact`，结束后重新 `load` 记录数与内容完全一致（验证换 inode 后写指针没写进旧文件）。

**验收标准**：上述单测与现有断点续传网络测试全绿；大文件下载不再每 32 MiB 产生 fsync。

---

#### T4 小文件下载：整文件语义免双哈希、批内并发 fsync、在途窗口与领取优化

**涉及文件**：`crates/client-engine/src/lib.rs:2565-2572`（常量）、`2625-2645`（`SmallWorkQueue::claim`）、`2861-2955`（`send_small_batch_request`、`read_one_small_item`）、`2725-2804`（`run_small_pipeline_on_conn`）、`download_multi` 小文件阶段（约 `2288-2335`）

**改动设计**：

1. **整文件请求消除服务端范围哈希**：
   - `send_small_batch_request` 中 `DownloadItem` 改 `offset: 0, length: 0`（`length: 0` 在服务端表示「从 offset 到末尾」，offset=0 即整文件；`whole_file = true` 使服务端 `range_hasher = None`，`done_hash` 直接为 `item.expected_hash`，`engine.rs:1848,1876`）。此函数只在 `CAP_RANGE_DOWNLOAD` 分支路径使用，能力协商不变。
   - `read_one_small_item` 删除 `range_hasher`；`DownloadFileEnd` 分支改为校验 `end_msg.content_hash == task.hash`（直接比较 32 字节目标内容哈希，空文件和非空文件统一成立，因为服务端整文件模式返回的就是 `item.expected_hash`）；函数末尾原有的 `content_hasher.finalize()? == task.hash` 协议哈希核验完整保留。
2. **移除收帧循环内同步 `file.sync_all()`，改为批内并发 fsync**：
   - `read_one_small_item` 不再 `file.sync_all()`，成功时返回 `Result<(u64, PathBuf, File), String>`（把打开写入的 `File` 句柄原样返回，注意它是 `.write(true).create(true).truncate(true)` 打开的，Unix/Windows 对 `sync_all` 调用没有只读限制，现有代码也是用该句柄调 `sync_all` 的）。失败时维持现状 `drop(file)` 并 `remove_file(tmp)`。
   - 新增私有结构 `SmallFsyncPool`（在 `download_multi` 小文件阶段开始时创建一次，包在 `Arc<SmallFsyncPool>` 或按引用传给各小文件 worker）：
     - 固定工作线程数 `FSYNC_THREADS: usize = 4`（可通过常量调整；4 线程足以并行提交/等待 SSD/NAS 写回，又不至于像 64 并发那样打爆磁盘队列）。
     - 队列：`std::sync::mpsc::sync_channel::<(File, std::sync::mpsc::Sender<Result<(), String>>)>(256)`，接收端 `Arc<Mutex<Receiver<...>>>`。**worker 循环写法必须是「锁内 `recv()` 取出 job → 立即释放锁 → 在锁外执行 `file.sync_all()` 并回传结果」**，若持锁执行 `sync_all` 会把 4 个线程又变成串行！
     - 任务句柄 `type FsyncTicket = std::sync::mpsc::Receiver<Result<(), String>>`。
     - `Drop for SmallFsyncPool`：`self` 持有 `Option<Sender>`，Drop 时先 `take()` 关闭发送端，再 `join` 全部 4 个 worker `JoinHandle`（worker 在所有 sender 丢弃且队列排空后退出），保证 `download_multi` 返回时没有任何后台线程还在触碰本批 `.part` 文件。
   - `run_small_pipeline_on_conn` 改造（`SmallDlShared` 增加 `fsync_pool: &SmallFsyncPool` 字段，或作为参数传入）：
     - 用两个位置计数消除歧义：`confirmed_front`（当前队首批次中**已 fsync 成功并已放入 `done_out`** 的 item 数）和 `read_pos`（当前队首批次中已从网络读完并投入 fsync 池的 item 数）。
     - 每轮开始消费队首批时，维护 `batch_files: Vec<(usize /*task_idx*/, u64 /*bytes*/, PathBuf /*tmp*/, FsyncTicket)>`（只存放本队首批当前未确认的条目）。
     - 调 `read_one_small_item` 成功：`*net_bytes += b`、`in_flight_bytes -= size`、提交 `fsync_pool.submit(file)` 得 ticket，`batch_files.push((task_idx, b, tmp, ticket))`、`read_pos += 1`。注意此时**不更新 `done_out`、不 `progress.bump`、不推进 `confirmed_front`**。
     - 当 `read_pos == in_flight.front().unwrap().len()`（本批全部读入暂存）：依次 `ticket.recv()` 收集 fsync 结果：
       - 若前 `k` 个全部 `Ok`：把这 `k` 个的 `(task_idx, tmp)` 依次 push 到 `done_out`、`progress.bump("正在下载文件", 1, bytes)` 累加或逐个 bump；然后若 `k == batch_files.len()`（全批刷盘成功）→ `in_flight.pop_front()`、`confirmed_front = 0`、`read_pos = 0`、`batch_files.clear()`、`queue.complete_batch()`；若第 `k` 个（0 ≤ k < len）失败 → 将已刷盘的前 `k` 个确认为完成（把 `confirmed_front += k`），清空剩余未刷盘 ticket（接收端 drop 后 fsync worker 发送结果失败自动忽略，文件仍安全留在磁盘，重试会覆盖写），走现有错误处理分支构造 `remaining` 归还队列并 `return Err` 换连接。
     - 所有构造 `remaining` 交给 `queue.return_items` 的早退分支（包括 `queue.is_aborted()` 分支、`send_small_batch_request` 失败分支、读取 `Err` 分支），对队首第 0 个批次的切片起点**一律使用 `confirmed_front` 而不是 `read_pos`/`done_front`**，后续预发批次起点仍为 0：
       ```rust
       for (pos, b) in in_flight.iter().enumerate() {
           let start = if pos == 0 { confirmed_front } else { 0 };
           remaining.extend_from_slice(&b[start..]);
       }
       ```
       这样未确认 fsync 的已读文件（即使 `.part` 已在磁盘上）也会被归还队列重新下载并 truncate 覆盖，绝无「未刷盘文件被当作已完成落盘」的可能，同时已成功 fsync 的文件绝不重复下载。
3. **流水线窗口常量与领取策略**：
   - `SMALL_DL_PIPELINE_BATCHES` 从 8 改为 `64`，`SMALL_DL_PIPELINE_BYTES` 从 `16 MiB` 改为 `64 MiB`（`64 * 1024 * 1024`）。保留 `force = in_flight.len() < 2` 至少 2 批保底。
   - `SmallWorkQueue::claim`：改为从队首起向后扫描最多 `CLAIM_SCAN_LIMIT = 32` 个候选批次（`self.queue.iter().take(32).position(...)`），取第一个满足 `force || batch_bytes(batch, tasks) <= budget_left` 的位置 `pos`；若找到则 `self.queue.remove(pos).unwrap()` 并 `in_progress += 1` 返回；都找不到返回 `None`。`claim` 返回后 `in_progress` 计数与现有 `complete_batch`/`return_items` 扣减逻辑完全不变（与批次在原 `queue` 中的位置无关）。

**测试**：
- 单测更新：`SmallWorkQueue` 现有单测适配新的 `claim` 跳过逻辑；新增 `small_queue_claim_skips_oversized_head_batch`（队首大批超预算、后续小批可领，小批领完后大批仍可被 `force` 或足够预算领取，无饥饿死锁）。
- 集成测试（`network_sync.rs`）：
  - 现有 `> 流水线窗口数量的小文件`、代理断流重试、限速收敛测试全部必须绿。
  - 新增 `small_downloads_fsync_failures_do_not_commit_unsynced_items`（可选，若难以注入 fsync 失败可用单测直接测 `confirmed_front` 归还切片纯函数）：提取一个纯函数 `collect_unconfirmed_remaining(in_flight, confirmed_front) -> Vec<usize>` 做单测，断言无论在哪一批中断，已确认 item 不在归还列表中、未确认 item 恰好各出现一次且无遗漏。

**验收标准**：小文件下载网络收包不再逐文件等 fsync；`tiny_dl_4k` 场景墙钟时间与文件/s 相比基线提升并如实记录；代理断流测试无重复计数/死锁。

---

#### T5 服务端下载读取移出 Tokio worker、去重复 `checked_join` 与 buffer 复用

**涉及文件**：
- 根 `Cargo.toml`（`workspace.dependencies.tokio` features 列表加 `"fs"`）
- `crates/server/src/engine.rs:1822-1882`（`handle_download_files`）及 `lib.rs` re-export 若需类型无需变

**改动设计**：
- `tokio` workspace features 增加 `"fs"`（不引入任何新 crate，只是开启 tokio 自带的阻塞线程池文件封装；确认 `Cargo.lock` 无包版本变化）。
- `handle_download_files`：
  1. 预检部分（`checked_join` + `fs::metadata` + `is_file` + `end` 溢出与边界计算 + `modified()`）整段移入 `tokio::task::spawn_blocking` 闭包执行，返回 `Result<Vec<DownloadSource>, String>`，其中：
     ```rust
     struct DownloadSource {
         item: DownloadItem,
         full_path: PathBuf, // 预检时已 checked_join 得到的路径
         size: u64,
         mtime_ns: i64,
         end: u64,
     }
     ```
     预检仍保持「先全部预检通过再发任何字节」的原语义（任一文件非法整批拒绝，客户端 T17 会隔离该批重试，行为不变）。
  2. 发送循环改为 `for (index, src) in sources.into_iter().enumerate()`：
     - `let mut file = tokio::fs::File::open(&src.full_path).await...`（直接用预检得到的 `full_path`，**删除发送循环里的第二次 `checked_join`**；预检 `checked_join` 已拒绝符号链接，安全强度不低于原代码「预检一次 + 发送前再拼一次」）。
     - `tokio::io::AsyncSeekExt::seek`（`offset > 0` 时）、`tokio::io::AsyncReadExt::read`（`use tokio::io::{AsyncReadExt, AsyncSeekExt};`）。
     - `let mut buf = vec![0u8; LEAF_SIZE as usize];` **移到文件循环外**一次分配，所有文件、所有批次连接内复用。
     - 保留 `range_hasher` 服务端逻辑（旧客户端与新客户端非整文件请求仍需要 `DownloadFileEnd.content_hash`；T4 客户端发 `length=0` 后自动走 `whole_file` 不算 `range_hasher`）。
     - `DownloadChunk` 的 `data` 用 `Bytes::copy_from_slice(&buf[..count])`（T1 已改字段类型）；`DownloadFileEnd` 用 `send_msg_no_flush`，每个请求批末尾（`sources` 循环结束后）调用一次 `framed.flush().await`（若 `sources` 为空也正常返回）。

**测试**：
- 现有范围下载、越界拒绝、`offset != 0 && length == 0` 拒绝、符号链接拒绝测试全绿。
- 新增（若现有未覆盖）单测/集成断言：一个批里第一个合法、第二个文件不存在时仍整批拒绝且不发出第一个文件的数据；正常批内文件内容与 offset 一致。

**验收标准**：服务端下载读盘与 `lstat` 不再在 Tokio worker 线程执行；单文件 1KB 下载不再分配清零 1 MiB buffer；下载路径深度 6 的文件不再产生约 15 次路径 `lstat`。

---

### 阶段 2：长轮询解耦、连接复用与批次负载瘦身

#### T6 独立长轮询控制连接、空闲超时跳过重扫与长轮询响应直接消费

**涉及文件**：
- `crates/client-engine/src/lib.rs:301-320`（`ClientEngine` 字段，注意以实际定义区间为准）、`348-398`（`idle_long_poll_sync`）、`460-490`（构造函数初始化字段）、`530-580`（`ensure_local_watcher` 回调）、`583-655`（`sync_once_inner` 与 `run_loop_with`）、`3216-3365`（`RoundContext` 与 `run_round` 的 `ClientBatch` 请求与结果接收段）
- `src/remote_tasks.rs:360`（桌面传 `long_poll_ms` 处，无需改结构，只需确认语义）、`ui/index.html:43`（默认 `poll_ms` 值 2000 调整为 10000，`max` 15000 调整为 25000，标签文案不变）、`src/remote_tasks.rs:575`（校验区间 `100..=15_000` 调整为 `100..=25_000`）

**现状问题**：
- `idle_long_poll_sync` 直接操作主数据会话 `session.framed`（`lib.rs:352-397`），本地唤醒或关闭时 `*session_slot = None` 把主 TLS 连接一起丢弃；下一轮重建 TCP+TLS+Hello（约 3 RTT）+ 全量扫描。
- 长轮询收到服务端响应时返回 `matches!(r, Ok(Some(_)))` 只返回 bool（`lib.rs:384`），响应体里的 `events` 被丢弃，下一轮 `run_round` 又用旧 `last_server_rev` 重发一次 `ClientBatch` 把事件拉回来。
- 长轮询超时（服务端 2s 后返回空结果）后外层 `loop` 无条件跑完整 `sync_once_sync()`（`lib.rs:627-655`），每 1–2 秒做一次全目录 `WalkDir` 和两轮全量 SQLite 读取。若 `local_notify` 在同步轮期间已有存积 permit，进入长轮询后立刻被唤醒又丢连接。

**改动设计**：

1. `ClientEngine` 新增字段（在 `new` 初始化）：
   - `control_framed: Option<TlsFramed>`：专用于空闲长轮询的持久 TLS 连接，**与 `self.session` 主数据连接物理隔离**。
   - `prefetched_lp: Option<ClientBatchResult>`：长轮询已拉回的事件结果，暂存给下一轮 `run_round` 直接消费。
   - `local_dirty_hint: std::sync::Arc<std::sync::atomic::AtomicBool>`：初始 `false`。
   - `last_full_scan: Instant`：初始化为 `Instant::now()`（首轮 `sync_once_sync` 后更新）。
2. `ensure_local_watcher` 去抖线程里（`lib.rs:571-572`）：在 `signal.notify_one();` 前一行加 `dirty_hint.store(true, Ordering::Relaxed);`（`dirty_hint` 为 `self.local_dirty_hint.clone()` 捕获进线程闭包）。所有会触发 `signal.notify_one()` 的路径都同步置该标志。
3. 新增枚举与返回值（替换 `idle_long_poll_sync` 签名，不再接收 `session_slot`）：
   ```rust
   enum IdleLpOutcome {
       LocalWakeup,                 // 本地文件事件或进入前已有 dirty_hint
       ServerChanged(ClientBatchResult), // 服务端推送了需消费的新事件/快照要求
       IdleTimeout,                 // 服务端正常回复但无新事件（长轮询超时回复）
       ClosedOrError,               // 控制连接断开/超时/关闭信号
   }

   fn idle_long_poll_sync(
       store: &ClientStore,
       cfg: &ClientEngineConfig,
       local_identity: &str,        // 不用时以下划线前缀标注
       control_slot: &mut Option<TlsFramed>,
       cursor: i64,
       filter_version: u32,
       wait_ms: u32,
       wakeup: Option<Arc<tokio::sync::Notify>>,
       dirty_hint: &std::sync::atomic::AtomicBool,
       mut shutdown_rx: watch::Receiver<bool>,
   ) -> IdleLpOutcome
   ```
   执行步骤：
   - 入口先检查：若 `dirty_hint.load(Relaxed)` 为 true → 直接返回 `IdleLpOutcome::LocalWakeup`（**不打开控制连接、不发任何请求**）。若 `*shutdown_rx.borrow()` → 返回 `ClosedOrError`。
   - 若 `control_slot.is_none()`：调用 `open_stream_hello(cfg, format!("lp-{}-{}", std::process::id(), conn_seq), &rt)` 建立独立控制连接（`conn_seq` 用 `AtomicU64` 自增保证客户端内唯一），存 `*control_slot = Some(framed)`。失败则 `control_slot = None` 返回 `ClosedOrError`。
   - 取当前 `filter_version` 优先传主会话的 `session.filter_version`（外层传入），`cursor` 取 `store.space_state(&space_key)` 最新 `last_server_rev`（无则 0）。
   - 发送 `ClientBatch { client_cursor: cursor, filter_version, ops: Vec::new(), wait_ms }`（`send_req` 走控制连接）。发送失败 → `control_slot = None`、返回 `ClosedOrError`。
   - `recv_fut = control_slot.as_mut().unwrap().recv::<ServerEnvelope>()`；`rt.block_on` 内 `tokio::time::timeout(Duration::from_millis(u64::from(wait_ms) + 5_000), tokio::select! { ... })`：
     - `r = recv_fut`：
       - 若 `Ok(Some(env))` 且 `env.payload == Some(ServerPayload::ClientBatchResult(res))`：**控制连接干净可复用**（保留 `control_slot` 供下次长轮询复用，不再关闭！）。若 `res.need_snapshot || !res.events.is_empty() || res.head_rev > cursor` → 返回 `ServerChanged(res)`；否则返回 `IdleTimeout`（正常超时回复，连接照样干净复用）。
       - 其它（收到非预期帧、`Ok(None)`、`Err`）：`control_slot = None`，返回 `ClosedOrError`。
     - `_ = wakeup.notified()` 分支 → 返回 `LocalWakeup`（`wakeup` permit 已被消费；控制连接**必须**置 `None` 丢弃，因为服务端之后可能把迟到的 `ClientBatchResult` 发到这条连接上，留下未读帧！但主 `session` 完全不动）。
     - `_ = shutdown_rx.changed()` → `control_slot = None`，返回 `ClosedOrError`。
     - 外层 `timeout` 超时（服务端超时未回复）→ 控制连接可能随后补发迟到响应，**置 `control_slot = None` 丢弃**，返回 `ClosedOrError`。
4. `run_loop_with` 外层循环改造（`lib.rs:623-658`）：
   - 引入 `let mut skip_next_round = false;`、`let mut lp_fail_ms = 500u64;`。
   - 循环开头若 `*shutdown.borrow()` → `return Ok(())`。
   - 若 `!skip_next_round`：先 `self.local_dirty_hint.store(false, Ordering::Relaxed)`（先清标志再扫描，扫描过程中产生的新事件会重新把标志置 true），执行 `self.sync_once_sync()` 与 `on_round(&result)`；`Ok` 时 `backoff_ms = 500`、`self.last_full_scan = Instant::now()`；`Err` 时走现有退避分支（原逻辑保留，sleep 可被 `shutdown` 打断）并 `continue`。若 `skip_next_round` 为 true，跳过本轮完整同步并把它复位为 `false`（随后直接进长轮询）。
   - 进入长轮询分支（`wait_ms > 0`）：
     - 在调用前再查一次 `self.local_dirty_hint.load(Relaxed)`：若为 true → `continue` 外层循环立即跑同步轮（不开控制连接）。
     - 调用 `idle_long_poll_sync(&self.store, &self.config, &self.local_identity, &mut self.control_framed, cursor, fv, wait_ms, self.local_notify.clone(), &self.local_dirty_hint, shutdown.clone())`（`cursor` 从 `self.store.space_state(&space_key)` 读，`fv` 取 `self.session.as_ref().map_or(0, |s| s.filter_version)`）。
     - 处理返回：
       - `LocalWakeup` → `lp_fail_ms = 500`、`skip_next_round = false`、`continue`（立即同步本地变更）。
       - `ServerChanged(res)` → `lp_fail_ms = 500`、`self.prefetched_lp = Some(res)`、`skip_next_round = false`、`continue`。
       - `IdleTimeout` → `lp_fail_ms = 500`；若 `self.local_dirty_hint.load(Relaxed)` 为 true 或 `self.last_full_scan.elapsed() >= full_reconcile_interval` → `skip_next_round = false`，否则 `skip_next_round = true`。
         - `full_reconcile_interval` 计算：`Duration::from_millis(self.config.poll_interval_ms.max(60_000))`（默认至少 60 秒做一次全量对账兜底；若用户显式配置了更大的 `poll_interval_ms` 则尊重更大值）。对 `long_poll_ms == 0` 的纯定时轮询模式走原有 `else` sleep 分支不变。
       - `ClosedOrError` → 检查 `*shutdown.borrow()` 则退出；若 `self.local_dirty_hint.load(Relaxed)` 为 true 则 `skip_next_round = false` 继续；否则做一段可被 `shutdown.changed()` 打断的 sleep（时长 `lp_fail_ms`，上限 5000ms，倍增退避）后 `skip_next_round = true`（只重连长轮询控制连接，不跑全量扫描轮）。
   - `sync_once` 单次调用模式（`sync-once` CLI）不走 `run_loop_with`，行为不变。
5. `run_round` 消费 `prefetched_lp`：
   - `RoundContext` 增加字段 `prefetched_lp: Option<ClientBatchResult>`（在 `sync_once_inner` 构造 `RoundContext` 时传 `self.prefetched_lp.take()`）。`sync_once_inner` 的 `result.is_err()` 分支同时清 `self.prefetched_lp = None` 和 `self.control_framed = None`（主会话都断了，服务端状态可能重置，长轮询预取结果不再信任）。
   - `run_round` 在 `let state = ...` / 本轮本地 diff 得出 `client_ops` 后，到 `lib.rs:3347` 发 `ClientBatch` 处：
     ```rust
     let use_prefetched = client_ops.is_empty()
         && ctx.prefetched_lp.as_ref().is_some_and(|r| {
             !r.need_snapshot && r.filter_version == session.filter_version
         });
     let result: ClientBatchResult = if use_prefetched {
         ctx.prefetched_lp.take().unwrap()
     } else {
         ctx.prefetched_lp = None; // 本地有提交或版本不匹配时丢弃预取结果
         send_req(&mut session.framed, ClientPayload::ClientBatch(ClientBatch {
             client_cursor: state.last_server_rev,
             filter_version: session.filter_version,
             ops: client_ops,
             wait_ms: 0,
         }), rt)?;
         match recv_res(&mut session.framed, rt)? {
             ServerPayload::ClientBatchResult(r) => r,
             _ => return Err("同步提交响应类型错误".into()),
         }
     };
     ```
     - 原理：若预取结果来自相同 `last_server_rev` 且 `filter_version` 一致、`ops` 为空，则 `prefetched` 里的 `events` 与现在重发一次空 `ClientBatch` 服务端会返回的 `events` 区间**完全等价**；若 `client_ops` 非空则走真实提交，服务端按 `state.last_server_rev` 返回完整连续增量，预取事件被安全丢弃无遗漏。
   - 注意 `RoundContext` 是按引用拆字段还是整体传参按现有代码风格适配（现有 `run_round(session, RoundContext { ... })` 内部用局部解构的话把 `prefetched_lp` 一并解构为 `mut prefetched_lp`）。
6. 桌面/无头参数微调：
   - `ui/index.html:43`：`max="15000"` → `max="25000"`，`value="2000"` → `value="10000"`。
   - `ui/app.js:119,149` 若有 fallback `|| 2000` 改 `|| 10000`。
   - `src/remote_tasks.rs:183` 数据库默认值保持 2000 不动（避免已存在任务的 `poll_ms` 被迁移改写），`575` 校验改为 `(100..=25_000)`。
   - `src/headless.rs` 默认 `--poll-ms`（若默认 1000）改为 `10_000`（`headless.rs:56-57`），`long_poll_ms` 下限钳制保持 50ms 不破坏显式测试传参。

**测试**：
- 单测（`lib.rs` 内部，用内存/临时 SQLite `ClientStore`）：
  - `prefetched_lp_is_used_when_local_ops_empty_and_version_matches`：构造带事件的 `prefetched_lp` 与不带事件的，验证选择逻辑分支正确。
- 集成测试（`crates/client-engine/tests/network_sync.rs`）：
  - `local_change_during_long_poll_keeps_main_session_alive`：客户端 `run_loop` 挂长轮询（`long_poll_ms=20_000`），通过服务端或外部 TCP 代理统计主会话连接（首个建立的 TLS 连接）TCP 建连次数；本地写入一个文件触发同步，断言远端（另一客户端）收到该文件、主会话未被重建（用测试代理计数器或 `Session` 内记录 generation 原子计数器在测试可见接口读取断言）。
  - `remote_commit_delivered_via_long_poll_without_second_pull`：A、B 两客户端长轮询，`poll_ms` 设 20s；A 提交一个文件，断言 B 在远小于 `poll_ms` 超时（例如 5s 内）落盘该文件；用代理统计 B 主连接上发出的 `ClientBatch` 次数不超过 2 次（首轮 1 次 + 可选空轮），证明没有「丢弃响应后重拉」。
  - `idle_long_poll_timeouts_skip_full_scan_until_reconcile`：单测提取 `should_run_round_after_lp(outcome_kind, dirty, elapsed, interval)` 纯函数覆盖各分支；集成层验证客户端空闲 2 个短 `poll_ms` 周期后无 CPU 紧循环且仍能在本地改动后正常同步。
  - 现有 `run_loop` / 关闭唤醒 / 退避相关测试全部通过。

**验收标准**：本地保存文件不再重建主数据连接；远端推送直接消费；空闲期不再每 1–2s 全树 `WalkDir`；`longpoll_fanout` 基准 p50/p95 可见时延相比基线下降。

---

#### T7 `TlsConnector` 缓存、辅助流跨阶段/跨轮复用、候选 IP 优选与按组 Prepare

**涉及文件**：
- `crates/net/src/tls.rs:100-115`（`client_connector`）及 `crates/net/Cargo.toml`（确认是否已有 `sha2`/`blake3` 依赖，若无则用 `std::collections::hash_map::DefaultHasher` 或直接用 `server_ca_pem` 原始 `Vec<u8>` 做 HashMap key —— **CA PEM 只有几 KB，直接以 `Vec<u8>` 作 key 最稳妥，不引入新哈希依赖**）
- `crates/client-engine/src/lib.rs:1078-1132`（`open_stream_hello_at` / `open_stream_hello`）、`1435-1780`（`lpt_partition`、`upload_multi`、`upload_group` 参数）、`2290-2490`（下载小文件 worker 与范围 worker 的连接创建/退出）、`3210-3290`（`run_round` 的 `prep_items` 与 `send_prepare_batched`）

**改动设计**：

1. **`TlsConnector` 复用（`crates/net/src/tls.rs`）**：
   - 模块级缓存：
     ```rust
     static CLIENT_CONFIG_CACHE: std::sync::OnceLock<
         std::sync::Mutex<std::collections::HashMap<Vec<u8>, std::sync::Arc<rustls::ClientConfig>>>
     > = std::sync::OnceLock::new();
     ```
   - `client_connector(ca_pem: &[u8])` 先查缓存命中则复用同一个 `Arc<ClientConfig>` 构建 `TlsConnector`（`TlsConnector::from(arc_cfg)` 克隆 `Arc` 本身极轻）；未命中构建新 `ClientConfig` 后插入缓存。缓存容量上限设为 16 个 CA PEM key（超过 16 个不缓存直接新建，防测试里随机 CA 无限堆积）。返回类型保持 `tokio_rustls::TlsConnector` 不变。
   - 效果说明（写进注释，避免夸大）：rustls 会话 ticket 缓存在 `ClientConfig` 内，复用 `Arc<ClientConfig>` 后 TLS 1.3 会话恢复（PSK）真正生效；TLS 1.3 下仍约 1 RTT 握手（不宣称省掉 1 个网络 RTT），收益是省去证书链传输和签名验签的 CPU 与字节、以及跨连接状态一致性。

2. **候选 IP 优选与超时收紧**：
   - `ClientEngine` 增加字段 `preferred_server_addr: Option<String>`（构造时初始化为 `None`）。
   - `open_stream_hello` 保持现有签名用于静态调用处（测试、standalone），新增内部方法或在 `ClientEngine` 上封装 `open_helper(&self) -> Result<TlsFramed, String>`：
     - 排序候选地址列表：若 `preferred_server_addr` 为 `Some(p)`，把 `p` 排到候选列表首位，其余候选保持原顺序（去重）。
     - 顺序尝试候选，调 `open_stream_hello_at`；成功后记录 `self.preferred_server_addr = Some(成功地址.clone())`（需要可变访问：在 `upload_multi`/`download_ranges_multi` 等拿 `&ClientEngineConfig` 的函数中无法改 `ClientEngine` 字段 —— 因此把 `preferred_addr` 做成 `Arc<std::sync::Mutex<Option<String>>>` 放进 `ClientEngineConfig` 或在 `upload_multi`/`download_ranges_multi` 参数中传共享的 `&Arc<Mutex<Option<String>>>`；更简洁：在 `ClientEngineConfig` 加内部共享字段或包一层 `Arc` 环境变量不可行。**最干净做法**：给 `ClientEngine` 存 `helper_state: Arc<HelperPoolState>`，其中 `struct HelperPoolState { mutex: Mutex<HelperPoolInner> }`，`HelperPoolInner { conns: Vec<Option<TlsFramed>>, preferred_addr: Option<String>, seq: u64 }`，然后把 `Arc<HelperPoolState>` 通过 `UploadContext` / `download_multi` 参数传下去）。采用这个 `Arc<HelperPoolState>` 方案，`upload_multi` 和 `download_multi` 多带一个参数或在 `cfg` 已有参数列表加一个 `helpers: &HelperPool` 引用即可。
   - `open_stream_hello_at` 超时调整（`lib.rs:1080-1115` 附近）：
     - 单候选 TCP connect 超时从 15s 改为 `3s`（常量 `CONNECT_TIMEOUT = Duration::from_secs(3)`）。
     - TLS 握手超时 `8s`（原 15s），Hello/Welcome 超时 `15s`（原 30s）。这些仅作用于**新辅助流/控制流建立**（`open_stream_hello_at` 被 `open_stream_hello` 和主会话连接共用吗？主会话 `connect_session` 若也走 `open_stream_hello_at` 需注意主会话慢公网首次连接：3s 对公网 TCP connect 也很宽裕，8s TLS 握手含证书验签也宽裕，保留常量独立定义便于调整）。

3. **辅助流池 `HelperPool`**：
   - `struct HelperPool { inner: std::sync::Mutex<HelperPoolInner>, capacity: usize }`，`capacity = transfer_streams.clamp(1, 8) - 1`（N 条流 = 1 主会话 + N-1 辅助流）。`ClientEngine` 持有 `helpers: HelperPool`（按 `transfer_streams` 建好后跨轮存活），在 `sync_once_inner` 的 `RoundContext` 与 `download_multi` 参数中传 `&HelperPool`。
   - 方法：
     - `take_slot(&self, slot: usize) -> Option<TlsFramed>`：从槽位 `slot % capacity` 取出 `Option<TlsFramed>`（保证每个 worker 槽位索引唯一、不互相抢同一条流）。更简单的分配方式：`take_all(&self, count: usize) -> Vec<(usize, Option<TlsFramed>)>` 一次取出前 `count` 个槽位的 `(slot_index, conn)`，避免多个 worker 并发 `lock()` 抢同一个槽；使用完通过 `put_back(slot, Option<TlsFramed>)` 按槽归还。
     - `open_or_reuse_helper(&self, slot: usize, cfg: &ClientEngineConfig, rt: &Handle) -> Result<(usize, TlsFramed), String>`：若槽位里已有 `Some(f)`，直接返回 `(slot, f)`（不重新握手）；若为 `None` 则调 `open_stream_hello`（用优选地址列表与 3s 超时）建立新流返回。
     - 归还纪律（关键）：只有**协议流内字节已对齐、无未读响应帧残留**的连接才能以 `Some(f)` 归还；任何 `Err`、断流、校验失败、超时分支一律以 `None` 归还（或让流随 `Err` drop，槽位置 `None`）。判断标准：
       - `upload_group` 正常返回 `Ok(GroupUploadResult)`（已收到 `UploadsFinished` 并处理完所有结果）→ 干净，归还 `Some`。
       - `run_small_pipeline_on_conn` 返回 `Ok`（正常消费完队列且 `in_flight` 为空）→ 干净，归还 `Some`（现有 `SmallWorkerResult` 已区分 `main_replacement` 干净连接，照搬该语义：helper 分支返回 `clean_conn: Option<TlsFramed>`，出错 None）。
       - `download_ranges_on_conn` / 范围 worker 只有全部领到的区间完整收完才归还 `Some`，任一错误 None。
   - 线程模型：保留现有 `std::thread::scope`（不引入永久 worker 线程池），在进 `scope` 前主线程一次性 `let slots = helpers.take_all(num_helpers)`，每个 worker 闭包持有自己那份 `(slot_id, Option<TlsFramed>)`：
     - 进入闭包时优先用已有的 `Some(f)`；若 `None` 调 `open_stream_hello`（带上池的优选地址参数，或在 `HelperPool` 内部记录 `preferred_addr` 供 `open_stream_hello` 用重载版本 `open_stream_hello_with_pref`）。闭包结束时把最终干净流（或 `None`）连同 `slot_id` push 进 `Arc<Mutex<Vec<(usize, Option<TlsFramed>)>>>` 回收箱，`scope` 结束后由 `put_back` 归还 `HelperPool`。
     - 同一轮内「小文件下载阶段」用完归还的干净 helper 流，「大文件范围阶段」调用 `take_all` 时原样取回直接使用，**省去一轮握手**；跨轮 `sync_once` 之间同样保留。

4. **上传改为按组 Prepare（消除全量双 Prepare）**：
   - 现状：`run_round` 先在 `3251` 对全部 `prep_items` 调 `send_prepare_batched(&mut session.framed, ...)` 得到 `prepared` 构建 `work` 与 `skip_upload_ids`/`report.reused_bytes`，随后 `upload_multi`（`1703` 起）把 `work` 再分 `groups`，主线程跑组 0、helper 线程先 `send_prepare_batched` 各自组再 `upload_group`。
   - 改造步骤：
     - 把 `lpt_partition` 改为按「可排序键（文件 size）+ 条目数」的索引分组函数 `lpt_partition_indices(sizes: &[u64], max_groups: usize) -> Vec<Vec<usize>>`（原按 `UploadWork.size` 排序取 LPT 顺序完全等价，用索引组避免 `UploadWork` 在 Prepare 前就要构造 `missing_ranges`）。`max_groups = cfg.transfer_streams.clamp(1, 8).min(prep_items.len().max(1))`（与现有 `upload_multi` 分组数量公式保持一致，`1703` 附近核对实际公式）。
     - `upload_multi` 签名改为接收 `session_framed: &mut TlsFramed`、`prep_items: Vec<PrepareItem>`（未经 Prepare 的原始清单）以及本地 `root` 等所需上下文，**内部**完成分组和并行 Prepare：
       - 先取出 `num_helpers = groups.len() - 1` 个 helper 槽位连接（若无现成流则在 helper 线程里现场打开；主线程的组 0 Prepare 与 helper 线程建连/Prepare 天然并行）。
       - 每个组（组 0 用 `session_framed`，其余组用各自 helper 流）：
         1. 用该组 `prep_items` 子集调用 `send_prepare_batched`（注意把 `item.block_hashes` 一并带上，保持服务端差量判定输入不变）。
         2. 把返回的 `PreparedItem` 映射回本组 `UploadWork`：建一个本地 `HashMap<&str, &PrepareItem>`（key 为 `transfer_id.as_str()`）消除现有 `g.iter().find(...)` O(N²) 字符串查找（`1733`）。过滤 `skip_upload` 项，把被 `skip_upload` 的 `transfer_id` 和对应 `reused_bytes` 记入组结果。
         3. 调用 `upload_group(&mut framed, root, &helper_work, &group_ctx, &mut group_skipped)`。
         4. 返回组结果 `(ok_tids: HashSet<String>, fail_map: Vec<(String, String)>, skipped_tids: Vec<String> /* 已 skip_upload 的 */, vanished_paths: Vec<String> /* upload_skipped */, reused_bytes: u64, sent_bytes: u64, clean_helper: Option<TlsFramed>)`（组 0 主会话流由 `session_framed` 外部借用持有，干净与否按 `Ok` 决定是否由外层保留主会话）。
       - 所有组汇合后，父线程合并各组结果返回给 `run_round`：`reused_bytes` 求和、`skip_upload_ids` 合并所有 `skipped_tids`、`ok_transfers` 合并、`failed_transfers` 合并 `fail_map`、`upload_skipped` 合并 `vanished_paths`（`vanished_paths` 沿用现有 `upload_skipped` 的后续 outbox 清理逻辑 `lib.rs:3290-3315` 不变；`skip_upload_ids` 在 `3313` 用于排除服务端秒传跳过项不被记为失败，语义完全保留）。
     - 删除 `run_round` 中原 `3251-3277` 的全量主会话 `send_prepare_batched` 预循环，`send_prepare_batched` 变为只由每组在自己的连接上调用一次。
     - 检查主会话失败影响：组 0 在主会话上传若失败（`Err`），与现有行为一致外层 `run_round` 返回 `Err` 并丢弃主会话；helper 组失败沿用现有 `helper_skipped`/错误归集策略（保持原有「helper 失败是否让整轮失败」的行为不变：核对现有 `upload_multi` 汇合处 1750-1776 对组 0 与 helper 结果的处理 —— 实施时保持原判定逻辑原样搬移，只改 Prepare 的位置和流来源）。
   - `send_prepare_batched`（`lib.rs:1223-1248`）改流水线：
     - 构造好 `chunks: Vec<Vec<PrepareItem>>`（按 `PREP_FRAME_BUDGET = 3 MiB` 累计 `block_hashes` 字节预算的原分包规则不变）。
     - 第一遍循环 `for c in &chunks { send_req(framed, ClientPayload::PrepareUploads(PrepareUploadsRequest { items: c.clone() }), rt)?; }` 连续发出全部子批请求（若第 `k` 个发送失败直接返回 `Err`，此时流状态由调用方按失败废弃 —— `run_round` 遇 `Err` 会清主会话，helper 遇 `Err` 丢弃流）。
     - 第二遍循环 `for _ in 0..chunks.len() { match recv_res(framed, rt)? { ServerPayload::PreparedUploads(p) => out.extend(p.items), _ => return Err("PrepareUploads 响应类型错误".into()) } }`。
     - 单批（`chunks.len() == 1`）时先 send 一次再 recv 一次，与现状逐字节等价。

**测试**：
- `tls.rs` 单测：`client_connector` 两次用相同 PEM 调用产出的 connector 底层 `Arc` 共享（可通过 `Arc::ptr_eq` 测试内部函数或行为测试两次握手成功验证）。
- 集成测试（`network_sync.rs`）：
  - `helper_streams_are_reused_across_upload_download_rounds`：用本地 TCP 代理统计 TCP 连接建立总数（或记录 `Welcome` 握手次数），客户端连续跑多轮有上传+有下载的任务，断言后续轮次建连数显著少于「每轮新建 3 条 helper + 重握手」的基线（例如第 2、3 轮净新增连接数为 0，前提是无错误断流）。
  - `upload_groups_prepare_only_own_group_and_converge`：混合「秒传命中文件 + 增量差分大文件 + 普通新小文件 + 分多块 prepare（通过大量长路径或构造大 `block_hashes` 使 `prep_items` 超过 3 MiB 分包）」在 `transfer_streams = 4` 下同步收敛，校验 `reused_bytes` 报告准确、无重复上传、`skip_upload` 项不进 `failed_transfers`、所有文件字节一致。
  - `send_prepare_batched_pipelined_requests_match_sequential_results`：单元/集成测试构造需要 ≥3 个分包的大 Prepare 集合，断言返回 `PreparedItem` 顺序与请求 `transfer_id` 顺序一致（服务端顺序处理响应，客户端按序 `recv` 合并后顺序自然对应）。
  - 多 IP 场景测试沿用现有 IP 切换测试（`b0bf0ee` 提交覆盖的多 IP 切换测试）验证首选 IP 失效时切换到次优 IP 且后续辅助流优先走新地址。

**验收标准**：每轮不再全量双 Prepare；helper 流跨阶段/跨轮复用；多块 Prepare 流水发送减少 `N-1` 个串行 RTT；`bench_sync.py` 小批增量上传耗时下降。

---

#### T8 `ClientBatch` / 快照返回负载瘦身（仅裁剪旧客户端不读的冗余字段）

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
   - 顺带把 `handle_client_batch_sync` 内 4 次 `space_by_id` 减为 1 次（`1613` 查出 `space_now` 后传入规划/空分支/收尾块复用；注意提交事务后 `head_rev` 会推进，所以「提交前 space」和「提交后最新 `space_now`」要区分：**只缓存不变的字段或查一次的时机放在提交后**，提交前的 `space_by_id` 若 `plan_client_batch` 需要单独参数则由 T9 一并梳理；稳妥起见这里只合并**提交后** `1719`、`1725` 的重复查询与 `min_change_rev` 第二次重查中的冗余——第二次 `min_change_rev` 注释写着 “Re-check anyway”，但在同一 writer 连接 guard 未释放期间 `min_change_rev` 不可能被其他写事务改变，删掉第二次查询或保留一次即可，在 T12 统一用单事务保证后删）。

**测试**：
- `store`/server 集成测试：`batch_result_omits_redundant_server_entry_and_unchanged_filter_json`：
  - 普通 put 提交 → 断言 `ack.items[0].server_entry.is_none()`、`entry.is_some()`、`filter_json.is_empty()`；客户端同步后 `base_entries`、文件、`reused_bytes` 正确。
  - 冲突 put 提交（构造服务端先被另一方改动导致 conflict 副本，`detail_path != request_path`）→ 断言 `server_entry.is_some()` 且客户端两份文件都正确下载。
  - `pull_server` 场景（base 落后触发服务端恢复）→ 断言 `server_entry` 为 `None` 时客户端通过 `item.entry` 回退仍正确下载恢复文件。
  - 修改 Space `filter_version` 后客户端拉取 → 断言返回 `filter_json` 非空且内容正确；下一次 `filter_version` 一致的空拉取 → 断言 `filter_json` 为空字符串。
- 混跑语义核对：用旧版客户端逻辑（单独在测试中手工断言上述三个读取分支条件）验证收到新服务端响应行为不变。

**验收标准**：2000 文件提交的 `ClientBatchResult` 编码字节数相比基线显著减少（可用测试打印 `encoded_len()` 对比断言下降 >30%）；全量测试通过。

---

### 阶段 3：服务端 SQLite、SmallPack、锁粒度与维护窗口

#### T9 SQLite 语句预编译、`json_each` 固定 SQL 批量接口与 outbox/PRAGMA 优化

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
   - `enqueue_outbox_batch`（`505-546`）消除未变化 UPSERT：
     - 若 `ops.is_empty()` 直接返回。
     - 先收集本批所有 `op.path`，用一次 `SELECT path, payload_json FROM outbox WHERE space_id=?1 AND path IN (SELECT value FROM json_each(?2))`（`conn.prepare` 一次）把现有行读入 `HashMap<String, LocalOutboxOp>`（value 反序列化一次 `payload_json` 为 `LocalOutboxOp`；原实现也是每项 SELECT + 反序列化，改为一次查询批量反序列化）。
     - 循环 `ops`：`prev` 存在且 `prev.same_intent(op)` 为 true 时 → **直接 `continue`**，不做 `to_string`、不 UPSERT、不更新 `created_at`（保持原 `op_id` 和 `seq` 顺序，原本 `keep=true` 也是保留旧 `op_id`）。
     - 只对新增或 intent 变化的 op 执行 UPSERT（循环外 `tx.prepare` UPSERT 语句复用）。若 `same_intent` 不比较 `mtime_ns` 但原 UPSERT 会顺带更新 `mtime_ns`，需检查 `LocalOutboxOp::same_intent` 定义（grep `fn same_intent` 核对包含字段）：若 `same_intent` 漏了某会变化的字段，以 `prev.same_intent(op) && prev.mtime_ns == op.mtime_ns` 完整条件判断是否跳过，确保不丢 mtime 更新。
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

#### T10 ingest 元数据写放大收敛、reader 池真上限与 finish 收尾合并

**涉及文件**：
- `crates/core/src/range.rs`（`RangeSet::insert`、`from_ranges` 等，约 `1-120`）
- `crates/core/src/store.rs`：
  - `record_ingest_leaf_batches_multi`（`1172-1244`）
  - `complete_ingest_batch`（`1350-1374`）与 `IngestReady` 定义（调用点 `engine.rs:1489` 及测试 `store.rs:2447-2482`）
  - `prefill_ingest_leaves`（`1554-1584`）
  - `prune_file_blocks`（`1626-1630`）
  - `query_ingest_info`、`missing_ingest_ranges`（`1824-1838`）、`ServerStoreReader::with_conn`（`2037-2068`）、`query_ingest_leaf_hashes_if_complete`（`2006-2033`）、`ingest_leaf_hashes_if_complete`（`1558` 调用/方法处）
- `crates/server/src/engine.rs`：`verify_staged_upload`（`1529-1575`）、`recv_upload_stream` finish 并发调度（`1424-1493`）、`ServerRuntime` 结构定义（加全局 fsync 信号量字段，约 `40-100`）

**改动设计**：

1. **`RangeSet` 复杂度与 `ingest_ranges` 增量更新**：
   - 读 `crates/core/src/range.rs` 现有结构（`ranges: Vec<(u64,u64)>`）：
     - 新增/改用 `pub fn from_sorted_vec(ranges: Vec<(u64,u64)>) -> Self`：SQL 查出已有区间后已是按 `start` 主键有序，直接 O(k) 归并相邻/重叠项一次构建，不再循环调用 O(k) 的 `insert`（消除加载 O(k²) 分配拷贝）。
     - `insert(start, end)` 内部改用二分查找 `partition_point` 定位首个 `end >= start` 的候选区间下标，扫过所有重叠区间算出合并后的 `[lo, hi)` 与要替换的索引区间 `i..j`，用一次 `self.ranges.splice(i..j, std::iter::once((lo, hi)))` 原位替换（不分配新 Vec 全量拷贝）。
     - `record_ingest_leaf_batches_multi` 的区间持久化（`1214-1235`）：
       - 先 `SELECT start, end FROM ingest_ranges WHERE transfer_id=?1 ORDER BY start` 读入 `RangeSet::from_sorted_vec`；插入本批新叶区间得到新 `RangeSet`。
       - 持久化更新：比较新旧区间列表（`k` 通常很小，顺序上传时 `k == 1`）—— 若只有追加新区间（正常顺序上传场景：`new_ranges` 是旧列表 + 末尾一个区间或合并最后一个区间），只 `DELETE` 被合并影响的末尾行并 `INSERT` 新区间；通用稳妥写法：找出新旧列表的**最长公共前缀** `common_prefix`，只对公共前缀之后的区间执行 `DELETE FROM ingest_ranges WHERE transfer_id=?1 AND start>=?first_changed_start` 和循环 `INSERT` 新区间（循环外 `prepare` INSERT 语句）。顺序上传公共前缀到倒数第 1 项 → 每 32 MiB flush 只更新末尾 1 行而非整表全删全插；乱序碎片区间也能只动变化尾部。`tx.prepare` 循环外准备。
2. **`ingest_chunks` 叶哈希读取零堆分配与流式 outer 哈希**：
   - `query_ingest_leaf_hashes_if_complete`（`store.rs:2006-2033`）当前把每行 BLOB `Vec<u8>` 分配后收进 `Vec<Digest>`。提供两个内部版本：
     - 保留原接口给需要 `Vec<Digest>` 的地方（但改用 `row.get_ref(0)?` 的 `ValueRef::Blob(slice)` 直接 `let mut d = [0u8;32]; d.copy_from_slice(slice);`，**去掉每行 `Vec<u8>` 堆分配**；用 `stmt` 游标逐行推入预分配 `Vec<Digest>::with_capacity(expected_leaves)`）。
     - 新增 `fold_ingest_leaf_hashes_if_complete(conn, transfer_id, info, f: impl FnMut(&[u8;32]) -> Result<(), String>)` 或直接计算外层总哈希的专用函数 `ingest_content_hash_if_complete(conn, transfer_id) -> Result<Option<[u8;32]>, String>`：内部先查 `ingest_info` 得 `expected_size`，空文件直接返回 `content_hash_from_leaves(0, &[leaf_hash(&[])])`；查询 `SELECT idx, leaf_hash FROM ingest_chunks WHERE transfer_id=?1 ORDER BY idx`，逐行校验 `idx` 严格等于预期序号 `0,1,2...`（若区间已确认完整但 `ingest_chunks` 有缺失行则序号断裂返回 `Ok(None)` 视为未完整），用 `row.get_ref(1)` 零分配取 `[u8;32]` 切片直接 `outer_hasher.update(slice)` 并计数；结束后检查计数 == `expected_leaves(expected_size)`，相等则 finalize 返回总哈希，否则 `Ok(None)`。
     - 注意 `outer_hasher` 是 `hash.rs` 私有函数（`hash.rs` 中 `outer_hasher(size)` 非 pub），在 `hash.rs` 导出 `pub fn content_hash_update_from_leaf_slices<'a, I: Iterator<Item = &'a [u8]>>(size: u64, leaves: I, count_check: u64)` 或在 `hash.rs` 新增公开函数 `pub fn stream_content_hasher(size: u64) -> blake3::Hasher`（内部调用私有 `outer_hasher(size)` 并 `pub` 包装）。**最干净**：在 `hash.rs` 加 `pub fn content_hasher_from_leaves_stream(size: u64) -> (blake3::Hasher, u64)` 不够简洁，直接加：
       ```rust
       pub struct OuterLeafHasher { inner: blake3::Hasher, count: u64, size: u64 }
       impl OuterLeafHasher {
           pub fn new(size: u64) -> Self { Self { inner: outer_hasher(size), count: 0, size } }
           pub fn push(&mut self, leaf: &[u8]) { self.inner.update(leaf); self.count += 1; }
           pub fn finish(self) -> Result<Digest, String> {
               if self.count != expected_leaves(self.size) { return Err(format!("叶哈希数量 {} 与预期不符", self.count)); }
               Ok(*self.inner.finalize().as_bytes())
           }
       }
       ```
       同时把 `content_hash_from_leaves` 内部改为复用 `OuterLeafHasher`（保持同一 `outer_hasher(size)` 与顺序 update 语义），测试断言两者输出完全一致。
     - 服务端 `complete_ingest_hash`（`store.rs:1325-1335` 附近）与 `verify_staged_upload` 里通过叶哈希算总哈希的地方改用 `ingest_content_hash_if_complete`（若 `verify_staged_upload` 需要核对叶数+顺序也可一次完成）。`complete_ingest_hash` 若还被其它逻辑用于拿叶列表，先 grep 调用点只替换真正只需要总哈希的调用点。
3. **`complete_ingest_batch` 收敛 `file_blocks` 与重复查询**：
   - 签名保持 `complete_ingest_batch(&mut self, ready: &[IngestReady])`（`IngestReady` 字段若只有 `transfer_id/size/leaves`，则按 `item.size >= DELTA_MIN_SIZE_STORE` 判断，`DELTA_MIN_SIZE` 常量定义在 `engine.rs:1038`（4 MiB），把 `pub const DELTA_MIN_SIZE: u64 = 4 * 1024 * 1024` 移到 `core/src/store.rs` 或 `hash.rs` 共享常量，server `engine.rs` re-export/引用同一常量避免两处数字漂移）。
   - 仅当 `item.size >= DELTA_MIN_SIZE` 时才 `INSERT OR IGNORE INTO file_blocks`（`item.leaves` 为空时也要先保证叶哈希来源正确 —— 核对现有 `IngestReady.leaves` 是 `&[Digest]` 由 finish 校验时收集的叶列表；注意 `leaves` 是空时循环天然不写，但原来空文件也没写 `file_blocks`，无变化）。`tx.prepare("INSERT OR IGNORE INTO file_blocks ...")` **移到 `for item in ready` 循环外**复用同一个 statement。
   - 去掉 `complete_ingest_batch` 内每文件 `SELECT expected_hash`（`store.rs:1357-1360`）：直接把 `item` 里已有的哈希或用参数/预先批量查出的 `HashMap<tid, expected_hash>` 一次查好。检查 `IngestReady` 当前结构（`store.rs` 中定义）：`IngestReady` 由 finish 构造时已有 `expected_hash` 或可从 `verify_staged_upload` 结果直接放入 `IngestReady` —— 给 `IngestReady` 增加 `pub expected_hash: Digest` 字段（同步更新 `engine.rs:1489` 构造处和 3 处测试），用 `item.expected_hash` 直接插入，省去逐文件 SELECT。
   - 说明：若原代码写 `file_blocks` 用的是文件叶哈希 `item.leaves` 而 `expected_hash` 是总哈希，二者不要混淆！`file_blocks` 每行存的是**单叶 32 字节哈希**（`block_index, h`），`expected_hash` 是**整文件总哈希**（用于 `INSERT OR IGNORE INTO ingest_sessions` 还是哪里？先读 `store.rs:1350-1374` 原文确认那个 `SELECT expected_hash` 用来做什么 —— 原计划注明：**先读原文再动手**，若 `SELECT expected_hash` 是查 `ingest_sessions` 的 `expected_hash` 用作 `file_blocks` 的 `content_hash` 键，那就**不能直接拿 `item.expected_hash` 替代而不核对类型**：核对它是不是就是文件总哈希（`file_blocks` 主键 `(content_hash, block_index)` 中 `content_hash` 是整文件哈希，与 `find_live_file_by_hash`/`cached_block_hashes(content_hash)` 按整文件哈希查块列表对应 —— 是的，`file_blocks` 以整文件 `content_hash` 为键！因此 `item.expected_hash` 就是文件总哈希，确认 `IngestReady` 里是否已带整文件哈希；若没带则从 `info.expected_hash` 在 `verify_staged_upload` 已查出后直接传进来）。把这段核实要求写进方案步骤 0，避免实施者误用。
4. **`ServerStoreReader` 真上限连接池（`store.rs:2037-2068`）**：
   - 把 `ServerStoreReader` 的 `pool` 从 `Arc<Mutex<Vec<Connection>>>` 改为 `Arc<ReaderPoolInner>`：
     ```rust
     struct ReaderPoolInner {
         state: Mutex<ReaderPoolState>,
         cvar: Condvar, // std::sync::Condvar
         db_path: PathBuf,
     }
     struct ReaderPoolState { idle: Vec<Connection>, open_count: usize, in_use: usize } // open_count 记录池持有的总连接数（idle + checked_out）
     ```
     `MAX_POOL = 8`。实现 `Clone` 给 `ServerStoreReader`（`Arc` 克隆共享同一池 —— 现在 `reader()` 每次 clone `ServerStoreReader` 时如果克隆的是同一个 `Arc` 池就共享，检查 `ServerStoreReader` derive Clone 行为：现有 `pool: Arc<Mutex<Vec>>` 说明克隆共享 Arc 池，保持一致）。
   - `with_conn` 借用流程（在 `store.rs` 内部定义 RAII guard `PoolConnGuard` 自动归还，杜绝 panic/提前 `?` 泄漏 `open_count`）：
     - 锁内循环：`if let Some(c) = idle.pop() { 返回 guard 包装 c }`；否则若 `open_count < 8`：`open_count += 1`，释放锁，在锁外 `open_reader_conn(&db_path)` 新建连接（PRAGMA 同原 5 条），成功则返回 guard；失败则锁内 `open_count -= 1`、`cvar.notify_one()` 并返回 Err。
     - 池已满（`open_count == 8` 且无空闲）→ `cvar.wait_timeout(guard, Duration::from_secs(10))` 循环等待归还；若 10s 超时仍未等到（防异常死锁兜底）→ 临时新建一条**不计入池**的连接执行本次闭包、用完直接 drop（记临时计数不归还池）。
     - 归还 guard Drop：若闭包返回 `Err` 是 SQL 业务错误（如约束/未找到）连接仍然健康 → 放回 `idle`；只有连接级致命错误（`SQLITE_IOERR`/`SQLITE_CORRUPT`/`SQLITE_MISUSE` 或查询返回 Err 时简单保守策略：**除显式标记连接损坏外都归还**，宁可多复用也不要每次 SQL 错误就 drop 连接 —— 现原代码 `2062-2065` 遇任何 Err 丢连接是连接 churn 的来源之一，改为默认归还 `idle`）→ `idle.push(conn)`，`cvar.notify_one()`。
     - 若 `db_path` 对应文件被外部删除重建（测试里极少），复用旧连接读到旧 inode —— 原池也复用连接，行为不变。
5. **`verify_staged_upload` 单次 checkout 与合并元数据查询**：
   - 在 `ServerStoreReader` 增加方法 `check_ingest_complete(&self, transfer_id: &str) -> Result<Option<(IngestSessionInfo, Vec<Digest>)>, String>` 或更通用的 `verify_ingest_ready_meta(&self, transfer_id: &str) -> Result<IngestVerifyMeta, String>`，在**一次 `self.with_conn(|c| { ... })` 闭包内**完成：`query_ingest_info(c, tid)` 一次 + 查 `ingest_ranges` 计算缺失区间（用 `RangeSet` 内存判断整文件是否全覆盖，无需再查一次 `ingest_info` 拿 `expected_size` —— `missing_ingest_ranges` 内部重复的 `expected_size` 查询用传参版 `missing_ingest_ranges_with_size(c, tid, expected_size)` 消除，`store.rs:1825-1828`）+ `query_ingest_leaf_hashes_if_complete_with_info(c, info)`（传入已查到的 `info` 不再内部二次 `query_ingest_info`，修掉 `store.rs:2008` 重复查询）。
   - `engine.rs:1530,1537,1558` 的 3 次独立 `reader.xxx` 调用合并为这一次方法调用（返回校验所需全部元数据/叶哈希或叶摘要流结果）。`verify_staged_upload` 调用方若在 `spawn_blocking` 内执行（现有 `engine.rs:1440` 已在 `spawn_blocking` 里，确认），则 `with_conn` 阻塞等待池连接合法（不会阻塞 Tokio worker）。
6. **finish 全局 fsync 并发上限**：
   - 新增轻量阻塞计数信号量 `CountingSemaphore`（放 `crates/server/src/engine.rs` 或 `core` 工具处，30 行：`Mutex<usize>` + `Condvar`，`acquire(&self) -> SemaphoreGuard` RAII Drop 释放并 `notify_one`），在 `ServerRuntime` 放一个全局 `finish_fsync_sem: Arc<CountingSemaphore>`，许可数 `FINISH_FSYNC_PERMITS = 16`（常量，4 连接 × 每连接 16 并发校验不再叠加成 64 个同时 fsync）。
   - 现有每连接 `Semaphore(16)` 控制总并发校验任务数可保留或简化为有界队列（为减少改动，保留现有 tokio 任务调度，只在 `verify_staged_upload` 的 `file.sync_all()`（`engine.rs:1552`）前后包 `let _p = runtime.finish_fsync_sem.acquire();`）。`CountingSemaphore` 必须在 `spawn_blocking` 线程内 acquire（`verify_staged_upload` 在 `spawn_blocking` 里，确认）。

**测试**：
- `range.rs` 单测：随机插入 10,000 个区间（含大量重叠/相邻）结果与朴素 Vec 归并参考实现完全一致；`from_sorted_vec` 与逐个 `insert` 结果一致。
- `store.rs` 单测：
  - `reader_pool_never_exceeds_eight_open_connections`：32 线程并发调 `reader.with_conn`（闭包内 sleep 10ms 制造重叠），共享 `AtomicUsize` 记录峰值 `open_count` 断言峰值 `<= 8`，且所有线程都正常完成无死锁（15s 测试超时保护）。内存库 `ServerStore::open_memory()` 的 `reader()` 为 `None` 行为不变。
  - `complete_ingest_batch_skips_file_blocks_for_small_files`：size < 4 MiB 的 ready 项完成后 `file_blocks` 行数为 0；size >= 4 MiB 的项写入对应行数，且内容哈希键等于 `expected_hash`。
  - `stream_outer_hasher_matches_content_hash_from_leaves`：0 叶/1 叶/多叶文件总哈希与 `content_hash_from_leaves` 完全一致；叶数不足或 `idx` 断裂时返回 `None`。
  - 现有 ingest 恢复/重放/区间合并测试全部通过。
- `network_sync.rs` 全部上传/秒传/差分/断点续传测试通过。

**验收标准**：大文件上传 ingest 区间写不再每次全删全插；`file_blocks` 不再随小文件无限膨胀；finish 16 路校验只借还一次连接且不超 8 池连接、fsync 并发全局封顶。

---

#### T11 SmallPack 服务端接收优化、上传流阻塞下沉与定时进度落库

**涉及文件**：
- `crates/core/src/store.rs`：新增 `ingest_info_many`（`ServerStore` 与 `ServerStoreReader` 各一个入口，底层共用 `fn query_ingest_info_many(conn: &Connection, tids: &[String]) -> Result<HashMap<String, IngestSessionRecord>, String>`）；`missing_ingest_ranges` 批量版（供 T13 也可复用）
- `crates/server/src/engine.rs`：`recv_upload_stream`（`1305-1497`）、`handle_upload_stream` 调用处（`engine.rs:945`）、`inflate_small_pack`（约 `1280-1303`）、`ServerStoreReader` 方法
- `crates/client-engine/src/lib.rs:1515-1535`（`upload_group` 中 SmallPack 与非打包分支切换处）、`send_small_pack`（`1610-1680`）

**改动设计**：

1. **客户端两个打包衔接小优化**（先做，独立清晰）：
   - `upload_group` 内从 SmallPack 打包分支切到非打包/部分续传分支（`lib.rs:1529` 附近）时，**先把当前未满的小包发送出去**（提取局部闭包/辅助函数 `flush_small_pack(...) -> Result<(), String>` 发送并清空 `pack_buf`/`pack_entries`/`pack_bytes`，原组尾 flush 逻辑也调用同一函数避免重复代码）。保证后续 `UploadChunk` 不插在未发出的 pack 前面导致小文件延迟。
   - `send_small_pack` 的 `payload` 用 `Bytes::from(compressed)`（T1 已列）。
2. **`ingest_info_many` 固定 SQL 批量查**：
   ```sql
   -- 列清单与 query_ingest_info 完全一致
   SELECT ... FROM ingest_sessions WHERE transfer_id IN (SELECT value FROM json_each(?1))
   ```
   先核对会话表真实表名（代码里 `ingest_info` 查的表名可能是 `ingest_sessions` 或其它名，以 `query_ingest_info` SQL 原文为准照抄 FROM 和列），返回 `HashMap<String, IngestSessionRecord>`。
3. **`recv_upload_stream` 重构为「async 壳 + spawn_blocking 流水线」**（一次解决 async worker 阻塞、定时 flush 取消半帧风险、SmallPack 锁内 SQL 三大问题）：
   - **对外边界保持不变**：函数仍是 `async fn recv_upload_stream(...) -> Result<..., String>`（保持原参数与返回类型/对 `UploadsFinished` 的发送位置与原逻辑一致；若原函数内部末尾自行 `send_msg` 发 `UploadsFinished`，新结构里由 async 壳在拿到 worker 结果后 `send_msg` 发出，保证同一次只发一次且字节内容一致）。
   - **async 壳职责（只做网络收发与等待，不做磁盘/DB/zstd）**：
     - 采用**async 收帧任务 + 阻塞 worker 线程**的两层通道分工：
       - **async 收帧任务（当前 async 任务直接执行循环）**：`loop { framed.recv::<ClientEnvelope>().await }`（**不包 `timeout` 取消 `recv`**）。读到帧后通过 `tokio::sync::mpsc::channel::<ClientEnvelope>(16)` 的 `tx.send(env).await` 发给阻塞 worker（channel 满时 async 自然挂起，TCP 窗口反压客户端，不占 worker CPU，提供有界背压且单连接在途转发缓冲最多约 16 MiB）。若读到 `None`（客户端 EOF）或 `Err` → `drop(tx)` 通知 worker 收尾退出并返回 Err。
         - 如何知道何时停止读帧把控制权交回主连接循环（上传结束收到 `FinishUploads`）？worker 处理完 `FinishUploads` 后通过 `done_tx: tokio::sync::oneshot::Sender<FinishOutcome>` 通知 async 侧，同时 async 收帧循环若用 `select!` 等 `done_rx` 又会面临取消 `framed.recv` 半帧问题！
         - **规避方法（简洁且无半帧问题）**：async 收帧循环不需要 `select!` 监听 done —— 协议规定客户端在发送 `FinishUploads` 之后到收到 `UploadsFinished` 之前**不会发送任何后续帧**（现有客户端 `upload_group` 严格如此，`lib.rs:1584-1589`）。因此 async 侧只需要**持续读帧直到读到 `ClientPayload::FinishUploads` 那一帧**：读到 `FinishUploads` 帧后不再 `tx.send` 给普通队列（或直接发给 worker 后）立即退出读循环（流中不可能再有未读业务帧，客户端正在等响应）。随后 async 侧 `await` worker 线程的 JoinHandle（worker 收完 `FinishUploads` 做完收尾 flush + finish 校验 + `complete_ingest_batch` 后退出）拿到 `UploadsFinished` 结果（或 worker 把结果通过 `std::sync::mpsc::channel` 传回，async 侧 `.recv()` 放在 `spawn_blocking` 里 await，避免阻塞 worker），async 侧用 `send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::UploadsFinished(...)) })` 发回客户端，干净返回 `Ok`。
         - 那写盘/解压/落库这些同步阻塞操作放在哪里？放在 **1 个独立 `std::thread::spawn`（或 `spawn_blocking` 大闭包）worker 线程**里，从 `std::sync::mpsc` channel 收帧 —— 桥接 async mpsc 到 std thread：async 侧拿到的是 `tokio::sync::mpsc::Receiver`，worker std 线程里用 `Handle::current().block_on(rx.recv())` 阻塞等帧即可，**加定时 flush 用 `rx.recv()` 加 `tokio::time::timeout` 在 std worker 线程里安全吗？** std worker 线程里 `rt.block_on(tokio::time::timeout(d, rx.recv()))` 取消的是 **`tokio::sync::mpsc::Receiver::recv`**（不是 `framed.recv`！tokio mpsc 的 `recv` 是**官方保证取消安全**的，取消不会丢已到达消息）！所以 worker 线程里写：
           ```rust
           loop {
               let next: Option<ClientEnvelope> = match rt.block_on(tokio::time::timeout(next_flush_deadline_dur, rx.recv())) {
                   Ok(env_opt) => match env_opt { Some(e) => e, None => return Err(channel_closed_error) },
                   Err(_elapsed) => { flush_pending_now()?; continue; }
               };
               ...
           }
           ```
           这既实现了精确的 **300ms 定时 flush**（用 `Instant` 维护 `next_flush_at`，每次 `timeout` 时长为 `next_flush_at - now`，有 flush 后重置 `next_flush_at = now + 300ms`；无 pending 脏数据时 flush 函数立即跳过 SQL），又**完全没有半帧风险**（被取消的是 mpsc channel 接收而非 TLS 字节流读取）。这是本任务最优雅的实现模式，写进方案！
         - 异常收尾路径：async 读帧遇 `Err`/`None` 时 `drop(tx)` 并 `await` worker JoinHandle（worker 发现 `rx.recv()` 返回 `None` channel 关闭 → 用最新一次 flush 把当前 `pending` 落库？断线时**可以选择做一次尽力 flush 再退出**（把已写进 `.part` 的字节区间/叶记录落库，让下次断点续传复用），或者保守不落库保持原行为；做尽力 flush 更好——落库以 `.part` 实际已写成功字节为前提（`pending` 只记录已成功 `write_at` 的字节），落库失败也只记日志不影响错误返回，下次重连 `missing_ingest_ranges` 会准确识别真实缺口）。worker 线程必须在 async 函数返回前 `join`（`let res = tokio::task::spawn_blocking(move || worker_main(...)).await`），保证连接断开清理 `ingest_owners` 的 `ConnectionOwnerGuard` 生命周期和 `open_files` 句柄关闭顺序与原函数一致。
   - **worker 线程内处理细节**（在单个线程内顺序处理帧，不需要额外锁保护 `pending`/`open_files`，但跨多连接全局 `global_pending_bytes` 怎么算？原代码 `global_pending_bytes` 是 `recv_upload_stream` 函数内局部变量（单连接内全局）—— 核对 `engine.rs:1306-1315` 常量与变量作用域：若是函数内局部，保持原局部作用域和数值语义不变，只把触发逻辑修好，不要跨连接改成全局共享以免引入新锁）。
   - **SmallPack 帧处理**（worker 内同步执行）：
     1. `inflate_small_pack` 直接在该阻塞 worker 线程执行（它已在 `spawn_blocking`/std 阻塞 worker 上，**不占 Tokio worker**，无需再套一层 `spawn_blocking` 导致每 2 MiB 包一次额外线程池跳转 —— 2 MiB 解压本身很快，直接同步做更省调度开销）。
     2. 收集包内全部 `transfer_id`（去重）→ 用 `reader` 池（优先 `runtime.reader()`，`with_conn` 走 `ingest_info_many`；内存库回退 `runtime.store()`）**一次批量查出** `HashMap<tid, IngestSessionRecord>`。
     3. 释放任何 DB 连接 guard 后，短暂锁 `runtime.ingest_owners` **只做所有权 HashSet 判断**（确认本 `conn_id` 对每个 tid 仍是 owner），锁内不执行任何 SQL；也可以先一次性克隆 `ingest_owners` 里本连接拥有的 tid 集合（`HashSet<String>`）出来再释放锁（`ingest_owners` 类型是 `HashMap<String /*tid*/, HashSet<i64 /*conn_id*/>>` 或类似结构，以实际定义为准，只取含本 `conn_id` 的集合判断）。校验 `expected_size/content_hash/mtime` 与原 `1368-1389` 检查项完全等价。
     4. 写盘循环：SmallPack 每个 entry 只从 0 写一次完整内容，**不放入常驻 `open_files`**（也不重复调 `ingest_info`），直接用第一步批量查到的 `temp_path` 通过 `OpenOptions::new().write(true).create(true).open(...)` 打开 → `write_at_pos(file, offset=entry_offset_in_part, data_slice)`（注意 `SmallPackEntry` 在包内偏移 `entry.offset` 解压后切片用，写入 `.part` 的目标偏移是 0 或 `entry` 在会话内的偏移 —— 原代码 `1391-1406` 如何计算写入位置（SmallPack 目前只打包整文件缺失项，`offset` 在 `.part` 里应是 0），**照抄原代码写入偏移与长度计算**，不要想当然写 0）→ 算叶哈希加入 `pending` → 累加 `pending_bytes` 和 `global_pending_bytes` → 句柄在本 entry 结束立即 drop 关闭。
     5. 每处理完一帧（`UploadChunk` 或 `SmallPackUpload`），**统一**执行阈值检查（移出 `UploadChunk` 分支）：若 `pending_bytes` 中有单 tid 达到 `FLUSH_BYTES (32 MiB)` 或累计待落库 `global_pending_bytes >= GLOBAL_FLUSH_BYTES (128 MiB)`（或 `pending` 条目数 ≥ 例如 `8192` 防止海量小文件 `pending` 内存堆积 —— 加一个条目数上限常量 `MAX_PENDING_LEAF_ITEMS = 8192`）→ 调现有 `record_ingest_leaf_batches_multi` 批量落库并清零对应计数。
   - **`open_files` 有界 LRU（`UploadChunk` 分支）**：
     - 用一个简单 LRU：`open_files: HashMap<String, File>` + `lru_order: VecDeque<String>`（或简化为容量 `MAX_OPEN_PART_FILES = 128`：插入新句柄前若 `open_files.len() >= 128`，从 `lru_order` 队首弹出最久未用 tid 并从 map 移除 drop；命中时把 tid 移到队尾 —— 每次移动只需 `position` O(128) 扫描极小开销，无需额外链表 crate）。定期 flush 不强制关闭句柄，`FinishUploads` 时统一关闭/清理逻辑保持原语义。

**测试**：
- `store.rs` 单测：`ingest_info_many` 对 0、1、600、2000 个 tid（含不存在的 tid）返回结果与逐个 `ingest_info` 完全一致。
- `network_sync.rs` 集成测试：
  - 现有 SmallPack 上传、压缩炸弹拒绝、偏移重叠拒绝、能力位关闭回退测试全部通过。
  - 新增 `smallpack_progress_is_flushed_periodically_and_resumable`：让客户端在 SmallPack 已发送大量数据（超过例如 16 个 pack / 32 MiB）后、`FinishUploads` 之前被 TCP 代理强制切断上传连接；第一轮返回失败但 `.part` 文件保留；查询服务端 SQLite（只读打开 `server.sqlite3`）断言 `ingest_ranges` 已覆盖部分已传字节（非全 0 区间或至少部分区间已落库）；第二轮重新同步收敛且最终文件字节一致。若断线时刻恰好在 300ms 内且量小导致触发的是断线尽力 flush，断言断线后已落库区间 > 0 也成立（因为断线收尾也做尽力 flush，两条路径都保证落库）。
  - 文件描述符测试（`#[cfg(unix)]`）：SmallPack 上传 2000 个小文件时，在 finish 之前通过 `/proc/self/fd`（Linux）统计服务端进程 fd 数不超过基线阈值（跨平台用 macOS `fcntl` 复杂，可用 `store`/`open_files` 内部状态断言：单元测试直接对 LRU 结构插入 500 个假句柄断言 `open_files.len() <= 128`）。

**验收标准**：SmallPack 包处理 SQL 查询数从每包 `2 × 文件数` 降为每包 1 次批量查询；上传写盘/解压/事务不在 Tokio worker 执行；定时 300ms flush 生效且不存在取消读帧丢字节问题；FD 峰值有硬上界。

---

#### T12 空 `ops` 拉取快路径、增量事件按字节预算分页与 `GetSnapshot` 流式化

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
   - **旧客户端 + 新服务端混跑验证**：旧客户端每次处理一页后把游标推进到本页最后一条 rev，随后进长轮询；服务端长轮询入口判断 `head_now <= batch.client_cursor`（`engine.rs:964`）为 false（还有未读页），立即不挂起进入 `handle_client_batch_sync` 返回下一页。因此旧客户端也能自动连续拉完大跨度增量而不再被迫全量快照（只是页间多一次空 `ClientBatch` 往返）。写集成测试验证这一逻辑（模拟一个按旧逻辑每次只拉一页就停的小循环）。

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

#### T13 `PrepareUploads` 的 `space_lock` 收窄与差量预填连续大块复制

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

#### T14 `rules.rs` 路径/过滤去重复、提交落盘 syscall 精简与本地扫描减量

**涉及文件**：
- `crates/core/src/rules.rs:130-227`（`excludes_path`、`is_windows_reserved`、`checked_join`、`ensure_parent_dirs`）
- `crates/server/src/engine.rs:638-684`（`apply_batch_fs`）
- `crates/client-engine/src/lib.rs:857-940`（`scan_local`）、`3051-3080`（`run_round` 调 `all_local_entries`/`scan_local`/`replace_local_cache`）
- `crates/core/src/client_store.rs:392-446`（`replace_local_cache`）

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
5. **`replace_local_cache` 复用已读快照与无 diff 不提交（`client_store.rs:392-446`）**：
   - 现状 `run_round` 在 `3060` 已 `all_local_entries` 读出 `cached_local`，`replace_local_cache` 内部又在事务里 `SELECT` 全表一次并建带克隆 String 的 `HashMap`（`395-413`）。
   - 改为新增主实现：
     `pub fn replace_local_cache_diff(&self, space_key: &str, prev: &[LocalEntryRecord], next: &[LocalEntryRecord]) -> Result<usize, String>`：
     - 把 `prev` 按 `path` 建借用 `HashMap<&str, &LocalEntryRecord>`（不克隆 String）；`next` 遍历判断与 `prev` 对应项的 `kind`、`size`、`mtime_ns`、`stamp`、`content_hash` 以及 **`dirty`** 是否全部相等（修复原实现漏比 `dirty` 和 `kind` 的问题）。
     - 收集 `to_upsert: Vec<&LocalEntryRecord>` 和 `to_delete_paths: Vec<&str>`（`prev` 有而 `next` 无，直接对 `prev` 循环查 `next` 的借用 `HashMap<&str, &LocalEntryRecord>` 得到，免去克隆 `seen` HashSet<String>`）。
     - 若 `to_upsert.is_empty() && to_delete_paths.is_empty()` → **直接 `return Ok(0)`，不开启写事务、不写 SQLite**。
     - 否则开启一次写事务，循环外 `tx.prepare` upsert 和 delete 语句批量执行，提交返回变更行数。
   - 原 `replace_local_cache(&self, space_key, next)` 保留为薄封装（内部先 `all_local_entries` 再调 `_diff`）供现有测试与调用点兼容；`run_round` 改为调用 `replace_local_cache_diff(&space_key, &cached_local, &local_records)` 传入已读的 `cached_local`（注意 `cached_local` 在 `scan_local` 中借用是否随 `scan_local` 返回结束而释放：`scan_local` 返回拥有的 `Vec<LocalEntryRecord>` `local_records` 后借用结束，`cached_local` 可继续借用传入 `_diff`）。

**测试**：
- `rules.rs` 单测：路径深度 0–12 的正常路径、`..`、绝对路径、符号链接父目录、父路径是普通文件、`COM1`/`con.txt`/`lpt9.x` 保留名、合法名称含 `com` 子串等用例，断言 `ensure_parent_dirs` 结果（成功路径与错误分支）与 `checked_join` 期望一致；过滤真值表测试覆盖 `dot_files` 开关、`directory` 开关、全部内置类型和多条 glob。
- `client_store.rs` 单测：无变化 `replace_local_cache_diff` 后 SQLite `total_changes()` 不变；仅改 `dirty` 或 `kind` 时能正确更新；删除路径准确删除。
- 现有全量 `client-engine` 扫描过滤测试、服务端提交恢复测试、`smoke_server_e2e.py` 通过。

**验收标准**：深度 d 路径父目录创建 syscall 从约 `3d-1` 次 `lstat` 降到每层最多 1 次（已在批内建过的目录 0 次）；空闲轮无 diff 时客户端不写 SQLite 事务。

---

#### T15 保留期 GC 线性化、墓碑与 `file_blocks` 清理、回收站锁外删除与 TCP keepalive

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
   - `complete_ingest_batch` 只在 `size >= DELTA_MIN_SIZE` 时写 `file_blocks`（已在 T10 完成）。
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

### 阶段 4：客户端哈希/缓存、失败隔离、watcher 与桌面收尾

#### T16 哈希 1 MiB 读缓冲、`core` 并行叶哈希、`leaves_cache` 字节 LRU 与按差分条件算块哈希

**涉及文件**：
- `crates/core/src/hash.rs`（新增共享 `hash_file_leaves_parallel` 或基于已打开 `File` 的并行函数，供 core/server/client-engine 三方复用）
- `crates/client-engine/src/lib.rs:763-835`（`hash_file_leaves`、`hash_file_full`）、`799` 附近（`hash_file` 256 KiB 读缓冲）、`323-325` 与 `3223-3241`（`leaves_cache` 类型与使用、`block_hashes` 生成）、`LocalFile.leaves` 定义处
- `crates/server/src/engine.rs:1055-1080`（`load_basis_blocks` cache miss 读文件算块哈希处）—— **注意**：`watcher.rs:162` 的 256 KiB 读缓冲留给 T18 改，本任务不改 `watcher.rs` 避免冲突。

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
3. **`leaves_cache` 改字节预算 LRU + `block_hashes` 只在有文件 basis 时计算（`lib.rs:3223-3241`）**：
   - 用一个小结构封装 LRU（放在 `lib.rs` 私有）：
     ```rust
     struct LeavesLruCache {
         map: HashMap<String, CacheEntry>, // CacheEntry { leaves: Vec<Digest>, last_used: u64 }
         bytes: usize,
         max_bytes: usize,                 // 默认 32 * 1024 * 1024 (32 MiB)
         clock: u64,
     }
     ```
     方法 `get(&mut self, key: &str) -> Option<&[Digest]>`（命中先更新 `last_used` 再返回引用；需要再 `insert` 时先结束不可变借用或用 clone/索引）、`insert(&mut self, key: String, leaves: Vec<Digest>)`：更新替换旧值调整 `bytes`；若插入后 `bytes > max_bytes` 且单条本身未超 `max_bytes`，收集全部 key 按 `last_used` 升序排序批量淘汰最旧的直到 `bytes <= max_bytes * 3 / 4`（留 25% 余量避免连续每次插入都排序淘汰，摊还 O(1)）；若单条 `leaves` 自身字节就超过 `max_bytes`（> 1 TiB 级单文件不现实），直接不缓存返回。彻底替换 `if leaves_cache.len() >= 256 { leaves_cache.clear(); }`。
   - `block_hashes` 生成条件（`3223` 起）：只有「服务端可能存在同路径 basis 文件」的项才生成 `block_hashes` —— 判据用 `base_map.get(&op.path).is_some_and(|b| b.kind == KIND_FILE)`（`base_map` 在 `run_round` 中已存在，若字段名不同按实际 base map 名）。这样新建文件/本地改名后的全新路径不再为算 `block_hashes` 白读一遍整个大文件、也不再网络发送几百 KB 块哈希清单！（服务端 `1226` 本来也要求 `basis_entry` 存在才走差分，`1231-1236` 已验证，因此不发 `block_hashes` 对新建路径结果零变化，服务端直接返回缺失整文件区间走 SmallPack/普通上传。）
   - 减少叶哈希 Vec 重复 clone：构造 `prep_items` 和后续 `work` 时，把每个 tid 的 `block_hashes` 计算好存进局部 `HashMap<String, Vec<u8>>`（key `transfer_id`），构造 `prep_items` 时用 `block_hashes_map.get(&tid).cloned()` 一次（proto 字段类型需要 `Vec<u8>`），后续构造 `work` 时改用 `block_hashes_map.remove(&item.transfer_id).unwrap_or_default()` **按所有权移出**不再二次 clone；`lf.leaves` 从 `local_map` 借用时能 `.clone()` 一次避免重复（或用 `Arc` 若改动小，非强制）。
   - `ClientEngine.leaves_cache` 字段类型由 `HashMap<String, Vec<Digest>>` 改为 `LeavesLruCache`（构造初始化 `new(32 * 1024 * 1024)`；若 `RoundContext` 透传 `&mut leaves_cache` 同步改类型标注，及 `lib.rs` 测试里构造 `ClientEngine`/`leaves_cache` 的代码）。

**测试**：
- `hash.rs` 单测：`parallel_leaves_match_sequential_for_varied_sizes`：覆盖 `0`、`1` 字节、`1 MiB - 1`、`1 MiB`、`16 MiB - 1`、`16 MiB`、`16 MiB + 1`、`33 MiB + 12345`（跨越 16 叶窗口边界）、`80 MiB + 999` 等尺寸用 `std::thread::scope` 并行算出的 `Vec<Digest>` 与逐叶 `leaf_hash` 顺序结果逐元素相等，且 `content_hash_from_leaves` 与 `hash_file` 流式结果完全一致；非完整对齐尾块验证正确。
- `client-engine` 单测：`leaves_lru_evicts_oldest_by_bytes_and_keeps_hot_items`（小 `max_bytes` 注入测试，验证超预算时淘汰最久未用项、热项保留、总字节数不超限）；`new_file_put_without_file_basis_omits_block_hashes`（无 base 的新大文件 `block_hashes` 为空、base 为文件的项非空）。

**验收标准**：大文件首次扫描、finish 块哈希、重试补算叶哈希多核并行加速且哈希结果逐字节不变；跨 2000 条批次或重试不再因 256 条清空而集体重读文件；新建大文件不白算 `block_hashes`。

---

#### T17 下载失败隔离、`pending_downloads` 成功子集落盘与范围轮内重连

本任务把「少量坏文件导致整批/整库卡住」彻底拆开解决，含 4 个子提交（17a–17d），每个子提交独立测试可单独合入或回退。**必须按 17a → 17b → 17c → 17d 顺序做**。

##### 17a 下载重试不连坐与「前置失败二分隔离」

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
- 集成测试（`network_sync.rs`）：构造 200 个正常文件 + 1 个在客户端下载开始时在服务端被删除（或权限不可读导致服务端预检失败）的文件：客户端 `sync_once` 下载流程对正常项完成落盘（结合 17b），断言 200 个正常文件内容全部正确、坏项只在报告中出现有限失败信息、无无限重试。

##### 17b 进程内已验证小暂存复用缓存

**涉及文件**：`crates/client-engine/src/lib.rs`（`ClientEngine` 字段、`download_multi` 参数/暂存复核段 `lib.rs:1988-2007,2265-2277`、`ready_small` 落位段）

**改动设计**：
- `ClientEngine` 增加 `verified_small_parts: HashSet<PathBuf>`（容量软上限 20,000 条，超过时不再新增或清空一半 —— 用简单 LRU 不必，容量到 20,000 时 `clear()` 只是回退重哈希一次磁盘文件，零正确性影响）。在 `RoundContext` / `download_multi` 传 `&mut HashSet<PathBuf>`（或 `&Mutex<...>`，下载 worker 内不访问，只在下载前复核阶段和落位阶段主线程访问，单线程访问无需锁）。
- `download_multi` 开头复核已存在 `dl-one-*.part` 暂存（`2265-2277`）时：若 `verified_small_parts.contains(&tmp_path)`，直接视为「内容哈希已在本进程内验证过」加入可复用候选（仍需确认文件大小 `fs::metadata(&tmp).len() == task.size` 一次快速 stat 作为防呆检查），跳过全文件 BLAKE3 重读；若不在集合中，走现有全量重算哈希复核逻辑，通过后 `verified_small_parts.insert(tmp_path)`。
- 当小文件 `.part` 因落盘 `place_staged_file` 成功被 rename 移走（源路径不存在）时，从 `verified_small_parts.remove(tmp)` 清理条目；若 `read_one_small_item` 失败删除了 `tmp`，也 `remove`（虽然失败项本来不在集合里，幂等无害）。
- 跨进程重启缓存为空，首次仍全量哈希校验，跨进程防篡改语义不变。

**测试**：
- 集成测试：人为制造一轮小文件下载部分失败（例如混入 1 个随后恢复正常的暂时 404 文件或代理切断 1 次导致部分项未完成），第二轮 `sync_once` 复用上一轮已下好的小文件 `.part`，断言第二轮 `bytes_downloaded` 不包含第一轮已完成的那些小文件字节，且文件最终收敛一致。

##### 17c `pending_downloads` 表与成功子集落盘（核心，严格防误删）

**涉及文件**：
- `crates/core/src/client_store.rs`（`CLIENT_SCHEMA_SQL`、`commit_applied_events` 附近 `358-389`、新增 `PendingDownload` 结构与查询方法）
- `crates/client-engine/src/lib.rs`：`download_multi` 签名与失败收尾（`1826-1836,2532-2564`）、快照分支（`3108-3165`）、普通轮 diff（`3170-3205`）、普通轮下载与提交（`3528-3568`）、`sync_once_inner`（`605-610`）、`run_loop_with` 重试唤醒（T6 后的 `run_loop_with`）、`SyncReport` 字段

**改动设计**：

1. **表结构与数据结构**（追加进 `CLIENT_SCHEMA_SQL`，`CLIENT_SCHEMA_VERSION` 保持 1 不变）：
   ```sql
   CREATE TABLE IF NOT EXISTS pending_downloads (
       space_id TEXT NOT NULL,
       path TEXT NOT NULL,
       expected_hash BLOB NOT NULL,
       size INTEGER NOT NULL,
       mtime_ns INTEGER NOT NULL,
       entry_rev INTEGER NOT NULL,
       source TEXT NOT NULL DEFAULT '',
       PRIMARY KEY (space_id, path)
   ) WITHOUT ROWID;
   ```
   Rust 结构 `pub struct PendingDownload { pub path: String, pub expected_hash: Vec<u8>, pub size: i64, pub mtime_ns: i64, pub entry_rev: i64, pub source: String }`（`DownloadTask.hash` 是 `[u8;32]`，`expected_hash` 存 32 字节 BLOB，读取转回 `[u8;32]` 并校验长度 32，非法行忽略并清理）。
2. **原子提交方法扩展**：
   - 新增 `commit_applied_events_with_pending(&self, space_key: &str, expected_rev: i64, new_rev: i64, filter_version: Option<i64>, base_updates: &[BaseEntryUpdate], local_updates: &[(String, Option<LocalEntryRecord>)], pending_upsert: &[PendingDownload], pending_remove: &[String]) -> Result<(), String>`。
   - 内部把原 `commit_applied_events` 的事务体原样搬入，并在**同一个事务**内：
     - 循环外 `tx.prepare` 预编译 `INSERT INTO pending_downloads ... ON CONFLICT(space_id,path) DO UPDATE SET expected_hash=excluded.expected_hash, size=excluded.size, mtime_ns=excluded.mtime_ns, entry_rev=excluded.entry_rev, source=excluded.source`；
     - 删除 `pending_remove` 用 `DELETE FROM pending_downloads WHERE space_id=?1 AND path IN (SELECT value FROM json_each(?2))` 一次执行（`pending_remove` 空则跳过）。
   - 原 `commit_applied_events` 改为薄封装调 `_with_pending` 并传空切片（保证原有调用点和测试 100% 不变），其内部 `spaces_state.last_server_rev`、`base_initialized`、`filter_version` 更新逻辑原样保留。
   - 新增查询 `pending_downloads_for_space(&self, space_key: &str) -> Result<Vec<PendingDownload>, String>`。
3. **`download_multi` 返回 `DownloadOutcome` 而不是遇失败整批 `Err`**：
   ```rust
   pub struct DownloadOutcome {
       pub net_bytes: u64,
       pub placed: Vec<DownloadTask>,            // 已成功 rename 落位到同步根目录的任务
       pub failed: Vec<(DownloadTask, String)>,  // 本轮未能落位的任务及原因
       pub main_session_dirty: bool,             // 主会话流已损坏且无干净替换时置 true
   }
   ```
   - `tasks` 为空或普通任务全成功时返回 `Ok(DownloadOutcome { net_bytes, placed: tasks.clone() /*或按 ready 顺序*/, failed: Vec::new(), main_session_dirty: false })`。
   - **内部改造**：
     - 第 4 步统一落盘前不再 `if !failures.is_empty() { ... return Err(...) }`！无论 `failures` 是否为空，只要已成功验证了部分文件（`ready_small` 和 `ready_big` 非空），**就对所有 `ready_small`/`ready_big` 执行落位 `place_staged_file`**。已验证但未落位的项不再像旧代码那样保留但不落盘——现在直接落位。
     - 落位循环中记录 `placed_tasks: Vec<DownloadTask>`；某项 `place_staged_file` 失败时记入 `failed_out`（不放入 `placed_tasks`）；对于大文件落位成功 `manifest.remove_file()` 照旧。
     - 之前 `if !failures.is_empty()` 分支里「保留大文件暂存与清单供下轮续传」的逻辑现在对**本轮仍未完成的范围/未下完的小文件**天然成立：已完成的范围早已写入 `.part` 和 manifest 保留在磁盘，未下完的不会进 `ready_big`，下轮自动续传缺失范围！失败的小文件 `read_one_small_item` 失败时已删除其不完整 `.part`（哈希校验失败的安全清理），下轮重下该小文件即可。
     - `failures`（原来的 `Vec<String>` 字符串列表）改为同时记录结构化的 `(task_index_or_path, err_msg)`，使能映射回具体 `DownloadTask`（`download_multi` 内部按 `task_index` 记录失败：`failures: Vec<(usize /*task_index*/, String)>`，小文件 `SmallWorkQueue.failed_items` 本来就是 `Vec<usize>` task index，天然可映射回 `tasks[idx]`！小文件 `ready_small` 没进的项可通过对比成功集合补齐到失败列表）。
     - **主会话脏连接处理（关键）**：现有小文件下载代码在主会话流损坏时依赖函数返回 `Err` 让 `sync_once_inner` 把 `self.session = None` 丢弃主连接。现在 `download_multi` 可能返回 `Ok(outcome)`，所以必须把主会话是否脏显式传出去：
       - 检查小文件阶段结束后对主会话的处理（现有代码在 worker 0 有 `main_replacement` 时会 `*session_framed = rep` 替换主连接为干净新流，或 `main_ok=false` 时当前代码靠后续返回 Err 丢弃主会话 —— grep `main_ok` 在 `lib.rs` 的所有使用处核对现状）。若小文件或大文件阶段结束时主 `session_framed` 被替换成了干净连接或原本未损坏，则 `main_session_dirty = false`；若主连接已损坏且无干净替换（例如 worker 0 拿到损坏流且无法给出 `main_replacement`），则 `main_session_dirty = true`。
       - `download_multi` 结尾返回 `Ok(DownloadOutcome { ..., main_session_dirty })`；调用方 `run_round` 把 `outcome.main_session_dirty` 写入 `report`（`SyncReport` 加 `#[serde(skip)] pub main_session_dirty: bool` 和 `#[serde(skip)] pub has_pending_downloads: bool` —— 若 `SyncReport` 未 derive Serialize 也加上普通字段并在所有构造点默认 `false`）；`sync_once_inner` 在 `run_round` 返回 `Ok(report)` 后检查 `report.main_session_dirty` → 把 `self.session = None`（关闭脏主连接，下一轮重建；游标已在 DB 推进，重建主会话后直接按新游标工作，不会重拉已提交事件）。
   - 只有真正的**本地致命环境错误**（如无法创建 `.hoping-sync-stage` 暂存目录、同步根目录不可写等环境级错误）才 `return Err`；单个文件的下载/校验/落位失败一律进入 `outcome.failed`。

4. **普通轮 `run_round` 改造（`lib.rs:3170` diff 与 `3528-3568` 下载提交段）**：
   - **diff 排除（在 `3170` 循环前）**：
     ```rust
     let pending_dl_rows = store.pending_downloads_for_space(&space_key)?;
     let pending_dl_paths: HashSet<&str> = pending_dl_rows.iter().map(|r| r.path.as_str()).collect();
     ```
     - `for (path, local) in &local_map` 循环体第一行：`if pending_dl_paths.contains(path.as_str()) { continue; }`
     - `for (path, base) in &base_map` 循环体第一行：`if pending_dl_paths.contains(path.as_str()) { continue; }`
     - 保留后续 `stale_outbox` 清理逻辑：被 `pending_dl_paths` 排除的路径不进 `dirty_paths`，若 outbox 里存在针对它们的旧上传/删除意图，`stale_outbox` 会将其 `ack_outbox` 清掉 —— **这正是我们想要的效果**（该路径正在拉取服务端权威版本，旧的本地未提交意图作废，避免下轮误发）。在代码注释明确写出这一点。
   - **下载前合并 pending 重试（在 `3530` 调用 `download_multi` 前）**：
     - 事件循环已把本轮事件产生的下载任务放进 `downloads: BTreeMap<String, DownloadTask>`。把 `pending_dl_rows` 也转成 `DownloadTask`：对 `pending_dl_rows` 中**不在** `downloads` 里的 `path`，构造 `DownloadTask { path, size: pd.size.max(0) as u64, mtime_ns: pd.mtime_ns, hash: digest_from_slice(&pd.expected_hash)?, entry_rev: pd.entry_rev, source: if pd.source.is_empty() { "断点续传重试".into() } else { pd.source } }` 插入 `downloads`（已在 `downloads` 里的以本轮新事件版本为准覆盖旧 pending）。
     - 即使 `client_ops` 为空且本轮 `result.events` 为空，只要合并后的 `downloads` 非空，也照常调用 `download_multi`。
   - **下载后账本与 pending 更新（`3531` 之后）**：
     - `let outcome = download_multi(...)?;` `report.bytes_downloaded += outcome.net_bytes;` `report.downloaded_files += outcome.placed.len();` `report.main_session_dirty = outcome.main_session_dirty;`
     - 构造 `placed_set: HashSet<&str>`（来自 `outcome.placed`）与 `failed_tasks`（`outcome.failed` 展开）。
     - `report.items`：只为 `outcome.placed` 中的项 push 下载明细（失败未落盘的不要报告为已下载完成！`path` 去重或记录 entry_rev 按 placed task 的字段）。
     - `local_updates`：改为**只为 `outcome.placed`** 中的路径填充（`fs::symlink_metadata` 计算 mtime/stamp，`content_hash` 用 `task.hash`），失败路径不写入 `local_updates`。
     - `base_updates`：事件循环里已为事件下载路径写过 `base_updates`（服务端版本），**保留**（因为它们对应的真实服务端状态确实是该版本；同时它们的路径都会进 `pending_downloads` 并在 diff 中被排除，绝不会被当成「本地删除」）。若 `base_updates` 对某失败路径不存在（例如本轮 `result.events` 为空、纯重试旧 pending 失败），不用额外补 `base_updates`（base 本来就是对的）。
     - `pending_upsert`：把 `outcome.failed` 中每一项转成 `PendingDownload`（`expected_hash: t.hash.to_vec()`、`size: t.size as i64`、`mtime_ns: t.mtime_ns`、`entry_rev: t.entry_rev`、`source: t.source`）。
     - `pending_remove`：`outcome.placed` 中每一项的 `path`（成功的从 `pending_downloads` 删除）。
     - 调用 `store.commit_applied_events_with_pending(&space_key, state.last_server_rev, cursor, None, &base_vec, &local_vec, &pending_upsert, &pending_remove)?` 一次性原子提交！
     - `self` / report 记录 `report.has_pending_downloads = !pending_upsert.is_empty()`（更稳妥：`store.pending_downloads_for_space` 本轮 upsert 后表内该 space 是否非空 —— 若本轮 placed 删了一批、upsert 新增另一批，剩余非空应综合判断：`!outcome.failed.is_empty()` 或剩余表行非空。在 `commit_applied_events_with_pending` 同一事务后查一次轻量 `SELECT 1 FROM pending_downloads WHERE space_id=?1 LIMIT 1` 得到准确布尔 `has_pending_downloads` 填进 report）。
     - `report.messages` 附上失败摘要（最多 6 条具体路径 + 错误，末尾附「其余 N 个文件将在后台继续重试」），让用户可见且不刷屏。
   - **下一轮自动重试调度（`run_loop_with`）**：
     - `run_round` 结束后，若 `report`（`Ok`）中 `has_pending_downloads == true` → 不进入 25 秒长轮询！改为在 `tokio::select!` 里 sleep `PENDING_DOWNLOAD_RETRY_DELAY = 2s`（可被 `wakeup` 本地唤醒或 `shutdown.changed()` 打断，立即响应本地新修改）后直接进入下一轮 `sync_once_sync()` 重试 `pending_downloads`。
     - 若 `has_pending_downloads == false` → 走 T6 的正常空闲长轮询逻辑。`on_round(&result)` 照常调用（桌面卡片能实时看到「N 个文件重试中」的消息和剩余下载推进）。

5. **快照分支 `run_round` 改造（`lib.rs:3108-3165`）**：
   - 删除下载前预先给所有 `downloads` 填 `local_updates` 的循环（`3115-3120` 那段预填），因为落位后统一按 `outcome.placed` 真实文件填更准确。
   - 调用 `let outcome = download_multi(...)?;`，`local_updates` 只按 `outcome.placed` 计算真实 `mtime_ns`/`stamp`（合并原有 `local_changes` 删除项），`report.items` 与 `report.downloaded_files` 只统计 `outcome.placed`（快照失败的行写入 `report.messages`）。
   - `pending_upsert` = `outcome.failed` 转 `PendingDownload`。
   - `pending_remove`：`outcome.placed` 的路径 **再加上** 旧 `pending_dl_rows` 中**不在本次 `server_map` 中**的路径（本次快照里服务端已经没有该文件了，说明它在服务端已被删除，不再重试下载它；它对应的本地状态若未落盘则由快照 `base_updates` 的删除项和后续正常 diff 处理）。
   - 调用 `commit_applied_events_with_pending(&space_key, state.last_server_rev, snapshot_rev, Some(fv as i64), &base_updates, &local_vec, &pending_upsert, &pending_remove)?`（保留原 `Some(fv)` 参数使 `base_initialized`/`filter_version` 更新完全一致；`state.last_server_rev = snapshot_rev` 等内存状态更新代码保留）。
   - 同样设置 `report.has_pending_downloads` 供 `run_loop_with` 触发 2s 后重试（快照分支本身后面还会接着执行本地 diff 上传段，本地 diff 因 `pending_dl_paths` 排除 —— 注意本地 diff 的 `pending_dl_paths` 在 `3170` 读取，位于快照分支**之后**执行，因此刚写入的快照失败 `pending_downloads` 会被 `3170` 读到并正确排除 diff，无缝衔接！核实执行顺序：`need_snapshot` 分支在 `3081-3165`，`3170` diff 在其后，顺序天然正确）。

6. **边界情形核对**：
   - 失败下载的路径在本地**原有一个旧版本文件**：`base_updates` 更新为新服务端版本，`local_updates` 不更新（`local_entries` 里仍是旧文件 stamp/hash 或旧状态），该路径在 `pending_dl_paths` 中 → diff 跳过不上传旧文件也不删；下载重试成功后 `place_staged_file` 用新文件 `fs::rename` 覆盖本地旧文件 → 写 `local_updates`（新 stamp/hash）并从 `pending_downloads` 删除 → 下一轮 diff 看到 `local == base` 不再产生 outbox。完全收敛！
   - 失败下载的路径在本地**原本没有文件**：diff 的 `base_map` 循环因 `pending_dl_paths` 跳过 → 不生成 `make_outbox_remove` → **绝不误删服务端文件**。重试成功落盘后正常收敛。用测试重点断言这条！
   - 用户在本机手动删除了某个正在 `pending_downloads` 的路径并新建了别的文件：因为路径在 `pending_downloads` 中，重试下载仍会把服务端权威版本拉回来（与「服务端已更新覆盖」语义一致，直到该版本成功下载一次为止）。在代码注释与方案说明里写明这一语义，用户可接受（只针对极少数下载失败路径）。
   - 快照重对齐（`need_snapshot`）：上面规则清理了不在 `server_map` 中的旧 pending 行，并保留仍在快照中但本轮下载失败的项，不会累积死路径。

**测试**（全部进 `network_sync.rs` 和 `client_store.rs`）：
- `client_store` 单测：`commit_applied_events_with_pending` 在同一事务里写 base/local、upsert pending、remove pending 并推进 `last_server_rev`；中途构造错误回滚时四者都不变（原子性测试）。
- 普通轮部分失败测试：
  1. 服务端造 500 个小文件，在客户端同步下载过程中通过代理或预置让其中 3 个文件在服务端被删除/权限拒绝导致持续失败，其余文件下载过程中触发连接中断一次。
  2. 客户端 `sync_once` 返回 `Ok`，断言：
     - 其余 497 个文件**本轮已全部落盘到同步根目录且内容哈希正确**；
     - 客户端 `last_server_rev` 已推进到 `head_rev`；
     - `pending_downloads` 表恰好有那 3 条失败路径记录；
     - 紧接着再跑一轮 `sync_once`（3 个文件仍失败），断言客户端**没有向服务端上传任何 remove/put 操作**（服务端这 3 个文件若在恢复后仍在、且其他正常文件未被误改），无本地删除请求发向服务端。
  3. 把服务端那 3 个文件恢复正常（重新放入服务端根目录并触发服务端 watcher 或手动用 CLI 让它可下载），客户端再跑一轮 → 3 个文件自动下载落盘、内容一致、`pending_downloads` 清空、再下一轮零上传零下载。
- 旧本地文件存在时的失败测试：本地有一个旧版本文件，远端更新它，下载新版本时注入失败 → 下一轮不触发把旧版本 put 回服务端（断言服务端 `reused_bytes`/上传字节为 0 或 outbox 无该路径项）。
- 快照分支部分失败测试：新客户端首次全量同步时 100 个文件里 2 个持续失败 → 快照游标正常推进且 `base_initialized` 为 true、98 个文件落盘、那 2 个路径不进 outbox remove、后续恢复后自动补齐。

##### 17d 大文件范围下载共享队列与轮内重连

**涉及文件**：`crates/client-engine/src/lib.rs:2422-2508`（大文件范围分组与 worker 执行段）以及 T2 的 `download_ranges_on_conn`

**改动设计**（在 17a–17c 合入后单独提交）：
- 用类似 `SmallWorkQueue` 的共享 `RangeWorkQueue` 替换静态 LPT 整组绑死一个连接的做法：
  - 队列项为 `RangeWork`（`task_index/start/end`，未完成的区间启动时按网格过滤 manifest 后入队）。
  - 共享状态（`Mutex`）：`queue: VecDeque<RangeWork>`、`in_progress_ranges: usize`（已领走未完成的区间总数）、`attempts: HashMap<(usize, u64), u32>`（键 `(task_index, start)`）、`failed: Vec<((usize, u64), String)>`、`aborted: Option<String>`。
  - 每个 worker（总数 `transfer_streams.clamp(1, 8)`，worker 0 用主会话流、其余用 helper 池流）循环：
    - 从队列原子领取一个**工作窗口**（优先同一 `task_index` 的最多 4 个区间、字节不超过 `RANGE_DL_REQ_BYTES`，这样每次领到的窗口可以直接喂给 T2 的单请求/小流水线窗口函数；领取即 `in_progress_ranges += 窗口区间数`）。
    - 在该 worker 的干净连接上调用 T2 的窗口处理函数处理这 1 个窗口：
      - 全部区间完成并已 `manifest.insert` → 归还窗口连接为干净流，队列锁内 `in_progress_ranges -= n`；循环领下一窗口。
      - 中途 `Err` → 当前连接立即废弃不复用；窗口中**已完成并写入 manifest 的区间**不再归还（用本地 `completed_in_window` 计数或检查 `manifest.contains` 得出已完成列表），剩余未完成区间通过 `requeue_ranges` 归还队列：`in_progress_ranges -= n`（完整窗口计数），其中只有**已开始下载失败的那一个区间**递增 `attempts` 并判断是否超限（达到 4 次记入 `failed` 并视为已处理完毕不再留在队列，同时递减相应计数 —— 注意 `in_progress_ranges` 记账要包含进入 `failed` 的区间视为完成处理，确保 `in_progress_ranges` 最终归零）；未开始的其余区间直接重排回 `queue` 不计 `attempts`。
      - worker 遇到断流后通过 `open_stream_hello`（走 helper 池/重连，首 helper 流若断不再占主会话）重新建连继续领取，连续**建连本身**失败上限沿用 6 次并指数退避（上限 5s），超限置 `aborted = Some(err)` 让全体 worker 退出避免永久卡死。
  - 外层 `download_ranges_multi` 在所有 worker 结束后：若队列 `failed` 非空或 `aborted` 非空 → 未完成的 `(task_index)` 进入 `outcome.failed`（按 T17c 写入 `pending_downloads`），已完整下载并通过整文件根哈希校验的任务进 `outcome.placed`。大文件只有全部区间齐了且叶哈希聚合 `content_hash_from_leaves == task.hash` 通过才进 `ready_big` 落位（`lib.rs:2489-2518` 现有核验逻辑保留）。

**测试**：
- 集成测试（代理注入断流，现有 `range_download_resumes_only_missing_ranges_across_rounds_after_connection_drop` 保留）：
  - 新增 `multi_range_download_survives_mid_round_connection_drops_without_failing_round`：代理在累计转发若干 MiB 后切断大文件下载 helper 连接（切断次数 2–3 次，小于重试预算），断言 `download_multi` 对应的 `sync_once` **第 1 轮就直接 `Ok` 收敛**、同步目录文件字节正确、`pending_downloads` 为空（无需等第 2 轮），且 `bytes_downloaded` 大于文件逻辑大小但只含断流重传损耗的合理上界（断言完成重传的部分区间被续传而非整文件从头重下：例如 96 MiB 文件切断在 50 MiB 后，`bytes_downloaded` 小于 `96 MiB + 64 MiB` 即小于重下整文件的量，宽松上界防 flaky）。

**验收标准（T17 整体）**：个别持续失败文件不再连坐健康文件的落盘与游标推进、不触发误删除；重试自动在后台有界间隔内收敛；大文件范围流断开后轮内自愈续传。

---

#### T18 服务端 watcher 退避调度修复与 reconcile 锁/stat 精简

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

#### T19 桌面停止响应与运行状态落库去重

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

## 5. 推荐实施顺序、依赖关系与提交切分

### 5.1 依赖关系说明

虽然任务编号按模块逻辑编排，但实际编码顺序需考虑文件内交叉引用（下面已给出无循环依赖的顺序）：

- **T0 最先做**：先把基准扩展写好并用**未修改任何业务代码的基线 `fa4a5bc`** 采集基线指标（避免优化完成后才写基准，无法做严格 A/B）。
- 阶段 1 内部顺序：`T1 → T3 → T2 → T4 → T5`。
  - T1 先做 `Bytes` 与帧写缓冲，后续 T2/T5 直接写 `Bytes` 类型代码。
  - T3 先于 T2：T2 的 `download_ranges_on_conn` 用到了 T3 提供的 `manifest.contains(...)`（若坚持先 T2，临时用 `get(...).is_some()` 再替换亦可，统一按 T3→T2 最顺）。
- 阶段 2 顺序：`T7（仅先缓存 TlsConnector + IP 优选）` 与 T6 相互独立，但 T6 改 `run_loop_with` 与 `sync_once_inner`、T7 改 `run_round` 的 Prepare 段，建议顺序 `T6 → T7 → T8`，`T8` 依赖 T6 里长轮询消费 `result` 的字段判断条件已落地，顺序执行零冲突。
- 阶段 3 顺序：`T9 → T10 → T11 → T12 → T13 → T14 → T15`。
  - T10 定义 `DELTA_MIN_SIZE` 共享常量、`IngestReady.expected_hash`、`OuterLeafHasher` 和 reader 池真上限，T11/T12/T15 都直接复用这些成果，故 T10 在前。
  - T11 的 `ingest_info_many` 和批量区间查询接口若 T13 也需要，由 T11 先加、T13 直接调用（方案 T13 已引用 `ingest_info_many`）。
  - T12 的 `filter_json` 条件发送已在 T8 部分改过（T8 只改 `ClientBatchResult.filter_json` 和 `server_entry`），T12 只重写 `need_snapshot` 判定和事件分页段，合并时保留 T8 的 `filter_json` 条件逻辑即可。
- 阶段 4 顺序：`T16 → T17（17a → 17b → 17c → 17d） → T18 → T19`。
  - T17c 改 `run_loop_with` 的重试分支时，T6 已改完该函数，基于 T6 后的代码插入 `if report.has_pending_downloads { sleep 2s 可打断; continue; }` 分支即可。
  - T16 只改 `core/hash.rs`、`client-engine/lib.rs` 和服务端 `engine.rs` 的 `load_basis_blocks`，不碰 `watcher.rs`；T18 独占 `watcher.rs`（除 `store.rs` 的 `live_entries_under` 小改与 T15 不同函数，按顺序串行无冲突）。

### 5.2 推荐提交顺序总表

| 顺序 | 任务 | 提交说明建议（conventional commit 中文摘要，参照 git log 风格） |
| --- | --- | --- |
| 1 | T0 | `test(perf): 扩展同步基准场景并支持延迟限速中继与重复取中位数` |
| 2 | T1 | `perf(frame): 大载荷字段改 Bytes 零拷贝解码并合并帧头体单次写入` |
| 3 | T3 | `perf(download): 范围清单改追加式二进制日志并兼容迁移旧 JSON` |
| 4 | T2 | `perf(download): 大文件范围合并多区间流水线请求并去除冗余哈希与 seek 锁` |
| 5 | T4 | `perf(download): 小文件整文件语义免双哈希并改为并发 fsync 与宽窗口` |
| 6 | T5 | `perf(server): 下载读盘与路径预检下沉 tokio fs 并复用读缓冲` |
| 7 | T6 | `perf(client): 长轮询独立控制连接复用并在空闲超时跳过重扫` |
| 8 | T7 | `perf(client): 复用 TLS 配置与辅助流连接并按组流水线 Prepare` |
| 9 | T8 | `perf(proto): 裁剪提交响应冗余条目并仅在过滤版本变化时下发规则` |
| 10 | T9 | `perf(db): 循环 SQL 预编译与 json_each 固定批量查询并优化客户端 outbox` |
| 11 | T10 | `perf(ingest): 降低区间与块缓存写放大并收紧 reader 连接池和 fsync 并发` |
| 12 | T11 | `perf(upload): 上传流处理下沉阻塞流水线并定时批量落库 SmallPack 进度` |
| 13 | T12 | `perf(batch): 空拉取走只读快路径并将大跨度增量按字节预算分页` |
| 14 | T13 | `perf(prepare): 收窄 space_lock 并将差量预填改为连续块位置写` |
| 15 | T14 | `perf(fs): 精简路径与过滤重复系统调用及客户端本地缓存全表重写` |
| 16 | T15 | `perf(gc): 保留期清理改线性主键删除并补齐墓碑块缓存清理与 TCP keepalive` |
| 17 | T16 | `perf(hash): 多核并行计算大文件叶哈希并按字节 LRU 缓存与按需生成块清单` |
| 18 | T17a | `fix(download): 批次预检失败二分隔离且预取同伴不累计重试次数` |
| 19 | T17b | `perf(download): 进程内复用已验证小文件暂存免重复全量哈希` |
| 20 | T17c | `feat(sync): 下载失败项登记 pending_downloads 后允许成功子集落盘并推进游标` |
| 21 | T17d | `perf(download): 大文件范围改共享队列动态领取与轮内断流重连` |
| 22 | T18 | `fix(watcher): 修复退避忙循环与全局退避队头阻塞并精简核对锁内 IO` |
| 23 | T19 | `perf(desktop): 空闲轮跳过任务库写入并在管理器锁外等待停止线程` |

**切分原则**：每个 commit 必须独立编译通过、该任务相关测试通过，不夹带格式化无关文件的大 diff。若某任务实现过程中发现需要超出本文约定的接口调整，先做小重构 commit 再落功能，保持单个 diff 可审查。

---

## 6. 验收门禁与基准对比判定标准

### 6.1 每阶段必跑门禁（与 `.github/workflows/server-ci.yml` 对齐）

每个任务完成后至少跑本 crate 测试；**每阶段结束以及最终交付前**跑全部门禁：

```bash
# 注意 macOS 本机若 TMPDIR 指向符号链接目录导致临时路径校验失败，沿用归档记录设置 TMPDIR=/private/tmp
TMPDIR=/private/tmp cargo test --workspace --locked --all-targets
cargo clippy --workspace --locked --all-targets --all-features --keep-going -- -D warnings
cargo clippy -p hoping-sync-client --no-default-features --locked --all-targets --keep-going -- -D warnings
cargo build --locked -p hoping-sync-client --no-default-features --bin hoping-sync-client
python3 scripts/test_package_server.py
python3 scripts/test_check_environment.py
python3 scripts/smoke_server_e2e.py
python3 scripts/package.py --dry-run
git diff --check
```

涉及 `Cargo.toml` 依赖/feature 变更的任务（T5 `tokio/fs`、T15 `socket2`），在对应任务内先执行一次不带 `--locked` 的 `cargo check` 更新 `Cargo.lock` 并确认无新增第三方包版本（除 `socket2` 边关系外其它包列表不变），随后所有后续门禁均带 `--locked`。提交前核对 `Cargo.lock` diff 只包含预期的依赖声明变化。

涉及协议/DB 语义的额外检查：
- `docs/SERVER_PROTOCOL.md`：本方案不改 wire 字段编号与能力位，但改了 `ClientBatch` 增量分页行为（单页按 2.5 MiB 预算截断、`head_rev` 可能大于本页最后事件 rev、`span > 50_000` 不再强制快照）。在 T12 commit 中**同步更新 `docs/SERVER_PROTOCOL.md`** 里关于 `MAX_INCREMENTAL_SPAN`、快照触发条件、`ClientBatchResult` 分页语义的段落，保持文档与实现一致。
- 检查 `docs/Task/README.md`：开始实施时将本方案移入或链接为「活跃任务」，完成后归档到 `docs/Task/Archive/2026-12/` 并更新 README 记录。

### 6.2 性能 A/B 测试方法

1. 二进制构建：基线 `fa4a5bc`（用 `git worktree add /tmp/hs-base fa4a5bc` 独立目录构建，避免污染工作区）与候选版本分别 `cargo build --release --locked` 出 `hoping-sync-server` 和 `hoping-sync-client`（无头 `--no-default-features` 构建 release 客户端更快且不依赖 GUI：`cargo build --release --locked -p hoping-sync-client --no-default-features --bin hoping-sync-client`，服务端 `cargo build --release --locked -p hoping-sync-server --bin hoping-sync-server` —— 注意基线服务端与候选服务端每次 A/B 时**必须同版本成对替换**或固定服务端只换客户端测客户端侧收益，说明每个场景的变量）。
2. 交替对照：同一场景下按「基线 A → 候选 B → 候选 B → 基线 A」或 `A B A B ...` 交替跑 `--repetitions 5`（小文件大批量场景可 5 轮，长轮询扇出场景 3 轮），取中位数并记录最小/最大离散度；机器保持接电源、关闭其它重负载任务。
3. 网络/环境矩阵（尽量覆盖）：
   - 本机 loopback（无延迟）跑默认套件回归，确认无性能倒退。
   - 本机 + Python 延迟限速中继（模拟 DERP：RTT 60–120ms，限速 20–100 Mbps 或按现场瓶颈设几 Mbps 档）跑 `ranged_dl_rtt`、小文件下载、增量上传。
   - 有条件时在真实 DERP 中转环境（用户 NAS + 桌面客户端）做安装前后对比：记录相同目录首次/增量同步耗时、卡片 ETA 稳定性、上传大文件期间下载响应延迟、暂停/退出响应时间。

### 6.3 预期改进方向与记录原则

各场景不预设夸大的承诺百分比，按以下可验证方向验收，实测数值如实回填 §9：

- `default` 套件：小文件上传、增量上传、128 MiB 大文件上传/下载相比基线不倒退（回环噪声 ±5% 内视为持平，超出则查明原因）。
- `tiny_dl_4k`（高 RTT 中继开启时对比更明显）：小文件下载文件/s 提升，或同吞吐下 CPU/fsync 停顿减少；无代理错误导致的整轮重试放大。
- `ranged_dl_rtt`（带宽限速高于单流窗口受限速率、且 RTT 80ms）：单个大文件多流下载吞吐高于基线（消除了 32 MiB 停等气泡）；开启范围动态队列后代理注入切断时**第 1 轮直接成功收敛**的比例为 100%。
- `smallpack_mass_upload`：2 万小文件上传总耗时下降；服务端进程 FD 峰值有硬上界（LRU + SmallPack 即用即关）；代理中途切断后重连重传字节显著少于「整组已传小文件全部重传」的基线。
- `longpoll_fanout`：多客户端订阅时外部/写入者提交后其他客户端可见延迟 p50/p95 下降；服务端进程空闲 CPU 下降（可在基准中采样 `ps -o %cpu` 辅助记录）。
- 数据库体积/维护：`file_blocks` 行数不再随小文件数线性增长；含百万级 `changes` 行的 retention pass 完成时间相比旧 SQL 大幅缩短且执行期间客户端小批提交不长时间卡住。

---

## 7. 兼容性矩阵与回滚方案

### 7.1 新旧客户端/服务端混跑矩阵

本期所有线上消息类型、tag、字段号、能力位均未新增或修改语义破坏，唯一线上行为变化为：
- `AckItem.server_entry` 在 `detail_path == request_path` 时不填（T8）：旧客户端只在 `detail_path != request_path` 或 `pull_server` 回退分支读它，安全。
- `ClientBatchResult.filter_json` 在版本未变且不需快照时为空字符串（T8）：新旧客户端都只在 `need_snapshot || filter_version 变化` 时读取，安全。
- `ClientBatchResult.events` 单页最多约 2.5 MiB、落后超 5 万 rev 不强制快照而是分页增量（T12）：旧客户端拉完一页推进游标后进入长轮询立即被服务端唤醒拉下一页，自动连续追平，无需快照。
- `DownloadItem` 小文件请求用 `length=0, offset=0` 整文件语义（T4）：仅用于已协商 `CAP_RANGE_DOWNLOAD` 的新客户端路径，服务端原有逻辑天然支持；无范围能力时走原 `download_files` 不变。

| 客户端 \ 服务端 | 旧服务端（`fa4a5bc`） | 新服务端（本方案后） |
| --- | --- | --- |
| **旧客户端** | 原行为 | 完整兼容：范围下载、SmallPack、快照（每页仍带 `filter_json`）、增量分页续拉均按旧语义正常执行 |
| **新客户端** | 完整兼容：范围多区间请求是旧服务端已支持的 `items` 列表；小文件 `length=0` 服务端原语义支持；长轮询控制连接发普通空 ops `ClientBatch` 旧服务端支持；无 `CAP_RANGE_DOWNLOAD` 时照旧回退整文件下载 | 完整启用全部优化 |

### 7.2 数据库与磁盘文件回滚

- 服务端 `server.sqlite3`：`SERVER_SCHEMA_VERSION` 保持 1，只新增了索引 `pending_ops_kind_space_created`，无表结构列变更 → 旧版服务端二进制可直接打开运行，回滚无需导数据或删库。
- 客户端数据库（路径以 `ClientStore` 打开文件为准）：`CLIENT_SCHEMA_VERSION` 保持 1，只新增了表 `pending_downloads` 和索引 `outbox_space_seq`，旧版客户端二进制可直接打开，不读 `pending_downloads` 表。
  - **回滚安全注意事项（写进版本发布说明）**：如果回滚前客户端存在尚未完成的 `pending_downloads` 项（游标已推进、对应远端文件还没落盘到本机），旧版客户端没有这张表的补偿和 diff 排除逻辑，会把这些缺失文件误判为「本地删除」并上传 `remove` 到服务端。因此规定：
    1. 升级顺序为**先服务端、后客户端**。
    2. 客户端回退旧版本前，先在当前版本让任务同步完成（确认 `pending_downloads` 为空，任务卡片无下载失败重试项）再回退。
    3. 若必须在存在未完成 `pending_downloads` 时紧急回退，回退后首次启动**先暂停该任务的上传/双向同步（或离线备份本地未上传改动后，清空该任务的客户端本地元数据 `data_dir` 目录并以干净本地目录重新接入做全量快照对齐）**，绝不能直接让旧版在「游标已新、本地文件不全」的账本下跑普通 diff。
    - 发布文档落点：T17c 实施时同步把上述回滚条件补充到 `docs/FAQ.md` 或发布说明中，避免现场升级后直接降级触发问题。
- 暂存区文件：范围清单新增 `.ranges.log`，旧版客户端回滚只认 `.ranges.json`：回滚前若存在正在续传的大文件 `.ranges.log` 未完成下载，旧客户端会忽略它并新建自己的 `.part` 重下（`.ranges.log` 及 `.log.tmp` 由 T3 扩展后的 7 天 TTL 清扫规则清理）。不会产生错误文件内容，只可能重下未完成的下载。

---

## 8. 实施陷阱核对清单（动手前必读）

以下每条都是本轮代码核查中实际发现的「看起来能改、改了就会出 bug」的点：

1. **不要在长轮询主连接或上传/下载流上用 `timeout(select! recv)` 取消读帧**：`read_frame` 的缓冲在 future 局部变量里，取消即丢半帧。要么 T6 用独立控制连接并在取消后丢弃控制连接，要么 T11 用 channel `recv_timeout`（mpsc 取消安全）。同理服务端 `engine.rs:968` 长轮询 `select!` 收到任何帧即关连接是**有意设计**（防止静默吞流水线请求），不要为了同连接复用去改它除非重新设计取消协议。
2. **不要裁剪 `EventOp` 自产事件或跳号分页**：客户端 `lib.rs:3474` 检查 `event.rev != cursor + 1` 直接 `need_snapshot = true`。T12 分页必须按 `rev` 严格连续切分，`head_rev` 保持真实 head。
3. **不要给 `SnapshotPage` 只在首页发 `filter_json`**：客户端 `fetch_snapshot` 返回**最后一页**的 `filter_json`（`lib.rs:1326,1333`），旧客户端拿到空规则会出问题。本期保持每页携带。
4. **不要在 `AckItem` 里随手省略 `detail_path` 或改 `outcome` 字符串**：客户端直接读取 `item.detail_path` 拼报告、算冲突、插下载任务，未做非空回退。本期只省略 `detail_path == op.path` 时的 `server_entry`。
5. **推进 `base_entries` 前必须保证未落盘下载路径在 `pending_downloads` 中且 diff 排除它们**：`lib.rs:3194` 对「base 有文件而本地无文件」一律生成 `make_outbox_remove` 上传删除。漏掉任何一个 diff 循环（包括 `local_map` 侧避免误传旧本地文件）都会引发数据丢失。同理快照分支不能再提前为未落盘下载项预填 `local_updates`。
6. **watcher reconcile 改 CAS 前必须先确认内部是否已校验 expected rev**：`apply_external_changes` 与 `watcher.rs:322` 谁负责 CAS 要先读代码确认，删除外层检查前确保内层确实比较了 expected `entry_rev`，不能凭猜测删锁。
7. **`file_blocks` 的键是「整文件 content_hash + block_index」，值是「单叶 32 字节哈希」**：`IngestReady.expected_hash`（整文件总哈希）与 `leaves`（叶哈希列表）不能混用；T10 修改 `complete_ingest_batch` 前先读 `store.rs:1350-1374` 原文确认 `SELECT expected_hash` 的确切用途和 `IngestReady` 字段，并同步改 3 处单测构造。
8. **`SmallFsyncPool` worker 不能持锁执行 `sync_all`**：共享 `mpsc::Receiver` 的 `Mutex` 只能在 `recv()` 瞬间持有，拿到 job 后立刻释放锁再刷盘，否则 4 线程并发 fsync 形同虚设。同理 SmallPack 服务端处理 `ingest_owners` 锁内绝不能执行 SQL 查询。
9. **SmallPack 阈值 flush 与 `open_files` 缓存**：SmallPack 分支每个 entry 的 `.part` 写入偏移要照抄原代码（当前打包项是整文件缺失，但务必核对原写入偏移参数而不是凭假设写 0）；新增 `open_files` LRU 后要同步清理 LRU 索引队列，避免 map 与队列不同步。
10. **服务端上传流 `block_on` 与 `spawn_blocking` 线程数**：T11 上传流每个上传连接在阻塞阶段会占用 1 个 `spawn_blocking` 协调/工作线程（外加 async 收帧任务）。tokio 默认 blocking 池上限很大（默认 512），多客户端高并发上传不会耗尽；但若同时并发上传连接数达数百，channel 容量 64 帧（最坏约 64 × 1 MiB = 64 MiB/连接上限）也要留意内存，建议把上传帧转发 channel 容量定为 **16 帧**（约 16 MiB/连接在途背压缓冲）更稳。
11. **T12 的 `EVENTS_PAGE_BYTE_BUDGET = 2.5 MiB` 必须按最终 `ClientBatchResult` 总编码大小估算留余量**：累加 `EventOp::encoded_len()` 再加上每条 protobuf tag/长度前缀（`encoded_len` 对嵌套 message 字段不含外层 tag+len，约再加每条 4–10 字节）以及 `AckItem` 体积（第一页还有最多 2000 个 `AckItem`！）。**第一页同时含 `ack.items` 和 `events` 时**，预算应按 `ack_items 编码总字节 + events 累计编码字节 <= 2.8 MiB` 控制（而不是只算 events），确保第一页总帧体也远低于 4 MiB `MAX_STREAM_FRAME`。这是分页实现里最容易漏掉的细节。
12. **并行叶哈希 `File::try_clone` 共享偏移**：Unix `dup` 出来的 fd 共享 file offset，多线程若用普通 `seek+read` 会互相抢游标。T16 指定用独立 `open(path)` 句柄或严格 `FileExt::read_at` 位置读，二者不可混用。
13. **`file_blocks` 游标扫描与短写事务并发**：在 `reader` 只读游标迭代过程中通过 `store()` writer 连接提交删除，只在 WAL 模式下安全（服务端已是 WAL），且要求二者不是同一个 SQLite `Connection`；不能在同一条 `Connection` 上有未读完的 statement 时对其执行 `DELETE`（SQLite 允许但语义会变），使用 reader 池独立连接规避。
14. **`.ranges.log` 的 `compact` 换 inode 后必须重开 append 句柄**：否则其它线程后续 `insert` 会把新区间写进已被 rename 替换掉的旧 inode 文件句柄，磁盘上新文件丢失后续记录。T3 测试已专门覆盖。
15. **哈希并行化只并行叶摘要、外层仍走 `content_hash_from_leaves`**：外层 BLAKE3 有 domain 分隔与叶数前缀（`outer_hasher` 中 `outer.update(DOMAIN); outer.update(&expected_leaves(size).to_le_bytes())`），不要自己在 worker 里并行 outer Hasher 树模式（blake3 树的 chunk 边界是 1024 字节而非我们的 1 MiB 协议叶规范，直接用 `blake3::Hasher` 并行 `update` 会改变结果！）。只并行 `leaf_hash` 再顺序喂 `outer` 才严格等价。

---

## 9. 验证结果与实测记录（实施时回填）

实施完成后在本节记录：

### 9.1 门禁结果

- 全量 `cargo test`（列出测试套件数量与结果）：
- 双模式严格 clippy：
- `smoke_server_e2e.py` / `test_package_server.py` / `test_check_environment.py` / `package.py --dry-run`：
- `Cargo.lock` 变化说明：

### 9.2 性能 A/B 中位数对比表（release 二进制，交替重复 N 轮取中位数）

| 场景 | 关键参数 | 基线 `fa4a5bc` | 本方案 | 变化 | 备注（噪声/离散度/链路条件） |
| --- | --- | --- | --- | --- | --- |
| 1500×16KiB 小文件首次上传 | loopback，default 套件 | 待填 | 待填 | 待填 | |
| 150 小文件增量上传 | loopback | 待填 | 待填 | 待填 | |
| 1500×16KiB 小文件首次下载 | loopback | 待填 | 待填 | 待填 | |
| 128 MiB 大文件上传 | loopback | 待填 | 待填 | 待填 | |
| 128 MiB 大文件下载 | loopback | 待填 | 待填 | 待填 | |
| `tiny_dl_4k` 5000×4KiB 小文件下载 | loopback | 待填 | 待填 | 待填 | |
| `tiny_dl_4k` 5000×4KiB 小文件下载 | 中继 RTT 80ms | 待填 | 待填 | 待填 | |
| `ranged_dl_rtt` 256 MiB 单文件范围下载 | 中继 RTT 80ms / 限速 100 Mbps | 待填 | 待填 | 待填 | |
| `smallpack_mass_upload` 2 万×1KiB 上传 | loopback / FD 峰值 | 待填 | 待填 | 待填 | FD 峰值单独对比 |
| `longpoll_fanout` 8 客户端扇出 | p50 / p95 可见延迟 ms | 待填 | 待填 | 待填 | |
| 50 万行 GC 清理 SQL 微基准 | `changes` / `processed_ops` | 待填 | 待填 | 待填 | 可引用 SQLite trace/计时单测结果 |

### 9.3 实测中未达预期或回退的项

（如实记录：若某项在回环或高 RTT 下未体现收益甚至退化，写明数据与原因分析，必要时关闭对应常量或回退该子任务，不强行保留负收益复杂度。）
