# 下载按范围分片与断点续传方案

**状态**: ✅ 已完成 (完成时间: 2026-12-24；开始时间: 2026-12-24)

## 任务目标

让客户端下载大文件时支持按字节范围请求，带来两个能力：

1. **大文件跨多条连接并行下载**：不再一个大文件只跑一条连接。
2. **下载断点续传**：下载中途出错、进程被中断或连接断开后，下一轮复用已完整落盘且校验通过的范围，只重新下载未完成或损坏的范围。

上传方向的多连接分片**不在本任务内**：上传流是“任一连接发 `FinishUploads` 即收尾会话”，多连接共传一个 `transfer_id` 与该语义冲突，需要重做服务端上传会话状态模型，另立任务评估。

## 问题分析

旧实现的局限：

- `DownloadItem` 只有 `path`、`expected_hash`、`mtime_ns`，服务端 `handle_download_files` 只能从第 0 字节顺序读到末尾，无法请求区间。
- 客户端下载临时文件名含 `pid` 与递增序号，中断后下轮只能新建临时文件从头下载，旧临时文件残留。
- `download_multi` 按文件分组，一个大文件只能分给一条连接，吞吐受单条 TLS 流限制。

## 子任务列表

- [x] R1：协议与协商——`DownloadItem` 范围字段、`DownloadFileStart.offset`、`CAP_RANGE_DOWNLOAD` 能力位与服务端范围读取校验
- [x] R2：客户端范围下载与续传——预分配暂存文件 + 位置写 + 叶哈希清单（`RangeManifest`）
- [x] R3：客户端多连接调度与统一校验落盘——缺失范围 LPT 分组、内存聚合叶哈希核对整文件哈希、全部成功后统一 rename
- [x] R4：能力位回退——服务端未声明 `CAP_RANGE_DOWNLOAD` 时走原有整文件下载路径
- [x] R5：测试、基准、全量门禁与文档（含外部审核复审）

## 每个子任务的改动内容

### R1 协议与服务端（`crates/proto`、`crates/server/src/engine.rs`）

- `DownloadItem` 新增 `offset`（tag 4，默认 0）和 `length`（tag 5，0 表示从 `offset` 到文件末尾，整文件请求时即 `offset = 0, length = 0`）。旧客户端不发这两个字段，解码为 0，服务端行为与旧版完全一致。
- `DownloadFileStart` 新增 `offset`（tag 6），`size` 仍是整文件大小。
- `DownloadFileEnd.content_hash`：整文件请求（`offset == 0 && length == 0`）仍返回 `item.expected_hash`（协议内容哈希）；范围请求返回**实际发送的范围字节**的普通 BLAKE3 摘要。
- 服务端校验：路径经 `checked_join`、目标必须是普通文件，`end = length == 0 ? size : offset + length` 且检查 `u64` 加法溢出，拒绝 `offset > size` 或 `end > size`。**校验阶段只用 `fs::metadata` 不持有 `File` 句柄，发送循环里再逐个打开**（外部审核 R3：避免大批量任务把全部 FD 持有到发送结束）。 同时显式拒绝 `offset != 0 && length == 0`（非整文件范围必须给非零长度，`offset == 0 && length == 0` 的整文件旧语义保持不变）。
- 能力位 `CAP_RANGE_DOWNLOAD = 1 << 4`：服务端 `Welcome.capabilities` 与客户端 `Hello.capabilities` 均声明；客户端是否启用范围下载只看 `Welcome.capabilities`（`session.server_caps`）。

### R2 客户端范围下载器与清单（`crates/client-engine/src/lib.rs`）

- 范围大小 `DL_RANGE_SIZE = 32 MiB`（`LEAF_SIZE` 1 MiB 的整数倍，除最后一个范围外，每个范围的叶哈希序列正好拼在整文件叶列表的对应位置）。
- ≤ 32 MiB 的文件按单个范围下载到按 `(path, hash)` 确定的临时文件 `.hoping-sync-stage/dl-one-<path_tag12>-<hash16>.part`（`truncate` 覆盖，不用 `pid+seq` 避免撞名与残留泄漏），边下边用 `ContentHasher` 算协议内容哈希（0 字节文件核对空叶列表的内容哈希）并 `sync_all`，通过后加入 `ready_small` 等待统一落盘；失败轮保留已验证的小文件临时件，下一轮重读算完整内容哈希一致则直接复用（未验证或损坏的临时件不会复用）。小文件也按大小 LPT 分到多条连接并行下载。
- > 32 MiB 的文件：
  - 暂存文件固定命名为 `.hoping-sync-stage/dl-ranged-<path_tag12>-<hash16>.part`，其中 `path_tag` 是路径的 BLAKE3、`hash16` 是整文件哈希前缀。路径参与键的构造，不同路径但内容完全相同的文件不会共用暂存文件。
  - 打开后 `set_len(task.size)` 预分配一次，多连接用 `Mutex` 保护的 `seek + write`（`write_range_at`）按绝对偏移位置写入，不整段读入内存。
  - 每个范围下载时同时核对：`DownloadFileStart.offset == start`、`size == task.size`、`content_hash == task.hash`、块 `index` 与偏移连续、每块非空且不越界、总字节数等于请求长度、`DownloadFileEnd.content_hash` 等于本范围普通 BLAKE3 摘要（`len > 0` 时）。
  - 边下边按 1 MiB 攒叶缓冲计算 `leaf_hash`（注意块大小与残余缓冲叠加可能超过 1 MiB，必须按 `>= LEAF_SIZE` 切分）；整段收完并通过范围 BLAKE3 校验后，把该范围的叶哈希数组写入 `RangeManifest`。
  - `RangeManifest` 落盘为 `<stage>.part.ranges.json`（JSON `{"start-end": [leaf_hex, ...]}`），在 `io_lock` 内完成快照 + 写 `.tmp` + `sync_all` + 原子 `rename`（避免旧快照后 rename 覆盖新快照，以及掉电后清单未落盘），锁顺序恒为 `io_lock → entries`。加载时先按本文件的范围网格与叶数做白名单过滤，再逐项重读磁盘核对叶哈希。
  - 下轮复用规则：清单中记录的每个区间都要用 `read_range_leaves` 重读磁盘字节重算叶哈希，只有与清单记录完全一致才复用；不一致的从清单移除并把清理后的清单重新落盘（磁盘文件被改过时不会拿旧清单去聚合）；清单里没有的区间视为未完成，整段重下。

### R3 多连接调度、内存整文件校验与统一落盘

- 把大文件的所有缺失范围汇总后按大小做 LPT 分到 `transfer_streams.clamp(1, 8)` 个组：第 1 组默认在主会话连接下载（若主会话在前面的小文件阶段已出错 `main_ok=false`，则改用辅助连接或不占用脏主会话），其余各开一条 `open_stream_hello` 辅助连接（`client_id` 带原子递增序号 `multi-dl-<pid>-<n>` 互不重名），在 `std::thread::scope` 中并发执行。某条 helper 失败只记入 `failures`，不阻断其他连接继续把完成的分段落盘进暂存与清单（下轮可续传）；但本轮整体仍返回 `Err`、不推进账本。
- 连接纪律约定：`download_ranges_on_conn` 返回 `Err` 后该连接流中可能残留未读的 `DownloadChunk` 帧，**绝不复用该 `TlsFramed`**；任何连接错误都使本轮返回 `Err`，外层 `sync_once_inner` 把 `self.session` 置 `None` 关闭会话，下轮重连。
- 验证阶段：对每个大文件按范围顺序收集 `manifest.get(start, end)` 的叶哈希，齐全且数量等于 `expected_leaves(task.size)` 时用 `content_hash_from_leaves` 在内存中核对 `task.hash`——**不需要拼装复制、也不需要重读整个暂存文件算哈希**。若叶哈希全部自洽但整文件哈希不符（如历史错误缓存），删除该暂存文件与清单并报错，下一轮从头下载，避免死循环。
- **统一提交语义（外部审核 R2）**：本轮所有任务全部成功之前，不把任何文件移入同步根目录（保证磁盘上的文件与 `base_entries` / `local_entries` / `last_server_rev` 账本一致）。有失败时：删除已下载好的小文件临时 `.part`、保留大文件暂存与清单供下轮续传，返回 `Err`。全部成功时：小文件直接 `rename` 到位（下载时已 `sync_all` 并设置 mtime），大文件 `sync_all`、设置 mtime 后 `rename` 到目标路径并删除清单；步骤 4/5 的错误统一汇入错误列表而不是提前 `?` 绕过清理。暂存文件名不含随机序号，同一 `(path, hash)` 下轮复用同一暂存。另提供 7 天 TTL 的暂存目录清扫（只清理不在本轮活跃清单内、名称以 `dl-ranged-`/`dl-one-` 开头且 7 天未修改的文件）。

### R4 能力位回退

`session.server_caps & CAP_RANGE_DOWNLOAD == 0` 时，`download_multi` 直接调用未改动的旧版 `download_files`（整文件下载）。测试 `range_download_falls_back_to_whole_file_when_server_lacks_capability` 覆盖（服务端只声明 `CAP_ZSTD_SMALL`，客户端 `bytes_downloaded` 等于整文件大小且内容一致）。

### R5 测试、基准与审核记录

自动化测试（`crates/client-engine/tests/network_sync.rs`）：

- `large_file_downloads_reuse_verified_manifest_ranges_and_redownload_corrupt_ones`：64 MiB+ 尾段文件，预置暂存与清单，其中第 1 段在磁盘上被篡改但清单仍是正确叶哈希——客户端重算磁盘叶哈希识别篡改，只重下第 1 段和尾段（`bytes_downloaded == len - 32 MiB`），第 0 段复用，落盘后暂存与清单清理。
- `range_download_resumes_only_missing_ranges_across_rounds_after_connection_drop`（外部审核 R1 要求补的真正跨轮中断测试）：客户端 `transfer_streams = 1` 通过本测试内的 TCP 代理连接服务端，代理在累计转发超过 40 MiB 时切断连接。第一轮 `sync_once` 返回 `Err`，同步根目录**没有**出现半文件，暂存 `.part` 与 `.ranges.json` 保留且清单里只有已完整下完的 `[0, 32 MiB)` 一项（中途断掉的第二段没被误记）；第二轮同一客户端自动重连正常完成，`bytes_downloaded` 恰好等于剩余两段之和（`len - 32 MiB`），内容逐字节一致，清单与暂存清理完毕。
- `multi_range_files_download_and_converge_across_clients`：40 MiB+999、70 MiB+17、1 MiB、0 字节多种尺寸，多客户端下载与增量修改一致。
- `range_download_falls_back_to_whole_file_when_server_lacks_capability`：能力位回退。

基准结果（回环网络、debug 构建、全新客户端首次拉取单个 256 MiB 文件，`scripts` 外临时脚本 `/tmp/hs_dl_bench.py`，`c63d0cc` 与本轮实现交替执行）：

- 7 次样本 × 2 轮：基线中位数 0.651s / 0.705s（393 / 363 MiB/s），范围版中位数 0.716s / 0.634s（357 / 404 MiB/s）。
- 12 次样本 × 2 轮（最终代码）：基线中位数 **0.652s / 0.613s**（392.5 / 417.5 MiB/s），范围版中位数 **0.660s / 0.653s**（387.7 / 391.9 MiB/s）。两组样本最低四分位均落在 0.58–0.60s 区间，组内离散度（0.58–0.88s）大于组间差异。
- 纳入第二轮审核修复（清单写 `.tmp` 加 `sync_all`、helper 连接命名唯一化等）后的最终二进制复测（9 次 × 2 轮）：中位数 **0.680s / 0.673s**（376.7 / 380.3 MiB/s），最低样本 **0.595s**，中位数比前一组高约 2–3%（清单 fsync 在同一文件多连接间串行执行，加上运行间波动），最低分位与基线一致。结论：消除了第一版 25–30% 的退化，但回环单文件吞吐不宣称优于基线（中位数基本持平或略慢几个百分点）。
- 对比第一版“独立分段文件 + 拼装复制”曾出现的 **慢 25–30%**（0.75–0.84s），改为共享暂存位置写 + 内存聚合叶哈希后，拼装复制与整文件二次重读被消除，回环单文件吞吐已回到基线同一水平（差异在 ±3–6% 的运行间噪声内，**不宣称单流回环场景提速**）。
- 多连接范围下载在回环上未体现加速的原因：回环带宽远高于单条 TLS 流的 CPU/协议栈处理极限，单流已基本跑满回环吞吐。本功能的实际收益是**中断后只补缺失字节**（续传测试实测下轮只传 64/96 MiB）以及在高延迟或单连接限速链路下的多流并行拉取。

外部审核意见与处理记录见下文对应章节。

## 预期效果和验收标准

- 支持能力位的服务端上，大文件可跨多连接并行下载；中断或失败后重连只重新传输未完成或校验不通过的范围。
- 每个范围有传输级 BLAKE3 校验 + 落盘叶哈希清单校验，最终落盘文件有协议内容哈希校验；任何文件在全部验证通过前不会出现在同步根目录。
- 不支持能力位的旧服务端行为完全不变。

## Decisions Made

- **暂不做单个大文件跨流上传**：服务端按 `FinishUploads` 收尾整个 `transfer_id` 的状态模型不支持多连接共传一个文件。
- **弃用独立分段文件 + `.digest` sidecar，改为单暂存文件位置写 + 叶哈希清单**：第一版独立分段方案在回环 256 MiB 基准中比基线慢约 25–30%（拼装时全量读分段再写一遍完整文件并 `sync_all`、且重复读盘算 BLAKE3），而位置写 + 叶哈希清单消除了拼装复制和二次重读，分段文件命名碰撞（同内容不同路径共用分段导致先拼装的删掉后拼装的暂存）也从结构上消除。
- **范围大小 32 MiB**：兼顾并发粒度与单段失败重传成本，且是 1 MiB 叶大小的整数倍。
- **≤ 32 MiB 文件下载到私有临时文件而不进 `RangeManifest`**：小段续传收益低，私有临时文件 + `ContentHasher` 内存核对开销最低。
- **清单记录叶哈希而不是范围 BLAKE3**：范围 BLAKE3 是传输时校验，磁盘复用需要按叶边界重算，直接复用叶哈希可以在内存里聚合出整文件 `content_hash` 而无需重读整文件数据。

## 风险评估和缓解措施

- **强杀或崩溃留下半截范围**：只有完整收完并通过范围 BLAKE3 的范围才写入清单；下轮仍会对清单内每项重读磁盘核对叶哈希，半截数据不会被误用。
- **多连接并发写同一暂存文件**：写位置用互斥锁保护 seek+write，范围之间区间互不重叠；清单文件写入用 `io_lock` 串行化并原子 rename。
- **失败轮次与本地账本不一致**：所有文件全部验证通过才统一 rename 进同步根目录，游标和 `base_entries` 在之后的事务里才推进。
- **坏磁盘缓存导致反复校验失败死循环**：清单项逐项对磁盘复核 + 整文件哈希不符即清除暂存与清单双重保护。
- **磁盘残留累积**：成功落盘即删除清单；未完成暂存保留到对应版本下载完成或后续版本替换（旧 hash 命名的暂存不会被新版本误用）。

## 外部审核意见

### 第一版实现审核（REJECTED）与结构性重构

第一版（独立分段文件 + `.digest` sidecar + 拼装复制）经 `review_code` 审核为 REJECTED，同时实测比基线慢 25–30%，因此整体重构为“共享预分配暂存文件 + 位置写 + `RangeManifest` 叶哈希清单”：

- R1（严重，sidecar 写到 `<tmp>.digest` 而只 rename `.part`，导致跨轮续传失效）：新结构取消独立 `.digest` sidecar，改用清单记录叶哈希；补充真正“代理断流 → 跨轮中断 → 只补缺失字节”的端到端测试 `range_download_resumes_only_missing_ranges_across_rounds_after_connection_drop`。
- R2（中高，部分文件已落盘但整体返回 Err 导致磁盘与本地账本不一致）：改为全部文件验证通过前不往同步根目录移动任何文件，只有全部成功才统一 rename。
- R3（中，服务端一次性打开全部 `File` 句柄滞留 FD）：服务端改为校验阶段只用 `fs::metadata`，发送循环内再逐个 `File::open`。
- R4（中，坏片段反复复用导致整文件哈希失败死循环）：清单每项重读磁盘算叶哈希核对 + 整文件哈希不符即删除暂存与清单。
- R5/R6（临时文件清理、出错帧流不复用）：任何连接错误本轮直接返回 `Err` 并由外层关闭重建 session；`dl-one-*` 小文件错误即清理。

### 重写后第二轮审核（第一轮复审 REJECTED，修复后提交续审）

重写版 `review_code`（SESSION `9c4d2af8-fa70-456e-839d-f162cdb2ec4c`）确认核心算法正确（叶对齐、双重校验、锁序、主会话无脏复用均无缺陷），但以以下 6 点给出 REJECTED，逐条处理如下：

- R1（高，helper 连接共用 `multi-dl-<pid>` 名字）：采纳。辅助连接 `client_id` 改为带原子递增序号的 `next_helper_client_id()`（`multi-dl-<pid>-<n>`），覆盖小文件并行、范围并行与旧版回退三处调用。
- R2（中，末尾 `?` 绕过清理、暂存目录无回收）：采纳。小文件临时件改为按 `(path, hash)` 确定的 `dl-one-<tag>-<hash>.part`，失败轮保留已验证小文件并在下轮经完整哈希核对后复用；步骤 4 `sync_all` 与步骤 5 落盘错误统一收集进错误列表而不提前 `?`；新增 `sweep_stale_download_staging` 清理 7 天未修改且不在本轮活跃集合内的 `dl-ranged-*`/`dl-one-*` 文件。
- R3（中，清单原子写未 fsync）：采纳。`write_atomic_inner` 改为 `File::create` + `write_all` + `sync_all` 再 `rename`。范围数据文件不在每次 insert 前单独 fsync：下轮 `read_range_leaves` 会重读磁盘算叶哈希兜底，未落盘数据只会导致重下该段而不会误用（审核明确接受此折中）。
- R4（中，服务端 `length == 0 && offset > 0` 语义含混）：采纳服务端显式拒绝 `offset != 0 && length == 0`（旧客户端 `0/0` 不受影响）。服务端对整文件 `content_hash` 回显不做全量哈希保持旧协议行为（避免下载时服务端全量读盘算哈希）。
- R5（低，当轮范围不再回读磁盘比对；双进程交错写）：不回读当轮字节属有意的性能取舍（重读整段正是第一版慢 25–30% 的根因）；崩溃恢复由下一轮 `read_range_leaves` 复核与整文件 `content_hash_from_leaves` 保证。`tasks` 来源于按路径去重的下载映射，无重复路径；`ClientEngine` 每个实例独占 `data_dir` 数据库。
- R6（低，部分失败爆炸半径过大）：采纳。移除 `failures.is_empty()` 对缺失范围下载的门控，helper 失败不影响其他连接把完成范围写入暂存与清单；通过 `main_ok` 标记只在主会话本身出错时不再往脏主会话发送请求；已验证的小文件临时件保留跨轮复用。
- 补充审核建议的回归测试 `multi_stream_range_download_resumes_after_single_connection_drop`：128 MiB（4 个 32 MiB 范围）4 流下载经代理只切断最先收到 16 MiB 的那一条连接、其余连接正常传完——第一轮 `Err`、清单恰好 3 项、同步根目录无半成品；第二轮自动重连只重传 `32 MiB` 缺失段，逐字节一致并清理暂存。该测试已通过。

### 外部审核续审结果：APPROVED

复审（`review_code` 携带 `SESSION_ID = 9c4d2af8-fa70-456e-839d-f162cdb2ec4c`）逐项核验确认 R1、R2、R3、R4、R6 已闭合，并明确认可 R5 不重读当轮字节的理由（当轮链路偏移校验 + 范围 BLAKE3 + `seek_lock` 位置写 + `sync_all` + 原子 rename 在密码学与顺序上闭合，重读只增磁盘读开销；掉电/崩溃由下一轮 `read_range_leaves` 复核兜底），最终裁定 **APPROVED**。

审核留下的 3 条非阻塞 LOW 建议与后续处理：

- 仅 helper 失败时外层仍会重建健康主会话（多一次握手）：安全无虞的性能折中，保持现有简单契约。
- rename 后可选 fsync 父目录：掉电后失败模式安全（重同步/重下，不会错信），本轮不增加目录 fsync 开销。
- 清扫逻辑补直接单元测试：已采纳，新增 `download_stage_tests` 下 3 项单元测试（暂存命名按路径与版本隔离、7 天龄期与 keep 集合清扫边界、清单原子写入与重载往返）。

## 验收结果

- 全量测试：`TMPDIR=/private/tmp cargo test --workspace --locked --all-targets` **93 passed / 0 failed**（提交前最终暂存树复核；另在工作树曾短暂出现并已移除的 7 个外部文件夹复制实验测试当时也全部通过）。
- 静态检查：`cargo clippy --workspace --all-targets -- -D warnings` 零警告通过。
- 真实二进制冒烟：`python3 scripts/smoke_server_e2e.py` 通过；`python3 scripts/test_package_server.py` 8 项全部通过。
- 下载吞吐：回环 256 MiB 单文件最低分位与基线 `c63d0cc` 一致（约 0.58–0.60s），中位数 0.67–0.68s 对比基线 0.61–0.65s 基本持平（差异在运行噪声内），彻底消除了第一版拼装复制导致的 25–30% 回退。
- 断点续传效果：端到端实测跨轮中断后第二轮只重传未完成字节（单流中断补 64/96 MiB、多流单连接断连补 32/128 MiB），落盘文件逐字节一致。
- 归档说明：本次改动与上一轮未提交的“服务端保留期清理”改动一同保留在工作树中，按用户提交触发规则未自动执行 `git commit` / `git push`。
