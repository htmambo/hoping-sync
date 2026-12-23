# hoping-sync 下一阶段演进方案（未实施）

状态：**规划方案，尚未实施**。当前分支已完成自研客户端/服务端高速同步主干、桌面接入、在线删除策略修改与 CI（x86_64 musl / Docker amd64 E2E）全绿；已完成范围与证据见 [归档实施记录](Archive/2026-12/CLIENT_SERVER_SYNC_PLAN.md)，协议现状见 [`../SERVER_PROTOCOL.md`](../SERVER_PROTOCOL.md)。

本方案针对主干遗留的真实短板（数据找回能力、磁盘膨胀、凭证与吊销安全、弱网/位移场景传输极限、多平台与断电可靠性、桌面体验一致性）给出分阶段实施顺序、具体改动点与验收标准。

## 优先级总览

| 阶段 | 主题 | 解决的核心痛点 | 预计涉及模块 |
| --- | --- | --- | --- |
| P1 | 历史版本异步归档与保留期垃圾回收（GC） | 覆盖无旧版备份；墓碑/日志/回收目录无限增长 | `crates/core`、`crates/server`、`client-engine` |
| P2 | 认证与凭证安全加固（mTLS、主动吊销、bundle 保护） | 明文 token 落盘、吊销不断开在线连接 | `crates/net`、`crates/server`、`client-engine`、桌面 |
| P3 | 传输进阶（FastCDC、大单文件跨流、小文件聚合压缩、批量 ingest 落盘） | 头插位移差分失效、单大文件跑不满多流、海量小文件往返开销 | `crates/proto`、`core`、`net`、`client-engine`、`server` |
| P4 | 可靠性故障矩阵与多平台/跨公网实机验收 | 断电一致性证明、ARM64/多架构发布与 Windows/公网基准缺失 | 测试代码、`scripts/`、`.github/workflows/` |
| P5 | 桌面体验与托盘一致性（过滤/删除策略 UI、托盘联动、Space 过滤更新） | 桌面管不全服务器任务、Space 过滤无法事后改 | `src/main.rs`、`src/remote_tasks.rs`、`ui/`、`server` |

---

## P1. 历史版本归档与保留期 GC

### 背景与目标

- 新引擎覆盖直接 `fs::rename` 替换，只有冲突副本和删除回收目录可找回，误覆盖没有历史副本。
- `tombstone_ttl_secs`（默认 30 天）已存在于 `spaces` 表和 `SpaceRecord`，但没有任何代码读取执行清理。墓碑、`changes`、`processed_ops`、服务端和客户端 `.hoping-sync-trash` 持续增长。

### 实施内容

1. **服务端覆盖历史归档（异步、不阻塞提交热路径）**：
   - 在 Space 短锁提交事务中，对被覆盖且内容变化的旧文件记录一条「待归档版本」任务（或事务内复制/硬链接到 `.hoping-sync-versions/.staging-<batch_id>/` 再异步转正）。为避免覆盖后外部 watcher 立即改动原文件导致归档错内容，推荐在 `apply_batch_fs` 覆盖 rename 之前先把旧目标**硬链接**（同文件系统，零拷贝）到内部暂存路径，rename 替换原路径后再由后台任务把硬链接整理到 `.hoping-sync-versions/<保留期分桶>/<路径>/<时间戳>-<rev>` 并计入版本索引表；跨设备不支持硬链接时退回先复制或锁内 rename 交换。
   - 内部目录沿用 `.hoping-sync-` 前缀，天然被协议扫描、本地与服务端 watcher 忽略。
2. **保留策略配置与后台清理任务**：
   - 扩展 `server.toml` 与 `spaces` 字段（沿用 `tombstone_ttl_secs`，新增如 `versions_max_age_secs`、`versions_max_bytes`、`trash_ttl_secs`），带保守默认值（例如历史版本与回收默认保留 30 天，可配置为 0 禁用归档但保留安全回收默认期）。
   - 服务端新增周期维护线程（如每小时一次，可在 `serve` 停机信号下立即退出）：分批小事务删除 `created_at` 超期且不在任何存活客户端窗口风险内的 `processed_ops`（注意：必须大于最大合理断网重放窗口，建议下限 7 天，不能按墓碑 TTL 盲删）；对超期墓碑执行压缩清理，但必须保证活跃客户端游标安全。
   - **游标安全前提**：清理墓碑和 `changes` 前必须先处理「慢客户端游标」问题——当前协议 `changes_since` 若删除了游标之后未读的事件，客户端会静默漏变更！因此清理 `changes` 或墓碑时，必须结合 `client_cursors` / 活跃客户端 `last_server_rev` 计算低水位 `safe_rev = min(在线或近 N 天活跃客户端游标)`；对离线超过保留窗口的客户端，在下次 `ClientBatch` 发现游标落后被裁剪区间时由现有 `need_snapshot = true`（快照重同步）兜底（需要在服务端增加 `min_available_rev` 判断：当 `batch.client_cursor < min_available_rev` 时回 `need_snapshot = true`）。
   - `.hoping-sync-trash` 与 `.hoping-sync-versions` 由维护任务按目录 mtime/索引表分批物理删除，删除前同样忽略符号链接并做路径边界检查。客户端本机 `.hoping-sync-trash` 由客户端引擎在同一保留策略下定期清理（客户端只清理自己本地回收目录内超过 TTL 的文件）。
3. **桌面可见性**：在服务器任务卡片或配置摘要中展示最近一次清理释放空间、历史版本保留天数（只读，初期改配置走服务端 TOML）。

### 验收标准

- 单元测试：覆盖写产生历史版本文件且内容哈希等于旧版；硬链接或复制回退路径正确；watcher 不把 `.hoping-sync-versions` 当用户文件扫描。
- 游标测试：构造客户端 A 活跃推进游标、客户端 B 长期离线超过 `tombstone_ttl_secs`；GC 运行后 A 走增量不漏事件，B 重连收到 `need_snapshot = true` 经快照完整收敛，两边最终文件树和 `content_hash` 一致。
- `processed_ops` 清理后超窗口重放的防护测试（过期重放明确回业务拒绝或快照对齐，不重复执行文件动作）。
- 磁盘占用测试：连续写入-删除循环跑过 2 个 GC 周期后，`changes`/墓碑行数与 trash 目录体积收敛到上限内。

---

## P2. 认证与凭证安全加固

### 实施内容

1. **吊销主动断开在线连接**：
   - 服务端 `ServerRuntime` 维护 `DashMap`（或 `Mutex<HashMap<client_id, Vec<Sender<()>>>>`）记录每个已认证 `client_id` 的活跃会话关闭通知句柄；连接建立鉴权通过后注册（`Drop` guard 自动注销）。
   - `client revoke --client-id` 目前由独立 CLI 进程执行，需让运行中的 `serve` 感知吊销：可以在 `server.sqlite3` 增加 `revocation_epoch` 或维护表，运行中的 `serve` 通过监听控制 socket / Unix socket 管理命令，或由每个会话在长轮询挂起期间周期性（如每 5 秒或随 `head_rev` 唤醒时）复核 `clients` 表的吊销标记。更简单稳妥的方案：每次长轮询被唤醒或挂起超时（上限 `wait_ms`）返回前查一次该令牌/客户端吊销状态，吊销后主动关闭所有挂起与活跃会话并退出会话循环。客户端收到关闭按正常重连重试，重连握手即被拒。
   - 验收要求：连接保持长轮询期间执行 `client revoke`，在线连接在数秒内被断开，后续重连持续返回 `AuthFailed`，无需重启 `serve`。
2. **可选 mTLS 客户端证书**：
   - 在现有 CA 体系上增加客户端证书签发（或独立客户端 CA），`client invite --mtls` 时生成一次性客户端私钥/证书包，服务端 rustls `WebPkiClientVerifier` 可选开启（配置 `require_client_cert = false` 默认兼容旧客户端，Space/全局可切强制）。
3. **桌面端令牌存储加固**：
   - 保持任务表和 `Status` 不含令牌的现状。提供「导入后保存到系统钥匙串（macOS Keychain / Windows Credential Manager / Linux Secret Service）」选项：通过 keyring 类依赖（先确认 Cargo 依赖引入与平台构建条件）保存 token，桌面 `server_tasks` 记录 `keyring_ref`，bundle 文件导入后可提示用户删除明文副本（删除前需确认所有引用该 bundle 的任务均已迁移到钥匙串）。
   - 无头 CLI 保留 `--bundle` 文件方式，并在文档强调 `0600` 与目录权限。

### 验收标准

- 不重启服务吊销在线客户端 → 旧连接数秒内失效且新握手失败。
- 钥匙串模式下 `tasks.sqlite3`、日志、前端 JSON 与临时目录均 grep/查询不到明文 `hs1_` token；删除原 bundle 文件后任务仍能正常同步（有集成测试覆盖）。

---

## P3. 传输进阶

### 实施内容

1. **批量 ingest 落盘（优先小改动）**：
   - 现状 `record_ingest_leaf` 每收一个 1 MiB 叶开一个 SQLite 写事务。在 `serve_tcp` 会话循环中，对连续到达的 `UploadChunk` 做有界攒批（例如最多 8 MiB 或最多 16 个叶、或距上一叶满 50ms 或收到 `FinishUploads` 时立即 flush），在同一个 SQLite 事务里批量 `INSERT ingest_chunks` 与合并 `ingest_ranges`，同时先完成文件 `write_at`。
   - 注意崩溃一致性：文件字节必须先于或随同 DB 事务成功落盘语义；若 DB 事务提交失败但文件字节已写盘，重连 `open_ingest` 以 `ingest_ranges` 为准重传未记录区间即可（区间表是唯一事实来源，多写文件字节无害，下次覆盖同 offset 并重新记录区间）。严禁 DB 已记区间但文件字节未写入的情况（保持先 `write_at` 再提交 DB 事务）。
2. **FastCDC 可变长内容定义分块（协议 1.1 可选能力）**：
   - 定义 `CAP_FASTCDC`（当前已预留位 `1<<2`）并在握手协商启用后才发送新分块描述。
   - 设计原则：**不改变 `content_hash` 的规范或让旧客户端可验证兼容**。推荐外层文件 `content_hash` 保持现有 1 MiB 叶规范用于最终校验与秒传；FastCDC 仅作为上传差分阶段的「分片复用索引」（新增 `chunk_index` 表以 `(size, content_hash)` 或文件内容哈希 + CDC 边界哈希存储可变长块哈希与长度），服务端在旧文件上找 CDC 锚点偏移计算字节级相同区间映射到稀疏暂存（而不是要求 1 MiB 固定 offset 对齐）。暂存写完后仍走现有 `ingest_ranges` 区间记录和最终 1 MiB 叶外层哈希校验，保证安全不变量不变。
   - 验收指标：20 MiB 文件在第 1 MiB 处插入 100 KiB 文本/数据后，重传网络字节显著低于固定偏移基线（目标 < 原文件 5%，测试断言 `< 2 MiB`）。
3. **单个大文件跨流并行分片**：
   - 现状按文件独占分组，单个 10 GB 文件只走一条连接。增加「单文件按剩余区间分片到 K 条连接」模式：每个分片只拉取自己的 `missing_ranges` 子区间（按 `start/end` 分段不重叠分配），只有持有分片 `end` 全部确认到位的协调者发起 `FinishUploads`。
   - 需要给服务端 ingest 会话加轻量并发写保护（`ingest_ranges` 按区间原子插入/合并、`record_ingest_leaf` 幂等允许重复区间忽略），并禁止两个连接同时触发重复 prefill（prefill 仍只在首次 `open_ingest` 原子完成）。下载同理支持对单个大文件按 offset 区间并发 Range 拉取（服务端 `DownloadFiles` 支持可选区间参数或新增 `DownloadRange` 消息，分配新 field tag）。
   - 验收指标：单一大文件（如 256 MiB）在限制单流带宽/增加 RTT（如 `tc netem delay 40ms`）环境下，`transfer_streams=4` 的吞吐明显接近单流 2–4 倍，且最终 BLAKE3 总哈希一致、断点续传只补未完成区间。
4. **小文件聚合与 zstd 压缩（`CAP_ZSTD_SMALL`）**：
   - 对 ≤ 256 KiB 的 Put 批次在上传前打包成内存 tar/zstd 流或自定义 framed 块流一次传输，服务端解包写入各 `transfer_id` 暂存并复用逐叶哈希校验。必须设置单包解压后最大尺寸和压缩炸弹上限，SHA/BLAKE3 校验通过后才进入 `state=1`。

### 验收标准

- 逐叶事务合并后慢盘（可用 SQLite `synchronous=NORMAL` 基准测试对比事务数）吞吐提升有基准记录；`FinishUploads` 前强制 flush 无丢块。
- FastCDC 位移测试、单大文件多流弱网测试、小文件聚合往返消息数对比测试均通过，所有路径仍经过独立 `content_hash` 最终校验。

---

## P4. 可靠性故障矩阵与多平台/跨公网实机验收

### 实施内容

1. **failpoint 崩溃/断电注入矩阵**：
   - 引入测试专用 failpoint（如 `fail` crate 或自研环境变量触发钩子，仅在测试构建开启），覆盖以下崩溃点：
     - 上传暂存写了一半、`FinishUploads` 前后；
     - `save_batch_journal` 已写但 `apply_batch_fs` 部分完成；
     - `apply_batch_fs` 完成但 `commit_planned` DB 事务未提交；
     - `commit_planned` 已提交但 `pending_ops` 与 ingest 清理未完成；
     - 服务端 watcher 写库中途被杀。
   - 每个故障点 kill -9 服务端进程（非优雅停机），重启后验证：启动恢复日志重放后文件内容 = `processed_ops` 记录、客户端重连最终收敛、无重复冲突副本、无丢失文件、客户端游标与实际一致。
2. **多架构与平台 CI / 实机**：
   - 扩展 `server-ci.yml` 增加 `aarch64-unknown-linux-musl` 交叉构建 job（配置 `CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER` 和 `CC_...`），用 QEMU 或 ARM64 runner 跑基本 `init`/`serve`/`status` 验证；验证 `package_server.py --musl-both` 产出双架构包。
   - Docker `buildx` 在发布工作流（打 tag 或手动触发 `workflow_dispatch`）做 `linux/amd64,linux/arm64` 构建并 `--push` 到镜像仓库（配 secrets，不在普通 push CI 推送）。ARM64 NAS（如常见 ARM 架构 NAS）实机验证 SMB 目录挂载与 inotify 监听。
   - Windows 客户端桌面实机：验证「纯服务器同步」不装 MSYS2 可运行、路径校验（盘符路径 `C:\...`、Windows 保留名、长路径、文件名规范化冲突）、托盘安全退出与服务器任务线程停止、删除到本机 `.hoping-sync-trash` 正常。若 Windows 无 NTFS 硬链接依赖（新引擎不用硬链接）应无障碍，发现平台 `file_stamp`（当前非 Unix 分支的 stamp 实现需确认哈希缓存正确性）或 mtime 精度差异后修复。
3. **跨公网 VPS 基准对比（旧 rsync 引擎 vs 服务器同步）**：
   - 使用 `tc netem` 或网络整形模拟典型场景（RTT 20ms / 80ms / 150ms，带宽 20/100/300 Mbps，丢包 0.5%/2%），数据集覆盖：10 万小文件（平均 10 KB）、混合 10 GB 目录、单大文件 5 GB、局部改 1% 大文件。
   - 对比冷启动首次同步、增量小改同步、空轮询开销、断网 60s 后续传字节数。记录 p50/p95 同步时延与 CPU 占用，形成可复现基准脚本（如 `scripts/bench_sync_modes.py`），用数据决定后续是否引入 QUIC（抗公网丢包队头阻塞）或长连接多路复用。

### 验收标准

- failpoint 矩阵全部场景通过且纳入 CI 一个独立 job（超时可放宽到 40 分钟）。
- aarch64 musl CI job 绿灯；多架构镜像在临时仓库实推成功（或文档给出签名发布流程）。
- 基准报告入库 `docs/`（附原始脚本与参数），明确写出服务器模式相对 rsync 模式在各网络条件下的实测优势与退化场景。

---

## P5. 桌面体验与托盘一致性

### 实施内容

1. **托盘菜单驱动服务器任务**：
   - 修改 `src/main.rs`：托盘 `"now"` 和 `"pause"` 在调用 `Tasks::all(action)` 的同时调用 `RemoteTasks` 对应方法（给 `RemoteTasks` 增加 `all(action)`：对所有 `initialized` 且启用的服务器任务触发一次立即同步或暂停自动循环）。
   - 托盘状态行（`counts()` 与 `tray_rows()`）合并统计服务器任务状态，或增加单独一行「服务器同步：N 个运行中」，避免托盘显示「已启用 0」但服务器任务在跑。补 `ui-smoke` 或 Rust 测试验证托盘 now/pause 同时作用于两类任务。
2. **服务器任务删除策略与 Space 过滤桌面编辑**：
   - 方案 A（推荐，轻量）：桌面通过客户端协议扩展一个受限管理请求（带权限区分：普通同步令牌只读策略，管理令牌或本地管理通道才能改策略），或引导用户在本机调用 `hoping-sync-server` 仅当桌面与服务器同机时。
   - 方案 B（简单实用）：在桌面服务器任务卡片提供「删除策略」下拉（跟随服务端 / protect / propagate）通过协议新消息 `UpdateSpacePolicy`（带管理员权限标志位）修改 `spaces.delete_propagation`，服务端鉴权后复用 `set-policy` 存储逻辑。Space 过滤同理提供「Space 过滤规则」编辑对话框，复用 `FilterRules` 编译校验（100 条上限等）。
   - **Space 过滤事后更新的同步语义**：`spaces.filter_json` 更新、`filter_version += 1`、推进一次 `FILTER_RESET` 事件并递增 `head_rev`。**已存在的被过滤文件保留不动**（不删除、不补墓碑）；新规则下取消过滤的文件在下轮快照/扫描中重新纳入参与同步；客户端收到 `filter_version` 不一致走现有 `need_snapshot` 重建过滤集合并对齐基线。需测试「新排除某目录后该目录在客户端已有文件不被误删、也不无限重复上报」的语义（客户端扫描按新过滤规则跳过，服务端裁决跳过被过滤路径的 ops，与 `entries` 已有活条目保持一致收敛规则）。
3. **Space 过滤更新 CLI 子命令**：
   - 补齐 `hoping-sync-server space set-filter --name <space> --filter-json '<json>'`（与 P5 第 2 点共用同一 store 方法），CLI 独立可用不依赖桌面。桌面设备名目前取 bundle `--device`，桌面端在任务表单里明确只读显示 bundle 的设备名避免误解。

### 验收标准

- 托盘「暂停全部」「立即同步全部已启用任务」对服务器任务与旧任务同时生效，状态行计数准确。
- `space set-filter` 与桌面过滤修改后 `filter_version` 递增、客户端自动快照对齐、已过滤已有文件不被误删或误回传、取消过滤后正确恢复同步。
- 桌面修改删除策略后其他客户端下一轮生效，无需重启服务。

---

## 实施顺序与里程碑建议

建议按 **P1（数据安全与磁盘可控）→ P2.1（吊销即时生效）→ P4.1（断电 failpoint）→ P5.1（托盘联动）与 P5.3（过滤 CLI）→ P3.1（ingest 攒批）→ P3.3 / P3.2（大单文件多流、FastCDC）→ P4.2/4.3（多平台与公网基准）→ P2.2/2.3（mTLS 与钥匙串）→ P5.2（桌面策略/过滤 UI）→ P3.4（小文件聚合压缩）** 的顺序推进：

1. 先把「误覆盖不可恢复、回收目录无限涨、吊销不断旧连接」这三个运维风险最高的点堵上。
2. 再用 failpoint 矩阵把崩溃一致性从「设计论证 + 常规重启测试」升级为可重复验证的故障矩阵。
3. 随后根据公网基准数据决定是否优先做 QUIC 或单大文件多流，避免为未测量的瓶颈提前引入复杂协议变更（FastCDC 与新分片协议都涉及协议面扩展，放在基准之后更稳）。

每个阶段独立开子分支或按 commit 粒度拆小 PR 合入 `feat/client-server-architecture` / `main`，每次合入前必须跑通 `cargo test --workspace --locked --all-targets`、双模式严格 clippy 与现有三个 CI job；凡涉及协议新消息/新 tag 或数据库 schema 变更，同步更新 [`../SERVER_PROTOCOL.md`](../SERVER_PROTOCOL.md) 并做旧版本客户端握手兼容验证（协议 `major` 保持 `1` 时只用新 tag 默认字段协商，不兼容语义变更才考虑升 `PROTOCOL_MINOR` 并通过 `capabilities` 位门控）。
