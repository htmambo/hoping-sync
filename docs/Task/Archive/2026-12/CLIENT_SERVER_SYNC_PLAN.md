# 自研客户端/服务端高速同步与桌面接入（实施记录）

状态：已完成当前阶段并合入分支 `feat/client-server-architecture`（包版本 `0.4.1`，协议版本 `1.0`）。本文归档自研同步方案的目标、架构决策、实际验证结果与遗留边界；未完成的下一阶段增强单独见 [`../../SYNC_NEXT_PHASE_PLAN.md`](../../SYNC_NEXT_PHASE_PLAN.md)。

## 目标与范围

- 解决旧 rsync / SSH / NAS Agent 方案在同步速度、小文件事务开销、跨公网（VPS）适用性、NAS 目录外部直写同步和跨端配置一致性上的短板。
- 形态从「单桌面客户端 + SSH 远程脚本/Agent」演进为清晰的组件命名：
  - 仓库/项目：`hoping-sync`；桌面 Tauri `identifier` 保持 `local.hoping.sync` 不变。
  - 客户端：`hoping-sync-client`（默认 `gui` feature 为 Tauri 桌面版；`--no-default-features` 为不链接 WebKit/Tauri 的同名无头 CLI）。
  - 服务端：`hoping-sync-server`（`crates/server`，纯 Rust 单文件守护进程，不依赖 Tauri/GTK/WebKit/rsync/SSH）。
  - 共享 crate：`hoping-sync-proto`、`hoping-sync-core`、`hoping-sync-net`、`hoping-sync-client-engine`；旧 `hoping-sync-agent`（`agent/`）继续只服务旧 NAS 双向模式。
- 服务端既能部署在 NAS，也能部署在 VPS / 公网 Linux 服务器（无公网 IP 的 NAS 可配合 Tailscale / ZeroTier）。

## 架构与关键决策

1. **中心权威 + 路径级三方合并**：服务端 Space 保存 `entries`、`changes`、`head_rev`、`spaces`（含 `delete_propagation` 与 `filter_version`）。客户端本地 `base_entries` 记录共同祖先，按 `base_kind/size/hash` 与服务端当前状态三方裁决（Put 同内容 `AlreadyConverged`、服务端未变 `Apply`、双改不同 `SaveAsConflict` 保留两份；Remove 按 `protect`/`propagate` 拒绝拉回或移入回收目录）。冲突权威在服务端，多客户端策略一致。
2. **传输与加密**：当前线上采用 TLS 1.3（`rustls` + `ring`）over TCP（默认 8443）。服务端私有 CA，客户端钉住 bundle 的 `ca_pem` 和固定 SNI `hoping-sync-server`；令牌 `hs1_...` 在加密通道内提交，库里只存 BLAKE3 哈希。预留 QUIC / mTLS / 压缩等 `CAP_*` 位，但当前 `capabilities` 固定为 `0`，未夸大启用。
3. **BLAKE3 1 MiB 固定叶哈希与流式哈希**：`content_hash` 为域分隔前缀 + 叶数 + 叶哈希列表的外层 BLAKE3；内存占用约 1 MiB，配合写入过程同步计算，不做整文件二次回读。客户端扫描缓存按 `ino:size:mtime_ns` 复用摘要。
4. **区间精确断点续传**：暂存 `.hoping-sync-stage-srv/<transfer_id>.part` 稀疏文件，按 1 MiB 叶记录 `ingest_chunks` 与合并区间 `ingest_ranges`（每叶一个 SQLite 事务，WAL 模式；建会话元数据 `open_ingest_batch` 单事务批量化）。`transfer_id = "tr-" + hex(BLAKE3(space_key || 0x00 || path || content_hash))`，跨进程重启命中同一未消费会话只补缺失区间。
5. **服务端块差分与秒传（零哈希信任）**：≥4 MiB 文件客户端附带叶哈希列表，服务端比较 `file_blocks` 缓存找出同偏移未变叶，或按 `(size, content_hash)` 找其他路径的相同活文件秒传。所有预填/秒传字节都由服务端从同一打开的基准句柄读实际字节、内存逐叶验 BLAKE3 相等后才写暂存和入库（`verified_copy_leaves`），不盲信客户端或缓存哈希写库；预填仅限 `received_bytes == 0` 的全新会话。
6. **多流并发（按文件独占分组）**：`transfer_streams` 默认 4（钳制 1–8），按剩余字节/文件大小 LPT 分组到多条独立 TLS 连接上传/下载。每个 `transfer_id` 只归一个连接负责 `FinishUploads`，避免跨连接完成竞态。辅助上传组各自先 `PrepareUploads` 再传块。
7. **低延迟事件链**：客户端本地 `notify`（约 120ms 静默去抖）唤醒 + 正常轮（`wait_ms=0`）与独立空长轮询（默认桌面 2000ms，上限钳制 25s）分离；空长轮询收到远端完整响应帧后保留连接但丢弃帧体、立刻以不变游标发起正式轮重拉，避免半帧破坏帧边界；本地唤醒/超时/停止则丢弃当前 TLS 连接。服务端 `commit_signal` 长轮询订阅先于检查、挂起时同时监听客户端读端；服务端每 Space 外部目录 watcher 做 120ms 去抖/1s 最大积压、启动全量核对、溢出整根重扫、基于预期 `(ino,size,mtime_ns)`/`Absent`（TTL 30s）的自写抑制与短锁内二次 `stat` 复核，根 `dev:ino` 变更时跳过不误删。
8. **幂等与崩溃恢复顺序**：客户端 `outbox` 按「用户意图」分配 UUID `op_id`（同意图保留，ack 后新意图换新 UUID）。服务端 `handle_client_batch` 先查 `processed_ops` 过滤已处理 `op_id`，再做 plan、写 `pending_ops`（kind=`client_batch` JSON 恢复日志）和 `apply_batch_fs`，杜绝「重放覆盖物理文件但 DB 命中旧缓存」错位。Space 短锁只包住元数据裁决、原子 rename 与 DB 提交，网络传输不持有跨连接锁。
9. **桌面共存与可逆迁移**：新表 `server_tasks`、`server_migrations` 与旧 `tasks`、`sync_log` 同库 `tasks.sqlite3`（WAL + busy_timeout），本机索引独立 `server_tasks/<id>/client_index.sqlite3`，后台独立 OS 线程跑 multi_thread Tokio（2 worker）。注册文件 `auth_token` 只在磁盘 bundle 里，不入库、不进前端 `Status`。首次必须只读预览（仅 `GetSnapshot` + 本地扫描）。迁移单事务暂停旧任务且保留 `baseline`，回退停止高速线程、删高速任务并恢复旧任务为暂停态。删除策略支持 `space set-policy` 在线热修改。
10. **独立打包与 CI**：`scripts/package_server.py` 生成确定性 tar.gz（gzip mtime=0、USTAR）与 `.sha256`，含 `install.sh`（兼容 bash 3.2，支持 `--dry-run`/`--no-systemd`/`--no-init`/`--uninstall`）、systemd 模板和配置示例。服务端与客户端接入 `SIGINT`/`SIGTERM` 优雅停机。

## 假设、风险与实施中修正的关键 bug

- **假设**：Space 目录位于支持原子 rename 与 inotify 的 Linux 本地文件系统；同一 Space 内部路径组件在各客户端平台合法（新引擎统一执行严格跨平台路径校验与逐组件 `symlink_metadata` 拒绝符号链接，不依赖 `openat2`）。
- **实施中发现并修复的问题**：
  1. 旧代码（`main` 分支既有）`split` 参数处理的前缀 bug 导致 CI 旧测试失败，已定位修正生产代码与测试夹具（不在本次文档展开细节，见提交历史）。
  2. 多流并发下载创建父目录时多个线程同时 `create_dir` 触发 `AlreadyExists` 竞态，已改为复查确为非符号链接目录后继续。
  3. 早期 `op_id` 幂等检查放在 FS 副作用之后，重试已处理 `REMOVE`/`PUT` 可能先改动物理文件再命中缓存返回旧结果；已重构为「先过滤 `processed_ops` 再做 plan/日志/FS」，并让 `recover_pending_batches` 重放同样先过滤。
  4. Rust 1.100 clippy 新增 `chunks_exact_to_as_chunks` lint，使用兼容写法修复双模式严格 clippy。
  5. Docker CI 中 Alpine 静态 PIE 的 `file` 描述与旧非 PIE 不同、容器 root `0600` CA 权限导致宿主测试读取失败、watcher 重装测试与容器重启检查稳定性问题，均已修正（见提交历史与 CI 运行记录）。

## 步骤、验收与已验证证据

验收环境：macOS Intel 开发机本地验证 + GitHub Actions `ubuntu-24.04`（x86_64）CI 验证。

- **GitHub Actions 全绿证据**：运行 `51261193609`（对应提交 `e7786df`）与最新文档/脚本对齐提交 `b9b3824` 触发的运行 `51266478149` 均为三个 job 全部 `success`：
  <https://github.com/htmambo/hoping-sync/actions/runs/51266478149>
  - `rust-tests`：Linux 全工作区 `cargo test --workspace --locked --all-targets`（含 Linux 专属 Agent/inotify/rsync 测试）、Rust 1.100.1 两种 feature 模式严格 clippy `-D warnings`、桌面 `package.py --dry-run`、`test_package_server.py`、真实二进制主机 E2E `smoke_server_e2e.py`。
  - `musl-release`：`x86_64-unknown-linux-musl` 静态编译、`readelf` 无 `INTERP` 校验、打包与 `--verify`、沙箱 `install.sh --no-systemd` 安装并运行 `status --json`、上传 7 天 Artifact `hoping-sync-server-x86_64-musl`。
  - `docker-e2e`：原生 amd64 `buildx --load` 构建 `packaging/server/Dockerfile` musl 镜像、容器内二进制静态 ELF 检查、`smoke_server_container.py` 通过（映射端口同步、bind mount 外部直写触发 watcher 推送在线客户端、`docker stop` SIGTERM 退出码 `0`、容器重启 `/data` 卷 CA/数据库保持）。
- **本机/冒烟实测的功能与性能表现**：
  - 真实 TLS 双客户端：并发上传/下载、SHA/BLAKE3 一致性、冲突副本两端保留与收敛、保护删除恢复、传播删除进回收目录。
  - 20 MiB 文件只改 2 个叶块时，配合 `block_hashes` 差分只需网络传输变化的约 2 MiB；同内容换路径/跨客户端秒传网络传输为 0 字节，摘要显示「本地复用省传」。
  - 外部 SMB/宿主机直写服务端目录到在线客户端收到变更的端到端推送在局域网测试约 156–169 ms 量级（受网络与文件大小影响，非承诺 SLA）。
  - 桌面 `ui-smoke` 覆盖服务器同步模式真实 TLS 服务端流程；注册文件令牌不写入 `server_tasks` 或状态 JSON 有单测。
- **脚本测试**：`test_package_server.py`（确定性归档、篡改拒绝、dry-run 零副作用、沙箱安装升级保留 CA、systemd 渲染、真实进程 SIGTERM 退出码 0）与 `test_check_environment.py` 本地全部通过。

## 遗留未实现项（移交后续方案）

1. 新引擎覆盖不写 `.hoping-sync-versions`；无墓碑/`changes`/`processed_ops`/`.hoping-sync-trash` 自动 GC（`tombstone_ttl_secs` 仅预留）。
2. 安全：bundle 明文令牌（0600 保管）、非 mTLS、吊销不主动断开已建立持久连接。
3. 传输：固定 1 MiB 偏移差分（怕文件头插入位移）、单大文件单流顺序传输、小文件内容无聚合压缩、无 QUIC。
4. 工程与桌面体验：failpoint 断电故障矩阵缺失；aarch64 musl / `--musl-both` / `buildx --push` / ARM64 实机与 Windows 桌面实机未验证；Space 过滤无事后修改 CLI/桌面 UI；托盘「立即运行全部/暂停全部」不驱动服务器任务；`record_ingest_leaf` 逐叶单事务在慢盘高并发下可进一步合并批处理。

以上各项的具体改进步骤与验收标准见 [`../../SYNC_NEXT_PHASE_PLAN.md`](../../SYNC_NEXT_PHASE_PLAN.md)。

## 评审记录

- 本阶段实施会话中未使用 coding-bridge 的 `review_plan` / `review_code` 工具做外部模型评审；采用逐文件代码核对、单元/集成测试、真实二进制与容器 E2E、`actionlint` 工作流静态检查，以及 GitHub Actions 多轮实际运行反馈（失败日志定位 → 修复 → 重跑至全绿）作为评审验证手段。
- 2026-12-23 文档核对时，直接以源码（`crates/server/src/engine.rs`、`crates/core/src/store.rs`、`crates/client-engine/src/lib.rs`、`src/main.rs`、`src/remote_tasks.rs` 等）逐项复核了协议文档中早期写错的落盘频率、`transfer_id` 公式、退避 jitter、长轮询取消语义、托盘按钮作用范围和 GC 状态，确保文档与代码一致。
