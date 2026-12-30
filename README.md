# 多端同步 · hoping-sync

独立的 Tauri 2 + Rust 文件同步工具，核心是一套自研内置同步引擎：图形界面提供「双向同步」模式（原「服务器同步」模式更名为「双向同步」），客户端直连 Linux 服务端 `hoping-sync-server`，无需安装或调用任何外部同步命令行工具。

引擎使用 TLS 1.3 加密、BLAKE3 内容寻址、区间断点续传、固定叶块差分与同内容秒传、多流并发、长轮询推送、客户端目录监听与服务端目录监听。服务端 Space 作为中心权威，按路径基线做三方裁决，所有设备共享同一份删除策略和过滤规则。

## 组件与命名

| 角色 | Cargo 包 / 二进制 | 位置与说明 |
| --- | --- | --- |
| 项目 / 仓库 | `hoping-sync` | 根工作区；桌面 Tauri `identifier` 为 `local.hoping.sync` |
| 客户端 | `hoping-sync-client` | 根 Cargo 包；默认 feature `gui` 构建 Tauri 桌面版；`--no-default-features` 构建无头 CLI（同名二进制）。桌面二进制带子命令时也会直接无头执行 |
| 服务端 | `hoping-sync-server` | `crates/server`；支持 `init`、`space add/list/set-policy`、`client invite/revoke`、`serve`、`status`、`protocol-version` |
| 客户端同步引擎 | `hoping-sync-client-engine` | `crates/client-engine`；桌面后台任务和无头 CLI 共用同一引擎 |
| 共享库 | `hoping-sync-proto` / `hoping-sync-core` / `hoping-sync-net` | `crates/proto`、`crates/core`、`crates/net`：协议帧与消息、BLAKE3 哈希/区间/合并/SQLite 存储、TLS 与帧流 |

说明：
- 界面中的模式统一称为「双向同步」。代码内部的任务表 `server_tasks`、Rust 结构 `RemoteTasks` 和命令 `save_server_task` 等保留原名，以兼容已有数据库。
- 协议版本当前为 `1.2`（与 Cargo 包版本 `0.7.0` 独立演进）。协议契约、消息状态机、冲突裁决与已知边界见 [服务端同步协议](docs/SERVER_PROTOCOL.md)。
- 桌面端 `server_tasks` 与 `sync_log` 表共用应用数据目录下的 `tasks.sqlite3`（WAL，`busy_timeout=5000`）；每个任务的本机索引位于 `<应用数据目录>/server_tasks/<任务ID>/client_index.sqlite3`，窗口状态位于同目录 `window.json`。从旧版升级时数据库中遗留的旧任务表不再被读写，也不会自动删除其中的数据。
- 客户端注册文件（`client invite --out` 生成的 `.json`）包含服务器地址、Space 名、设备名、CA PEM 和**明文 `auth_token`**，请按私钥文件保管（权限 `0600`）。已保存任务引用该路径，移动或删除文件会导致任务无法连接；令牌本身不写入 `tasks.sqlite3`，也不传给前端状态 JSON。

## 桌面端快速上手

1. 在 Linux 服务端（NAS、VPS 或其他 Linux 主机）初始化数据目录、创建 Space 并为每台设备签发注册文件：

   ```sh
   sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server init --listen 0.0.0.0:8443
   sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space add \
     --name docs --root /srv/sync/docs
   # 默认是保护删除（protect）；如需把删除传播到其他端：
   # sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space add --name docs --root /srv/sync/docs --delete-propagation
   sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server client invite \
     --space docs --device office-pc --server-addr 203.0.113.10:8443 --out /tmp/office-pc.json
   ```

   同一服务器有多个可达 IP（如内网、公网、Tailscale）时，可加 `--server-addrs ip1:8443,ip2:8443` 写入候选地址；客户端按可达性自动切换，断线重连也会重读 bundle 中的地址变更。同一服务器换 IP 复用原有同步进度与待上传队列。

   完整安装、systemd、Docker / Compose、Tailscale 直连与备份说明见 [服务端部署指南](docs/SERVER_DEPLOY.md)。

2. 把 `office-pc.json` 安全拷贝到客户端电脑并放在固定位置（建议不要留在 `/tmp`）。打开桌面应用默认显示**任务列表**（不常驻表单）：点击右上角「新建任务」展开表单，填写任务名称、选择注册文件和本机同步目录。设备名使用注册文件签发时的 `--device`，不可在桌面单独修改；选择注册文件后会显示服务器、Space 和登记设备名。
3. 点击「保存任务」后表单自动收起并回到任务列表（保存失败时表单保持展开并提示原因）；中途不想创建可点「取消」收起并清空表单。随后在任务卡片点击「预览差异」。预览严格只读（只拉服务端快照并扫描本机目录，不上传、不下载、不建暂存），列出「上传 / 下载 / 冲突保留两份 / 内容一致」数量与最多 200 条样本明细。
4. 核对无误后点击「确认并开启自动同步」（或手动任务的「确认并同步」）。首次同步成功后任务标记为已初始化；之后可暂停、启动自动同步、立即同步一次、移除任务，或点击「修改配置」展开预填表单编辑（保存修改或取消后收起）。
5. 首次同步成功后若更换了本机目录，`initialized` 会重置，需要重新预览确认。移除任务只删除本机任务记录与该任务的索引目录，**不删除两端任何文件**。多台电脑接入同一 Space 时，请各自在本机创建任务并使用各自的目录与索引，不要复制别人的索引数据库。

## 删除策略、冲突与最近记录

### 删除策略（统一保存在服务端 Space）

运行中修改立即生效，无需重启服务端，也不移动现有文件、不改变游标和基线：

```sh
# protect（默认）：保护删除。客户端误删本地未改动文件会被服务端拒绝并从服务端拉回
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy protect

# propagate：传播删除。客户端删除未改动文件时移入服务端 .hoping-sync-trash/<批次>/<路径>，其他客户端的本地未改动副本移入各自本机 .hoping-sync-trash/
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy propagate
```

- **修改优先于删除**：另一端在删除前修改过该文件时，文件会被保留并恢复给删除方。
- **外部直删边界**：`delete_propagation` 裁决的是客户端通过协议上报的删除。管理员直接在服务端 Space 根目录外部删除文件（例如通过 SMB 删除）会被服务端 watcher 视为中心权威变更并广播删除事件；客户端拉取时仍会把本地未改动副本先移入本机 `.hoping-sync-trash/`。
- **冲突保留两份**：双方同时修改同一文件且内容不同时，服务端原路径保留服务端版本，本机版本另存为 `<原名>（冲突-<设备名>-<哈希前10位>）<扩展名>`，两端最终都会保留这两份，需人工合并清理。

### 最近文件记录与同步日志

- 任务卡片摘要行下方是**表格化最近记录**（表头固定，5 列依次为：文件路径、时间、来源、大小、操作；最新版本号见上方摘要行。主体区域外侧上下左右内边距统一为 `14px`，与标题栏纵向留白一致）：
  - **持久化与分页加载**：本机 `server_tasks.recent_files` 最多持久化最新 **100 条**事件（重启保留，空闲轮不清空）。卡片表格默认先加载前 **20 条**，向下滚动接近底部时每次再加载 **20 条**，直到加载完全部已保存记录；表格更新轮询会保留用户已展开的条数与滚动位置。
  - **列对齐、调宽与横向滚动**：时间、来源、大小、操作四列固定显示在右侧、不随横向滚动移动，大小列右对齐；只有「文件路径」列支持左右滚动，长路径或长文件名**不做省略截断**，滚动时表头文字同步平移。可拖动右侧各列表头左边缘的分隔线（或「操作」列表头右边缘）手动调整列宽，文件路径列自动伸缩吸收剩余宽度；宽度自动保存在本机（各任务卡片共享），双击分隔线恢复该列默认宽度，拖动范围为各列最小/最大宽度内且至少为文件路径列保留 96px。旧版遗留记录缺少的字段以 `—` 占位，来源列超长时省略显示、悬浮可见全名。
  - 操作列内容：`上传 ↑`、`下载 ↓`（含保护删除策略下被拉回的本地误删文件）、`删除 ↑`（本机删除已同步到服务端）、`删除 ↓`（远端删除已在本机生效）。最新版本号在上方摘要行展示（不单独设版本列）；来源列本机上传/删除显示本机设备名，其余为 `其他设备`、`服务端`、`服务端外部写入`、`服务端恢复`、`冲突副本`、`服务端快照` 等。
- **版本号显示**：窗口左上角功能描述「自研内置引擎 · 跨设备文件同步」后面实时拼接当前客户端版本号（如 `· v0.7.0`），数值由后端 `app_version` 命令从 `CARGO_PKG_VERSION` 读取，与构建包版本保持一致。
- 卡片摘要格式为 `上传 X · 下载 Y · 删除 Z · 冲突 W · 实际上传 … · 下载字节 … · 版本 …`。其中「删除」统计本轮实际落地的同步删除数（本机删除提交 + 远端删除在本机生效），不包含 `protect` 策略下被拒绝并恢复的删除。
- 右上角「同步日志」保存最近 200 条记录（存于本机 `tasks.sqlite3` 的 `sync_log` 表，超出自动清理最早记录）：
  - 只写有实际动作的轮次（上传、下载、删除、冲突或传输字节非零），纯删除轮也会写入，连续空闲轮不刷屏；
  - 成功日志标签为 `双向同步 · <任务名>`，内容包含上述统计和删除/冲突明细路径（每轮最多收集 50 条事件消息，单条日志按 UTF-8 边界截断到 1024 字节）；
  - 失败时记录错误信息，同一任务同一错误连续重复只记一次。

### 过滤规则

- 同步过滤在服务端 Space 上统一配置，客户端在握手与批次响应中自动跟随 Space 的 `filter_version` 和规则。
- 字段为 `dot_files`（默认 true）、`dot_dirs`（默认 true）、`system`（默认 false）、`temporary`（默认 false）、`empty`（默认 false，true 表示跳过零字节文件）和 `exclude`（按名称匹配数组，最多 100 条）。以 `.hoping-sync-` 开头的内部项始终排除。
- 目前只能在 `space add --filter-json '...'` 时指定，尚无事后修改过滤的 CLI 子命令或桌面编辑对话框（见 [下一阶段演进方案](docs/Task/SYNC_NEXT_PHASE_PLAN.md)）。

## 性能机制

- **BLAKE3 分叶哈希**：固定 1 MiB 叶块，流式计算；本机扫描缓存按 `{ino}:{size}:{mtime_ns}` 复用摘要。
- **区间断点续传**：上传暂存为 `.hoping-sync-stage-srv/<transfer_id>.part` 稀疏文件；重连后 `PrepareUploads` 只返回缺失区间。`transfer_id` 由 `(space_key, path, content_hash)` 确定，跨重启可命中同一上传会话。
- **块级差分与秒传**：已有文件基线、大小 ≥ 4 MiB 且叶清单不超过 1.5 MiB 时，客户端上传附带叶哈希，服务端从本地旧文件或同 Space 相同 `(size, content_hash)` 活文件复制未变叶，只传输变化叶区间；整文件秒传网络传输为 0 字节。摘要显示「本地复用省传 N 字节」。
- **多文件多流并发**：默认 4 条独立 TLS 连接（范围 1–8），小文件上传按大小 LPT 均衡分组，下载由共享队列动态分配；协商并行上传后，单个大文件也可把互斥区间分配到多条连接，并由主连接统一校验和提交。辅助连接仅在帧边界干净且会话一致时复用。
- **低延迟触发**：本机 `notify` 监听约 120ms 静默去抖；独立空长轮询即时唤醒远端提交；服务端对每个 Space 运行外部目录 watcher（120ms 去抖、最多积压 1s、启动及空闲时每 5 分钟全量核对）。失败路径单独退避，不阻塞其他到期路径。
- **小文件弱网批量/流水线/抗断流与下载限速**：小文件按每批最多 32 个文件或 8 MiB 合并为一次 `DownloadFiles` 请求；协商压缩下载后，单包原始载荷 ≤2 MiB 且单文件 ≤256 KiB 时使用 zstd level 1 聚合包，无压缩收益则回退原始载荷。请求进入共享批次队列由各下载流动态领取，同一条连接流水线预发多批（最多 8 批且常规在途 ≤16 MiB，至少 2 批）以消除批间 RTT 空窗；已校验文件交给独立刷盘线程，全部完成后统一放置并逐文件 `sync_all`。单条流失败只废弃该流并在轮内独立重连、把未完成与已预发未读项归还队列（单文件最多重试 3 次，已完成项不重下），主会话流出错后替换为干净新连接；支持全局共享下载限速（桌面任务可配 Mbps、0 不限，无头 `sync-once`/`run` 用 `--download-limit-kbps`），避免打满中转瓶颈队列。桌面卡片在一轮进行中实时显示当前阶段、已处理项数/字节量（含跨轮复用的已验证暂存）以及传输阶段的实时速度与预计剩余时间（最近 4 秒滑动窗口测速，不足 0.5s 先显示「测速中」）；进度事件只在后端内存更新（按阶段变化或 300ms 限频），不逐次写 SQLite，前端在卡片结构未变时原位更新文本、不打断最近记录滚动。仅真正空闲长轮询时才显示「长轮询实时推送」。
- **大跨度增量与范围下载**：协议 1.2 客户端连续拉到首页目标版本，合并同一路径后只下载最终内容。旧客户端逐页应用，如页内路径已被后续版本覆盖，服务端要求快照；使用旧版 `sync-once` 遇到此情况时，请改用 `run` 或升级客户端。大文件缺失范围由多流动态领取，每连接最多预发 4 批、256 MiB，断流后重连补缺。
- **增量调度与下载复用**：常驻循环在仍有可执行积压时直接续批，长轮询响应在游标一致且无本机提交时复用；本地索引缓存配合监听路径增量扫描，每 60 秒或监听失效时全量核对，手动同步仍完整扫描。下载优先复用同内容本地文件；协商目标叶清单后，可用同路径旧版本填充未变块，只下载缺失区间。旧 JSON 续传清单仍可读取，新增增量日志与周期检查点降低大文件续传记录成本。
- **服务端 watcher 自反馈修复与超时错开**：服务端 watcher 忽略 `Access`（打开/读取关闭）事件，不再因自身哈希读取产生 `IN_OPEN` 循环；上传核验服务端预算 120s、客户端等待响应超时 180s 错开，超时后未启动的排队核验任务会被取消，协议/校验异常按 5s 限频写服务端日志。

## 当前边界与数据安全注意事项

- **覆盖文件不保留历史版本**：覆盖直接原子替换，不生成 `.hoping-sync-versions/`。可找回的只有「冲突保留两份」的冲突副本和 `.hoping-sync-trash/` 删除回收文件。历史版本归档已列入 [下一阶段演进方案](docs/Task/SYNC_NEXT_PHASE_PLAN.md) P1，在落地前**重要数据请另做独立备份**（如 NAS/VPS 快照或定期异地备份）。
- **空间回收**：服务端每小时分批清理 30 天前的连续历史日志、过期幂等记录、低于保留下界的墓碑和孤立块缓存；回收目录按批次时间过期（默认 30 天，`tombstone_ttl_secs=0` 停用回收目录清理）。客户端回收目录仍需自行管理。
- **令牌与吊销边界**：bundle 文件含明文令牌；`client revoke --client-id <id>` 只拒绝新连接握手，已建立的持久连接不会立即被踢下线（重连后失效；需立即全部断开可在吊销后重启 `serve`）。
- **路径与文件类型**：同步目录要求普通真实目录和文件，拒绝符号链接、`..`、`.hoping-sync-` 内部前缀、Windows 保留名以及大小写/NFC 冲突。不支持目录连接或硬链接归档。
- **平台验证现状**：桌面端在 Linux 和 macOS 上验证过，内置引擎有 Linux CI、macOS 本机测试、x86_64 musl 静态构建与 Docker amd64 E2E 覆盖；Windows 客户端桌面实机与 ARM64 Linux 实机尚未验证。

## 托盘、窗口与无头运行

- 关闭主窗口只是隐藏到系统托盘，任务继续在后台运行。
- 托盘菜单：
  - 「立即同步全部已启用双向任务」：对所有已完成首次初始化、当前未运行的任务启动同步（自动任务启动自动循环，手动任务执行一次）；
  - 「暂停全部双向任务」：停止所有正在运行或处于启用状态的双向任务；
  - 「打开多端同步」：显示并聚焦主窗口；托盘顶部状态行显示「已启用 N · 处理中 M」，下方最多列出 5 条活动任务状态；
  - 「安全退出」：向全部双向任务发送停止信号并等待工作线程退出、保存窗口位置尺寸后退出。**退出不会把任务的启用状态改写成暂停**——退出前处于启用自动同步状态的任务，下次启动应用时会直接自动拉起并进入「自动同步中」；退出前被用户主动暂停或处于手动模式的任务保持原状态。
- 配色支持跟随系统、亮色、暗色，保存在本机 `localStorage`；窗口位置和大小保存在应用数据目录的 `window.json`。
- 无头客户端与服务端共用同一内置引擎，适合 Linux 服务器或无桌面环境（桌面二进制带以下子命令时同样直接无头执行）：

  ```sh
  hoping-sync-client init --data-dir /tmp/hs-client
  hoping-sync-client status --data-dir /tmp/hs-client --json
  hoping-sync-client sync-once --bundle /tmp/hs-pc-a.json --local-root /绝对/本机目录 --data-dir /tmp/hs-client-a
  hoping-sync-client run --bundle /tmp/hs-pc-a.json --local-root /绝对/本机目录 --data-dir /tmp/hs-client-a --poll-ms 2000
  ```

## 构建、打包与验证

客户端与服务端均不依赖外部同步命令行工具；桌面 GUI 构建需要各平台的 WebView/窗口系统开发库，无头客户端和服务端不需要图形库。详细构建与系统要求见 [环境需求](docs/ENVIRONMENT.md)。

```sh
# 只读环境自检（可加 --server HOST:PORT 测试服务端 TCP 端口连通）
python3 scripts/check_environment.py
python3 scripts/check_environment.py --server 203.0.113.10:8443

# 桌面 GUI 打包（客户端通过 sync-server 同步）
./scripts/package.sh --dry-run
./scripts/package.sh

# 服务端独立打包与安装测试
python3 scripts/package_server.py --dry-run
python3 scripts/package_server.py
python3 scripts/test_package_server.py

# 全工作区测试与严格 clippy（与 CI 一致加 --all-targets）
cargo test --workspace --locked --all-targets
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
cargo clippy -p hoping-sync-client --no-default-features --locked --all-targets -- -D warnings

# 桌面构建与自动 UI 冒烟（自动操作临时目录、真实 TLS 服务端、含删除记录验证，跑完自动退出）
cargo build --locked
cargo run --locked --features ui-smoke

# 无头构建与真实二进制 E2E
cargo build --locked -p hoping-sync-client --no-default-features --bin hoping-sync-client
cargo build --locked -p hoping-sync-server --bin hoping-sync-server
python3 scripts/smoke_server_e2e.py \
  --server-bin target/debug/hoping-sync-server \
  --client-bin target/debug/hoping-sync-client
```

`scripts/package.py` 支持 Debian/Ubuntu 系 `.deb`、Arch 系 `.pkg.tar.zst`、Fedora/RHEL 系 `.rpm`、AppImage、macOS `.dmg`/`.app` 和 Windows NSIS/MSI（`--format` 指定）。Linux 安装包中的可执行文件名与 pacman 包名为 `hoping-sync-client`，菜单名由 `scripts/hoping-sync.desktop` 提供为「多端同步」。

`.github/workflows/server-ci.yml` 在推送 `main`/`feat/**`、向 `main` 提 PR 或手动触发时运行（纯文档改动跳过），包含三个 job：
- `rust-tests`：全工作区测试、双模式严格 Clippy、环境检查脚本与本地自检、桌面打包 dry-run、服务端打包测试、真实二进制 E2E。
- `musl-release`：静态 x86_64 musl 服务端编译（检查无 `INTERP`）、打包、沙箱安装与 Artifact 上传（保留 7 天）。
- `docker-e2e`：Docker musl 镜像构建、静态 ELF 校验与容器端到端测试（端口映射、bind mount 外部写入推送、`docker stop` 优雅退出码 0、重启卷持久化）。
