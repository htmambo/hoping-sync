# 多端同步 · hoping-sync

独立的 Tauri 2 + Rust 应用，不是飞牛官方客户端。前三个模式只补传新增文件；「双向同步」使用独立的任务和内容比较逻辑，支持本机目录之间或本机与可信 NAS 之间同步。

此外还有自研客户端/服务端架构的「服务器同步」模式：由 `hoping-sync-client` 直连 `hoping-sync-server`（NAS、VPS 或其他 Linux 服务器），使用 TLS 1.3 加密、BLAKE3 内容寻址、断点续传、块级差分与秒传、多流并发、长轮询推送和服务端目录监听。客户端不需要 rsync、OpenSSH 或 MSYS2，服务端也不依赖 SSH、rsync、Tauri 或 WebKit。

## 组件与命名

| 角色 | Cargo 包 / 二进制 | 位置与说明 |
| --- | --- | --- |
| 项目 / 仓库 | `hoping-sync` | 根工作区；桌面 Tauri `identifier` 仍为 `local.hoping.sync` |
| 客户端 | `hoping-sync-client` | 根 Cargo 包；默认 feature `gui` 构建 Tauri 桌面版；`--no-default-features` 构建不含 WebKit/Tauri 链接的无头版（同名二进制） |
| 服务端 | `hoping-sync-server` | `crates/server`；支持 `init`、`space add/list/set-policy`、`client invite/revoke`、`serve`、`status`、`protocol-version` |
| 客户端同步引擎 | `hoping-sync-client-engine` | `crates/client-engine`；桌面后台任务和无头 CLI 共用同一引擎 |
| 共享库 | `hoping-sync-proto` / `hoping-sync-core` / `hoping-sync-net` | `crates/proto`、`crates/core`、`crates/net`：协议帧与消息、BLAKE3 哈希/区间/合并/SQLite 存储、TLS 与帧流 |
| 旧 NAS 监听 Agent | `hoping-sync-agent` | `agent/`；仅服务旧 NAS 双向模式，预编译清单规则不变 |

- 协议版本当前为 `1.0`（与 Cargo 包版本 `0.4.1` 独立演进）。协议契约、消息状态机、冲突裁决与已知边界见 [服务端同步协议](docs/SERVER_PROTOCOL.md)。
- 桌面端旧任务表 `tasks`、`sync_log` 与新任务表 `server_tasks`、`server_migrations` 共用应用数据目录下的 `tasks.sqlite3`（开启 WAL 和 `busy_timeout=5000`）；每个服务器任务的本机索引独立存放在 `<应用数据目录>/server_tasks/<任务ID>/client_index.sqlite3`。已有任务库、基线与窗口状态 `window.json` 位置不变。
- 客户端注册文件（`client invite --out` 生成的 `.json`）包含服务器地址、Space 名、设备名、CA PEM 和**明文 `auth_token`**，请按私钥文件保管（权限 `0600`），不要删除或移动已保存任务引用的注册文件。令牌本身不会写入 `tasks.sqlite3` 或传给前端状态 JSON。

## 两种双向模式的区别

| 对比项 | 双向同步（旧 rsync / Agent 引擎） | 服务器同步（自研高速引擎） |
| --- | --- | --- |
| 网络与对端 | 本机↔本机，或本机↔Linux NAS（SSH + rsync + NAS Agent） | 客户端↔`hoping-sync-server`（TLS 1.3 over TCP，默认 8443；NAS 或 VPS 均可） |
| 客户端外部依赖 | rsync ≥ 3.2.7；NAS 任务另需 OpenSSH（Windows 需 MSYS2） | 无（纯 Rust 内置实现） |
| 对端类型 | NAS 目录或本机目录，NAS 不是中心数据库 | 服务端 Space 是中心权威，按路径 `entry_rev` 与基线做三方裁决 |
| 目录互斥 | NAS 目录用 `flock`，其他程序不受锁约束 | 短提交锁 + CAS，无跨传输根目录 `flock` |
| 删除策略归属 | 存在各客户端任务中，各端不一致可能互相恢复 | 统一保存在服务端 Space，改一处立即全端生效 |
| 差异传输 | rsync delta（SSH 管道） | ≥4 MiB 固定 1 MiB 叶块差分、同内容跨路径秒传、多流并发 |
| 推送延迟 | Agent inotify 序号 + 轮询（可设间隔） | 服务端长轮询推送 + 服务端外部目录 watcher + 客户端本机 watcher |

## 服务器同步（自研高速模式）

### 服务端准备与桌面端上手

完整服务端安装（二进制 + systemd、Docker / Compose、Tailscale 直连、备份）见 [服务端部署指南](docs/SERVER_DEPLOY.md)。

1. 在服务端初始化数据目录、创建 Space 并为每台设备签发注册文件（示例路径按实际修改）：

   ```sh
   sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server init --listen 0.0.0.0:8443
   sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space add \
     --name docs --root /srv/sync/docs
   # 如需传播删除（默认 protect 保护删除可加 --delete-propagation）：
   # sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space add --name docs --root /srv/sync/docs --delete-propagation
   sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server client invite \
     --space docs --device office-pc --server-addr 203.0.113.10:8443 --out /tmp/office-pc.json
   ```

2. 把 `office-pc.json` 安全拷贝到客户端电脑并妥善保存（建议不要放 `/tmp` 随系统清理）。在桌面应用中选择模式「服务器同步」：填写任务名称，选择该注册文件和本机同步目录，按需调整「长轮询挂起上限」（默认 2000 ms，范围 100–15000）和「确认预览后自动同步」，点击「预览差异」。
3. 首次或修改本机目录后必须先做**只读预览**：引擎只拉取服务端快照并扫描本机目录，不上传、不下载、不建暂存，列出「上传 / 下载 / 冲突保留两份 / 删除保护」数量与最多 200 条样本明细。核对无误后点击「确认同步」执行首次同步。确认时按实际执行时的冲突规则裁决，不重复冻结预览瞬间的文件内容。
4. 保存后的任务卡片支持暂停/启动自动同步、立即同步一次、修改配置和移除。设备名默认使用签发时的 `--device`（为空时回退任务名）；移除任务只删除本机索引和任务记录，保留两端文件。服务器任务设备名由注册文件决定，表单中的「本机设备名」不参与服务器同步。
5. 服务器任务的同步过滤在服务端 Space 上统一配置（`space add --filter-json '...'`），客户端在 `Welcome` / `ClientBatchResult` 中自动跟随 Space 的 `filter_version` 与过滤规则，桌面端暂无服务器任务过滤编辑对话框。Space 过滤规则目前只能在 `space add` 时指定，尚无事后修改过滤的 CLI 子命令。过滤 JSON 字段为 `dot_files`（默认 true）、`dot_dirs`（默认 true）、`system`（默认 false）、`temporary`（默认 false）、`empty`（默认 false，true 表示跳过零字节文件）和 `exclude`（名称匹配数组，最多 100 条）。

### 修改删除策略（无需重启）

Space 删除策略统一存在服务端，运行中修改、下一轮客户端同步立即生效，不移动现有文件、不改变游标和基线：

```sh
# protect：保护删除（默认）。客户端误删本机未改动文件会被服务端拒绝并从服务端拉回
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy protect

# propagate：传播删除。删除未改动文件时移入服务端 .hoping-sync-trash/<批次>/<路径>，其他客户端本地未改动副本移入各自本机 .hoping-sync-trash/
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy propagate
```

- 修改优先于删除：如果另一端在删除前修改过该文件，文件会被保留并恢复给删除方。
- 边界：`delete_propagation` 裁决的是**客户端通过协议上报的删除**。管理员直接在服务端 Space 根目录外部删除文件（如 NAS SMB 删除）会被服务端 watcher 视为中心权威变更广播删除事件，客户端拉取时仍会先把本地未改动副本移入本机 `.hoping-sync-trash/`。

### 性能机制（当前已实现）

- **BLAKE3 分叶哈希**：固定 1 MiB 叶块，流式计算内存占用约 1 MiB，写盘与校验同时进行；本机扫描缓存按 `{ino}:{size}:{mtime_ns}` 复用摘要。
- **区间精确断点续传**：上传暂存为 `.hoping-sync-stage-srv/<transfer_id>.part` 稀疏文件；已接收叶块按区间合并入库，重连后 `PrepareUploads` 只返回缺失区间。`transfer_id` 由 `(space_key, path, content_hash)` 确定，同一路径同一内容跨客户端重启可命中同一上传会话。
- **块级差分与秒传**：≥ 4 MiB 文件上传时附带 1 MiB 叶哈希列表，服务端从本地旧文件或同 Space 相同 `(size, content_hash)` 活文件中读取实际字节并逐叶验哈希后复制进暂存（不信任缓存或客户端声称的哈希写库）。整文件秒传网络传输 **0 字节**；局部修改只传变化的 1 MiB 叶区间。任务摘要显示「本地复用省传 N 字节」。
- **多文件多流并发**：默认 4 条独立 TLS 连接（范围 1–8），按文件剩余字节 LPT 均衡分组并发上传/下载。分组按文件独占，单个大文件仍在单条流上传输。
- **低延迟触发**：客户端本机 `notify` 监听约 120ms 静默去抖（忽略 `.hoping-sync-` 内部项），正常同步轮成功后进入独立空长轮询，远端提交即时唤醒；本地改动也会立即唤醒。服务端对每个 Space 运行外部目录 watcher（120ms 去抖、最多积压 1s），NAS SMB 直写或服务器本地直接修改目录也会广播给在线客户端；停机期间的外部改动在服务端启动全量核对时补齐。监听仅作唤醒加速，每轮本地全量扫描差分兜底正确性。
- **无跨传输全局锁**：客户端数据在连接会话中传输，只有元数据裁决、原子 rename 与批次提交在 Space 短锁内完成。

### 当前边界与注意事项（重要）

- **覆盖旧版本不写 `.hoping-sync-versions`**：新引擎覆盖文件直接原子替换，不会把旧版复制到 `.hoping-sync-versions/`（该目录属于旧双向引擎）。新引擎保留的安全副本只有两类：双方同时改不同内容的冲突副本（原名与冲突副本都保留）和删除进入 `.hoping-sync-trash/`。重要数据请另做独立备份。
- **暂无自动空间回收**：墓碑事件、`changes` 版本日志、`processed_ops` 幂等记录和服务端/客户端 `.hoping-sync-trash` 目前都不会自动清理（`tombstone_ttl_secs` 只是预留字段，尚未接入后台 GC），`file_blocks` 块哈希缓存只在服务端启动时清理孤儿项。请定期检查磁盘空间，或在暂停所有客户端与服务端后手工清理回收目录。
- **令牌与吊销边界**：bundle 文件含明文令牌；`client revoke --client-id <id>` 只拒绝**新连接**握手，已建立的持久 TLS 连接不会主动断开（要立即踢掉已在线连接，可在吊销后重启 `serve`，后续版本会加主动断开）。
- **托盘按钮作用范围**：托盘菜单的「立即同步全部已启用任务」和「暂停全部」目前只驱动旧 `Tasks`（单向与旧双向任务），**不会启动或暂停服务器任务**；服务器任务请在自身卡片上单独暂停/启动。「安全退出」会停止旧任务和服务器任务后再退出应用。
- 其他尚未实现项：mTLS 客户端证书、QUIC、单个大文件跨流并行分片、FastCDC 可变长分块（文件头插入导致整体位移时差分收益下降）、小文件内容聚合压缩（仅建会话元数据合并为单事务）。后续计划见 [docs/Task/SYNC_NEXT_PHASE_PLAN.md](docs/Task/SYNC_NEXT_PHASE_PLAN.md)。

### 从旧 NAS 双向任务迁移与回退

旧 NAS 双向任务卡片在非运行/已暂停状态提供「迁移到服务器」入口：

1. 先在服务端为对应 NAS 目录创建 Space（确认服务端 `serve` 已指向同一数据目录），并给本机签发 bundle。
2. 在旧任务卡片点击「迁移到服务器」，填写服务器同步表单并保存。
3. 迁移在单个 SQLite 事务内把旧任务设为 `enabled=0`、`sync_mode="paused"`，**完整保留旧任务 `baseline`**，并在 `server_migrations` 记录来源关系。随后对新任务先「预览差异」核对两端再确认同步，避免两套引擎同时写同一目录。
4. 新任务卡片可随时点击「回退迁移」：停止高速任务工作线程、移除服务器任务并恢复旧任务为暂停态（原配置与原基线不动），可在核对旧引擎预览后再决定是否恢复运行。移除高速任务（非迁移来源）同样不会删除任何同步文件。

## 配色与同步日志

窗口右上角的「配色」默认跟随系统，也可选择亮色或暗色。应用会在本机记住选择。

点击「同步日志」查看最近 200 条记录，点击「刷新」查看新记录。日志按完成时间倒序排列，记录任务名或方向与本机目录名、操作统计或错误摘要。错误信息可能包含路径，每条摘要最多 1024 字节。日志保存在本机 `tasks.sqlite3` 的 `sync_log` 表中，超出 200 条自动清理最早记录。

- 旧单向、旧双向模式记录预览、复制和手动/自动同步结果。
- 服务器同步模式只在**有实际上传/下载/删除/冲突的非空闲轮次**写入成功日志（连续空闲轮不刷日志）；失败时记录错误，但同一错误内容连续重复只记一次，避免重试刷屏。卡片摘要也只在非空闲轮或首次同步后更新。

## 双向同步

本节为旧 rsync / 本地引擎的双向同步（模式单选「双向同步」）。自研服务端模式请见上文「服务器同步」。

多台电脑各自创建任务，选择各自的本机目录和同一个 NAS 目录。「本机设备名」自动填入当前电脑的主机名，用于标记冲突文件。可自定义为 `hoping-pc1`、`hoping-pc2`，点击「使用本机名」或留空保存可恢复默认值。每台电脑独立保存基线，不要复制任务数据库。各端使用相同的删除策略，否则关闭传播的客户端可能恢复另一台删除的文件。NAS 目录使用 `flock` 防止本应用的多个客户端同时写入；遇到占用需稍后重试或等下次定时同步。其他程序不受这个锁约束。

1. 新建双向任务默认勾选「自动同步」，默认关闭删除传播。输入任务名、同步间隔和两端目录，点击「保存并预览」。可先用两个独立、已存在的本地测试目录试用。请勿让多个任务的目录交叉，也不要将同一目录通过不同挂载点或 SSH 同时选为两端。
2. 核对任务卡片里的方向、更新、冲突和回收数量，点击「确认同步并开启自动同步」。首次同步成功后卡片显示「自动同步中」。预览只读且不过期，明细最多展示 500 条，确认作用于全部。确认时会再次检查两端并复用预览摘要，发生变化需重新预览。任务出错或停止后，已完成的文件会保留，请检查两端再重试。
3. 取消勾选「自动同步」可保存手动任务，每次点击「预览差异」后再点「确认并立即同步」。已有手动任务完成过首次同步后，可直接点击「启动自动同步」。已暂停的任务点击「恢复自动同步」。本机目录间的任务可选监听，NAS 任务自动监听两端。本机变化静默约 3 秒后触发同步，NAS 的变化按任务间隔查询。移除任务会丢弃比较基线，保留两端文件。
4. 关闭窗口隐藏至托盘，可从托盘或再次打开应用恢复。托盘支持立即运行全部已启用任务、暂停全部（这两项只作用于本节旧任务）和安全退出（会同时停止服务器任务）。停止是协作式的，可能需要等当前操作结束。退出后不再同步；下次启动时恢复已启用任务。未设置开机自启。窗口位置和尺寸保存在应用数据目录的 `window.json`，下次启动时恢复；原位置不在当前显示器范围内时仅恢复尺寸。

保存后上方表单只读显示该任务的实际配置，重新启动应用时默认显示最近创建的任务。点击任务卡片的「查看配置」可切换查看；点击「新建任务」后，「传播删除」默认不勾选，不会更改已有任务。

点击任务卡片的「修改配置」即可切换自动同步或调整周期。编辑期间任务按原配置运行，可在任务空闲时保存。保存后原预览失效。修改任务名、本机设备名、周期、监听或删除策略会保留同步基线，勾选「自动同步」即可在保存后继续运行。更换目录、对端类型、NAS 地址、SSH 用户或端口会清除原基线，需重新预览并确认首次同步。

扫描时任务卡片显示已用时间、当前端和最近处理的相对路径。列目录时只显示当前项序号；计算文件摘要时显示待计算文件的进度，并根据本阶段已处理字节和耗时估算剩余时间。估算只针对当前端的摘要计算，不含另一端扫描、传输和写入。NAS 按文件返回结果，首个大文件完成前可能只有用时更新。托盘不显示扫描路径。

托盘菜单每 0.4 秒检查一次状态，最多列出 5 条。当前任务排在最前，其余按执行顺序标为「排队中」。任务串行执行，完成后自动从菜单移除。双向任务显示扫描、上传或下载（本批文件总数）、校验写入等阶段；本地目录之间显示「本机 → 对端」或反向。单文件传输超过 10 秒后，任务卡片显示已传与总尺寸、百分比、速度、已用时间和 rsync 估算的剩余时间。单向补传显示方向、本机目录名和已传文件数。

### 同步过滤

新建任务或点击「修改配置」后，打开「同步过滤」。勾选要跳过的项目，点击「应用到表单」，再保存任务。每个任务的规则同时用于本机和对端。修改规则后下次同步会完整核对两端。已过滤的文件保留在原处，取消过滤后重新参与同步。

- 新任务默认勾选系统文件、临时文件、点开头的文件和点开头的文件夹。旧任务沿用之前的点文件和点目录过滤，其他开关默认关闭。
- 要同步 `.env` 和 `.config`，取消勾选两项点开头的过滤。保留系统和临时文件过滤可跳过 `.DS_Store`、`._*`、macOS 文件夹图标文件 `Icon\r`、`Thumbs.db`、`desktop.ini`、Vim 交换文件、`~$` 开头的 Office 锁文件以及 `*.tmp`、`*~`。
- 额外排除项按每一级的名称匹配，区分大小写，每行一条，例如 `.git`、`cache?`、`*.bak`。最多 100 条，每条最多 255 字节。`.hoping-sync-` 开头的内部项目始终排除。
- 零字节文件默认参与同步。勾选过滤后，任一端文件为零字节时跳过该路径，两端都保留各自的内容。

### 修改时间

单向上传和双向任务上传时保留文件及所涉及子目录的本机修改时间（mtime）。双向下载的文件也保留来源修改时间。精度取决于两端文件系统和 rsync。同步根目录、创建时间、访问时间、状态变更时间和 ACL 不在时间同步范围内。

对于以前已同步的 NAS 双向任务，可暂停后点击「预览差异」，核对「校正 NAS 修改时间」再确认同步。内容相同的文件仅校正时间，目录在文件写入后设置时间。确认会同时执行其他预览操作。后台同步按内容判断变更，仅修改时间可通过手动预览校正。

### NAS Agent 与增量同步

NAS 双向任务直接使用增强模式。本机保留完整文件，可离线编辑。客户端在应用启动时依次检查已启用的 NAS 任务，预览、恢复自动同步和后续连接时也会检查。暂停的任务等待手动操作。可通过 Tailscale 或 ZeroTier 的 IPv4 地址使用原有 SSH 连接，Agent 通过 Linux inotify 监听目录，无需另开网络端口。

- 首次连接会在 SSH 账号下安装 `~/.local/bin/hoping-sync-agent` 并启动监听。这一步也会在首次预览时执行。后台同步需配置免交互认证，参见[SSH 密钥登录](#ssh-密钥登录)。该账号需有可写且允许执行程序的家目录，以及同步目录的读写权限。NAS 需支持 Linux inotify，并提供 `/usr/bin/bash`、GNU find/coreutils、`flock`、`setsid` 和 rsync。
- 客户端与 Agent 共用发行版本。安装或升级会先校验长度、SHA-256、可执行性、版本和协议，再原子替换。多个客户端按账号串行更新，同版复用运行中的进程。较新版协议兼容时沿用，协议不兼容时提示升级客户端。异常退出或 NAS 重启后，客户端下次连接会重新拉起监听。
- 每个账号每个同步根目录运行一个监听进程。状态库和最近一次启动日志位于 `~/.local/state/hoping-sync-agent/`，设置了 `XDG_STATE_HOME` 时使用该目录下的 `hoping-sync-agent/`。默认保留最近 50,000 条变更路径。各客户端只在同步成功后保存自己的变更序号。两端空闲时只查询序号，发现变化后按路径或变更子目录读取磁盘，再用本地基线比较。
- 首次同步、手动预览及确认会完整核对。自动同步默认每 24 小时完整核对一次，可在任务中设置为 1–720 小时。本机重新开启监听会核对本机目录。Agent 重启、更新或历史过期后会核对 NAS 目录，以覆盖监听空档。同步日志中可查看核对方式。
- 暂停、退出客户端或移除任务后，NAS 监听进程会继续记录，方便其他电脑和离线后重连的客户端使用。若要停用整个账号的 Agent，先在所有客户端暂停相关任务，再移走 `~/.local/bin/hoping-sync-agent`，监听进程会检测到文件变化并退出。下次连接会自动重新安装。

### 实验加速开关

NAS 双向任务可分别开启「小文件打包传输」和「大文件分块并行」，默认关闭，旧任务保持原行为。小文件不超过 256 KiB，同批至少 4 个才打包；大文件从 64 MiB 起按 16 MiB 分块，分块通过多条独立 SSH 连接并行传输。目标解包或合并后仍执行原有 SHA-256 校验和原子提交。两项功能都会增加暂存读写与磁盘占用，适合按目录内容实测后选择。小文件打包需要本机及 NAS 的 `tar`，分块需要 NAS 的 GNU coreutils `split`。异常中断会保留加速暂存供下次复用，成功同步后清理。

### 数据保护与限制

- 本机双向模式使用 Rust，NAS 双向模式通过 rsync over SSH 传输。文件系统需要支持硬链接和原子重命名。
- 目录扫描先读取文件元数据；两端同名文件及删除判断所需的文件会计算 SHA-256，单端新增文件推迟到对应传输批次前计算，避免大量新增文件阻塞首次预览。后续在 Unix 上按文件元数据复用摘要，确认执行时复用预览已经计算的摘要。写入前来源大小和元数据时间戳未变时直接复用摘要，每批远端状态查询和写入各自合并为一次协议请求。NAS 双向传输使用 SSH 加密和 rsync 压缩；APK、视频、图片等已压缩格式跳过压缩以降低 CPU 开销。rsync 以目标旧文件为基础传输差异，先暂存再校验。NAS 任务每批最多传输 64 个文件或 32 MiB，超出单批限制的大文件单独成批；每批校验并提交后才进入下一批。每批不同文件最多使用 4 条独立 SSH TCP 连接并行传输，单个大文件仍使用单流。中断会保留 `.hoping-sync-stage` 暂存内容供下次差异续传，已提交批次无需重传，同步成功后清理暂存。网络连接类失败会在同一轮按 5、10、20、40、60、60 秒退避，最多自动重试 6 次；手动停止、权限、主机密钥和文件变化等错误直接报告。macOS 和 Linux 客户端启动时会终止上次异常退出遗留的孤立 NAS 会话，避免重复传输争用带宽和目录锁。暂存会占用磁盘空间，不保证从上次网络字节的精确位置继续。**不建议直接用恢复盘或整卷测试**。单独新建的空目录不会复制到对端。参与扫描的链接、特殊文件、大小写或字符规范化冲突及扫描错误会中止。文件权限和 ACL 由目标端管理。
- 首次同名不同内容或双方都修改时，对端版本保留原名，本机版本另存为同目录的 `a（冲突-hoping-pc2-内容标识）.txt`。副本在两端核验后才更新本机原路径，其他客户端下次同步也会收到副本。相同内容不产生冲突。需要手动合并，单端修改时旧版存入 `.hoping-sync-versions/`（仅旧引擎）。
- 默认恢复单端误删。开启传播后，仅将另一端未改动的对应文件移入该端 `.hoping-sync-trash/`。删除与修改同时发生则恢复修改版。两端都删除时不会从历史副本自动恢复。历史和回收目录不会自动清理，请留意空间。恢复前先暂停各端任务。
- 开启「传播删除」后，删除上次同步时双方共有的目录，会在回收文件后从子目录向上移除对端对应的空目录。只删除最后一个文件时保留目录。含被过滤项目或其他内容的目录也会保留。旧版已记录为单端独有的空目录需手动核对清理。
- 标识为 `local.hoping.sync`，任务保存在系统应用数据目录下的 `tasks.sqlite3`，Linux 默认路径 `~/.local/share/local.hoping.sync/tasks.sqlite3`。同步不是跨文件事务，请避免同时改写同一文件或切换挂载，不能替代独立备份。

## 单向补传

单向补传（「本机 → 远端」「远端 → 本机」「本地复制」）属于旧 rsync 引擎。Linux 桌面菜单入口为「多端同步」，或从源码运行 `./target/debug/hoping-sync-client`（安装版二进制名 `hoping-sync-client`）。

1. 先选择「本地复制」，用两个互不包含的测试目录试用。
2. 选择来源和目标。复制的是来源目录的**内容**，不会额外包一层目录。请使用独立的已存在目录，而非整卷、家目录或正在修改的目录。
3. 点击「预览差异」核对路径和大小。仅列出待新增的普通文件，跳过已有同名项、点开头的隐藏项、符号链接和空目录。未列出不等于内容相同。特殊转义或不可解析的路径会中止任务。
4. 「复制全部」会再次确认方向和总数，搜索框仅筛选显示。预览有效期 10 分钟，只约束路径，不冻结文件内容。进度按传输完成的文件更新，单个大文件可能较长时间不变。出错时可能已复制部分文件，请重新预览。

## 外部运行依赖

运行依赖按模式区分：

- **旧模式（单向补传、本地复制、双向同步）**：调用 rsync。本机 rsync 要求 **3.2.7 或更高版本**（macOS 自带 `openrsync` 不满足）；NAS 任务的本机与 NAS 两端都要求 3.2.7+，且本机需 OpenSSH 客户端，Windows 需通过 MSYS2 安装 `C:\msys64\usr\bin\rsync.exe` 与 `ssh.exe`。
- **服务器同步模式**：客户端不调用 rsync、OpenSSH 或 MSYS2，只需要能连到服务端 TCP 端口（默认 8443）的网络。服务端运行在 Linux（NAS 或 VPS），依赖 Linux inotify 和支持原子 rename 的文件系统。

完整的命令版本、查找路径、文件系统、NAS 和构建要求见 [环境需求](docs/ENVIRONMENT.md)，macOS 旧模式安装 rsync 的步骤见 [常见问题](docs/FAQ.md)。

可先运行只读检查脚本：

```sh
# 检查本机 rsync（旧模式）
python3 scripts/check_environment.py

# 同时检查 NAS SSH、rsync 与目录权限（旧 NAS 模式）
python3 scripts/check_environment.py --nas 192.168.50.50 --user hoping --port 22

# 服务器同步模式：检查服务端 TCP 端口连通（不需要本机 rsync/SSH；省略端口默认 8443）
python3 scripts/check_environment.py --server 203.0.113.10:8443
```

注意 `--server` 只测试 TCP 端口能否建立连接，不验证 TLS 证书或令牌；与 `--nas` 互斥。TLS CA 和令牌正确性在客户端 `sync-once` / 桌面预览时校验。

## NAS 连接与单向传输

本节适用于旧单向补传与旧 NAS 双向模式（服务器同步模式不需要 NAS SSH/rsync，服务端直接以普通目录作为 Space 根目录）。NAS 模式两端均需满足「外部运行依赖」中的 rsync 版本要求。建议使用仅有指定目录权限的普通账号。应用不记录密码，系统认证框可能询问是否存入钱包。预览和传输分别连接，可能多次要求认证。

手动填写 NAS 上的绝对路径，例如 `/vol1/1000/测试备份`，不是飞牛网页显示的虚拟路径。请先创建目标目录并确认权限，rsync 在上传时也可能创建缺失的末级目标目录。仅操作可信目录，避免在任务期间更改挂载、链接或文件；检查与复制不是原子操作。请勿在传输时关闭应用。没有执行完整性回读校验，不要凭复制完成提示删除原件。

### SSH 密钥登录

以下配置只针对旧 NAS / rsync 模式；服务器同步模式使用 CA 钉住 + 令牌，不需要配置 SSH 密钥。

后台自动同步和 Windows 上的 NAS 连接都需要免交互登录。每台电脑分别配置一次。Linux、macOS 使用终端，Windows 使用安装了 OpenSSH 和 rsync 的 **MSYS2 MSYS** 终端，确保使用客户端调用的 `C:\msys64\usr\bin\ssh.exe`。

下面用 `syncuser@192.0.2.10` 和端口 `22` 举例。请将每条命令中的用户名、IPv4 地址和端口替换为任务中的「SSH 用户」「NAS 地址」和「端口」。客户端使用 `-F /dev/null`，跳过 `~/.ssh/config` 中的别名、端口和 `IdentityFile` 设置。

**1. 在本机准备密钥。** 已有 `~/.ssh/id_ed25519` 和对应的 `.pub` 文件时可以复用。首次生成时按提示设置口令，遇到覆盖提示请取消，保留已有密钥。

```sh
ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519
```

**2. 核对 NAS 主机指纹并授权公钥。** 先从 NAS 管理界面或管理员处取得主机密钥指纹。运行下面的命令，核对指纹一致后输入 `yes`，将主机记录保存到本机 `known_hosts`。首次安装公钥时可按提示输入 NAS 账号密码。

```sh
ssh-copy-id -F /dev/null -p 22 -i ~/.ssh/id_ed25519.pub syncuser@192.0.2.10
```

如果没有 `ssh-copy-id`，或 NAS 只允许公钥登录，可通过 NAS 管理界面为该账号导入 `~/.ssh/id_ed25519.pub` 的完整一行，或将这一行追加到该账号的 `~/.ssh/authorized_keys`。私钥 `~/.ssh/id_ed25519` 只保留在生成它的电脑上。手动导入后运行 `/usr/bin/ssh -F /dev/null -p 22 syncuser@192.0.2.10 true` 核对并保存主机指纹。

**3. 让后台任务可以使用密钥。** 私钥有口令或使用了自定义文件名时，在本机登录会话中用 `ssh-add` 加载对应私钥。若提示无法连接到认证代理，可先运行 `ssh-agent bash`，再在新开的 shell 中执行下面的命令，并从该 shell 启动应用。

```sh
ssh-add ~/.ssh/id_ed25519
ssh-add -l
```

**4. 验证免交互登录。** 在启动应用的同一环境中运行下面的命令。无需输入密码或口令且输出 `SSH OK` 后，在应用中填写相同的连接信息。单向任务点击「预览差异」，新建双向自动任务点击「保存并预览」。

```sh
/usr/bin/ssh -T -F /dev/null -p 22 -oStrictHostKeyChecking=yes -oBatchMode=yes -oPreferredAuthentications=publickey -oConnectTimeout=10 syncuser@192.0.2.10 'echo SSH OK'
```

- `Host key verification failed` 时，检查地址和端口是否与首次连接一致。若指纹已变更，先向管理员核实，再更新对应的主机记录。
- `Permission denied (publickey)` 时，核对 NAS 账号和公钥。手动配置时，NAS 上的 `~/.ssh` 和 `authorized_keys` 应归该账号所有，权限分别为 `700` 和 `600`。
- 终端验证通过但后台失败时，检查桌面应用是否能通过 `SSH_AUTH_SOCK` 访问同一个 `ssh-agent`。先从托盘「安全退出」，再从验证成功的终端启动应用。重新登录系统后如需再次解锁密钥，可重新执行 `ssh-add`。

### 服务端独立打包与部署（NAS / VPS）

`hoping-sync-server` 不依赖 Tauri、GTK/WebKit 或 rsync，可单独构建发布包（含二进制、`install.sh`、systemd 单元和配置示例，产出确定性 `.tar.gz` 与 `.sha256`）：

```sh
python3 scripts/package_server.py --dry-run   # 只读检查模板、bash 语法和版本
python3 scripts/package_server.py             # 本机目标 release 构建并打包到 dist/server/
python3 scripts/package_server.py --musl-both # 交叉构建 x86_64 / aarch64 musl 包（需 musl C 交叉链，未在本仓库 CI 实测）
python3 scripts/package_server.py --verify --out-dir dist/server # 校验归档哈希与内部结构
python3 scripts/test_package_server.py        # 打包与安装脚本自动化测试（含 SIGTERM 优雅退出）
```

不想本地交叉编译时，可直接下载 GitHub Actions 已验证的 **x86_64 静态 musl** 产物（在仓库 Actions 的 `Server & Protocol CI` 页面找最新成功的运行 ID，产物保留 7 天）：

```sh
export PATH="$HOME/.local/bin:$PATH"   # 若 gh 安装在 ~/.local/bin
gh run download <运行ID> -R htmambo/hoping-sync -n hoping-sync-server-x86_64-musl -D ./server-pkg
cat ./server-pkg/*.sha256   # 解压前可先核对 sha256（cd 到目录内 sha256sum -c）
```

systemd 安装与升级（`SIGTERM` 优雅停机、原子替换二进制、`PrivateTmp` 安全兼容）、Docker / 多架构 buildx 镜像构建、防火墙端口（当前 TCP 8443）、删除策略在线修改、NAS Tailscale 直连及备份说明见 [服务端部署指南](docs/SERVER_DEPLOY.md)。

## 自动打包

在目标系统的项目根目录运行同一份脚本。需要 Python 3.10+、Rust、下节列出的平台构建依赖和 Tauri CLI 2.13 或更高的 2.x 版本。可用 `cargo install tauri-cli --version "^2.13" --locked` 安装。脚本依次查找 `cargo tauri` 和 `tauri`，均未安装时通过 `npx` 获取并运行 `@tauri-apps/cli@2.13.1`。首次打包可能需要联网下载平台工具。

```sh
./scripts/package.sh --dry-run
./scripts/package.sh
```

也可直接运行 `python3 scripts/package.py`；两种入口参数相同。

Windows 可用 `py -3 scripts/package.py`。预览会输出系统、Rust 目标、包格式和目录，并校验两份 NAS Agent，同时检查 `hoping-sync-client`（根包）、`hoping-sync-server`（`crates/server`）与 `hoping-sync-agent`（`agent`）三个包版本一致。安装包 `productName` 与 Linux 可执行文件名为 `hoping-sync-client`（pacman `pkgname` 与 `StartupWMClass` 同为 `hoping-sync-client`，模板文件仍名为 `scripts/hoping-sync.desktop`）。打包使用本机 Rust 工具链的架构，默认输出到 `target/<Rust 目标>/release/bundle/`，设置了 Cargo 输出目录时以脚本打印的路径为准。

| 构建系统 | 默认产物 | 说明 |
| --- | --- | --- |
| Debian、Ubuntu 及衍生版 | `.deb` | 根据系统的 ID、ID_LIKE 识别 |
| Manjaro、Arch 及衍生版 | `.pkg.tar.zst` | 普通用户运行，构建机需 base-devel、makepkg、rsync 和 openssh |
| Fedora、RHEL、openSUSE 等 | `.rpm` | 使用系统的 WebKitGTK 和托盘库 |
| 其他 Linux | `.AppImage` | 使用旧 rsync 功能需另装 rsync 和 OpenSSH 客户端 |
| macOS Intel、Apple Silicon | `.dmg` | 可用 `--format app` 生成应用目录 |
| Windows x64、ARM64、x86 | NSIS `.exe` | 使用 MSVC 工具链，可选 `--format msi`；仅服务器同步模式时理论上免 MSYS，Windows 桌面实机尚未验证 |

Linux 可用 `--format deb`、`--format pacman`、`--format rpm` 或 `--format appimage` 指定格式。系统库及托盘依赖取决于构建环境，分发时请在准备支持的发行版上构建。ARM64 电脑使用 x86_64 Rust 工具链时会生成 x86_64 应用，原生 ARM64 包需使用 aarch64 工具链。

### 各客户端共用 NAS Agent

打包脚本校验 `agent/prebuilt/manifest.json` 的版本、协议和 SHA-256，通过 `build.rs` 将仓库中的两份静态 Linux Agent 一起嵌入客户端。首次安装或需要升级时按 NAS 返回的 `uname -m` 选择 x86_64 或 aarch64。同一 NAS 账号下，其他客户端会复用已安装且协议兼容的同版或新版 Agent。

更新 Agent 时，在具备对应 musl Rust 标准库和 C 编译工具链的 Linux 环境分别构建 `x86_64-unknown-linux-musl` 和 `aarch64-unknown-linux-musl`。以 x86_64 为例，运行以下命令。

```sh
CARGO_PROFILE_RELEASE_STRIP=symbols cargo build --locked --release -p hoping-sync-agent --target x86_64-unknown-linux-musl
target/x86_64-unknown-linux-musl/release/hoping-sync-agent --version
```

核对两份程序输出的版本与工作区、协议与 `agent/src/lib.rs` 一致，验证监听和增量查询后，分别替换 `agent/prebuilt/hoping-sync-agent-x86_64` 和 `agent/prebuilt/hoping-sync-agent-aarch64`。用 `sha256sum agent/prebuilt/hoping-sync-agent-*` 计算摘要，同步更新清单。需要 NAS 自动升级时同时提高客户端和 Agent 版本。

## 构建和验证

桌面 GUI 构建（feature `gui` 默认开启）在 Linux 上需要 Rust、GTK3、WebKitGTK 4.1、AppIndicator 及对应开发库；SQLite 随应用编译，界面无需 Node 打包。无头客户端和服务端编译**不需要** GTK/WebKit/Tauri。桌面端已在 Linux 和 macOS Intel 实机测试；服务器同步链路已在 Linux（本机测试与 GitHub Actions CI）和 macOS 本机测试验证，Windows 客户端实机与 ARM64 Linux 实机尚未验证。

直接使用 Cargo 开发构建时，Linux x86_64 或 aarch64 构建机会自动编译并内置同架构的 Linux Agent。其他平台或需要额外架构时，可将 `HOPING_SYNC_AGENT_X86_64` 和 `HOPING_SYNC_AGENT_AARCH64` 分别设为上述预编译文件的路径。缺少匹配安装包时，客户端会提示所需架构。

```sh
# 全工作区测试与严格 clippy（与 CI 一致加 --all-targets）
cargo test --workspace --locked --all-targets
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
cargo clippy -p hoping-sync-client --no-default-features --locked --all-targets -- -D warnings

# 桌面构建（产出 hoping-sync-client 桌面二进制与 hoping-sync-server）
cargo build --locked
cargo run --locked --features ui-smoke   # 自动 UI 冒烟自测（含真实 TLS 服务端桌面流程），跑完自动退出

# 无头客户端（不依赖 GTK/WebKit/Tauri）
cargo build --locked -p hoping-sync-client --no-default-features --bin hoping-sync-client
cargo build -p hoping-sync-server --release --locked

# Python 脚本测试、服务端打包 dry-run 与真实二进制 E2E
python3 scripts/test_package_server.py
python3 scripts/test_check_environment.py
python3 scripts/package_server.py --dry-run --json
python3 scripts/package.py --dry-run
python3 scripts/smoke_server_e2e.py \
  --server-bin target/debug/hoping-sync-server \
  --client-bin target/debug/hoping-sync-client

# 无头 CLI 手动示例
target/debug/hoping-sync-client init --data-dir /tmp/hs-client
target/debug/hoping-sync-client status --data-dir /tmp/hs-client --json

target/debug/hoping-sync-server --data-dir /tmp/hs-server init --listen 127.0.0.1:18443
target/debug/hoping-sync-server --data-dir /tmp/hs-server space add --name docs --root /绝对/服务端同步目录
target/debug/hoping-sync-server --data-dir /tmp/hs-server client invite --space docs --device pc-a --out /tmp/hs-pc-a.json
target/debug/hoping-sync-server --data-dir /tmp/hs-server serve --bind 127.0.0.1:18443

# 客户端执行一次同步或持续运行（桌面 GUI 二进制带子命令时同样直接无头执行）
target/debug/hoping-sync-client sync-once --bundle /tmp/hs-pc-a.json --local-root /绝对/本机目录 --data-dir /tmp/hs-client-a
target/debug/hoping-sync-client run --bundle /tmp/hs-pc-a.json --local-root /绝对/本机目录 --data-dir /tmp/hs-client-a --poll-ms 2000
```

在 macOS 上运行测试时，若 `TMPDIR` 是 `/var/folders/...`（`/var` 为符号链接），目录真实路径检查会拒绝测试目录，可用 `TMPDIR="$(python3 -c 'import os,tempfile; print(os.path.realpath(tempfile.gettempdir()))')"` 后运行测试。

`ui-smoke` 是会自动操作临时目录并退出的自测版本。日常使用请运行普通版本 `target/debug/hoping-sync-client`。

### 持续集成验证现状

`.github/workflows/server-ci.yml` 在推送到 `main` / `feat/**`、向 `main` 提 PR 或手动触发时运行（纯 `docs/**` 或 `**.md` 改动跳过 CI）。最近一次提交全绿运行见 [Actions Run 51266478149](https://github.com/htmambo/hoping-sync/actions/runs/51266478149)（三个 job 全部通过）。后续方案与已验证项清单也记录在 [docs/Task/Archive/2026-12/CLIENT_SERVER_SYNC_PLAN.md](docs/Task/Archive/2026-12/CLIENT_SERVER_SYNC_PLAN.md)。

已 CI 实测：
- Linux 全工作区测试（含 Linux 专属 NAS Agent / inotify / rsync 分支）、Rust stable 双模式严格 clippy（`-D warnings`）、桌面 `package.py --dry-run`、服务端打包/安装/检查脚本测试和 `smoke_server_e2e.py` 真实二进制主机 E2E。
- **x86_64** musl 静态服务端编译（`readelf` 验证无 `INTERP`）、打包、沙箱安装并上传 7 天 Artifact `hoping-sync-server-x86_64-musl`。
- Docker `amd64` musl 镜像 `--load` 构建、静态 ELF 校验与容器 E2E（端口映射、bind mount 外部直写推送、`docker stop` SIGTERM 退出码 0、重启卷持久化）。

尚未实机/CI 验证：
- `aarch64-unknown-linux-musl` 交叉编译、`--musl-both` 双架构交叉构建、`buildx` 多架构 `--push` 推送与 ARM64 真机运行。
- Windows 客户端桌面实机运行（含免 MSYS 纯服务器模式）。

日常使用请运行普通版本 `target/debug/hoping-sync-client`。安装版 Linux 桌面包名与可执行文件名为 `hoping-sync-client`，Tauri 应用标识保持 `local.hoping.sync`。
