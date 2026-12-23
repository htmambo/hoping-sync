# 多端同步 0.4.1 · hoping-sync

独立的 Tauri 2 + Rust 应用，不是飞牛官方客户端。前三个模式只补传新增文件；「双向同步」使用独立的任务和内容比较逻辑，支持本机目录之间或本机与可信 NAS 之间同步。不支持 FN Connect、按需占位或官方私有协议。

## 分支上的组件命名与新引擎进度

本分支（`feat/client-server-architecture`）正在引入自研客户端/服务端高速同步架构，包与可执行文件命名如下：

- **项目 / 仓库**：`hoping-sync`。桌面应用 Tauri `identifier` 仍为 `local.hoping.sync`，已有任务数据库和窗口状态目录不变。
- **客户端**：`hoping-sync-client`。默认构建 Tauri 桌面版（二进制 `target/debug/hoping-sync-client`）；加 `--no-default-features` 构建不含 WebKit/Tauri 的无头客户端（同样名为 `hoping-sync-client`）。支持 `init`、`status`、`protocol-version` 以及新网络引擎的 `sync-once` / `run` 子命令（桌面 GUI 二进制带这些子命令时也会直接走无头执行不弹窗）。协议规范与实现进度见 [服务端同步协议](docs/SERVER_PROTOCOL.md)。
- **服务端**：`hoping-sync-server`（`crates/server`）。支持 `init`、`space add/list`、`client invite/revoke`、`serve`、`status` 和 `protocol-version`，实现 TLS 1.3 加密同步、令牌授权、原子落盘、上传断点续传、冲突保留与删除回收、服务端目录外部修改监听（SMB/直写自动同步给在线客户端）与长轮询即时推送。
- **高速性能优化**：大文件（≥4 MiB）按 1 MiB 叶块做同偏移差分，未变化块由服务端本地校验复制到稀疏暂存，客户端只传变化字节区间（支持断点续传叠加）；相同内容换路径或跨客户端上传直接由服务端本地复用实现“秒传”（0 网络字节）；多文件默认 4 条独立 TLS 流按剩余字节均衡并发上传/下载；本机 `notify` 事件即时打断空长轮询，本地改动百毫秒级触发上传；小文件批量上传会话在单事务创建。任务摘要显示「本地复用省传」字节数。
- **共享库**：`hoping-sync-proto`（协议帧与消息）、`hoping-sync-core`（BLAKE3 哈希、区间续传、路径与合并规则、SQLite 存储）、`hoping-sync-net`（帧流传输）。
- 桌面端已接入“服务器同步”标签页：导入注册文件、选择本机目录后保存任务，先做**只读预览**（核对上传/下载/保留两份数量，不改动两端文件），再确认手动或自动同步；支持暂停、启动、立即同步一次、修改配置与移除。
- 旧 NAS 双向任务卡片（非运行/已暂停状态）提供「迁移到服务器」入口：填写新任务并保存后，旧任务在单事务内自动暂停且**原 `baseline` 原样保留**，任务记录保存在 `server_migrations`；新任务卡片可随时「回退迁移」，移除或回退都会恢复旧任务为暂停状态供重新核对，绝不同时让两套引擎写同一目录。
- 新引擎在桌面端按任务独立存放索引 `<应用数据目录>/server_tasks/<任务ID>/client_index.sqlite3`；`tasks.sqlite3` 与 `server_tasks` 使用同一数据库文件并开启 WAL 与锁等待，旧任务与高速任务并行互不阻塞。高速任务日志同样写入「同步日志」（空闲轮询不刷日志）。旧 rsync + NAS Agent 链路保持原样可用，旧 NAS 监听进程仍叫 `hoping-sync-agent`。

## 配色与同步日志

窗口右上角的「配色」默认跟随系统，也可选择亮色或暗色。应用会在本机记住选择。

点击「同步日志」查看最近 200 条单向预览、复制、双向预览、手动同步和自动同步的结果，点击「刷新」可查看新记录。日志按完成时间倒序排列，记录任务名或方向与本机目录名、操作统计或错误摘要。错误信息可能包含路径，每条摘要最多 1024 字节。日志使用本机的 `tasks.sqlite3`，超出上限时自动清理最早的记录。

## 双向同步

多台电脑各自创建任务，选择各自的本机目录和同一个 NAS 目录。「本机设备名」自动填入当前电脑的主机名，用于标记冲突文件。可自定义为 `hoping-pc1`、`hoping-pc2`，点击「使用本机名」或留空保存可恢复默认值。每台电脑独立保存基线，不要复制任务数据库。各端使用相同的删除策略，否则关闭传播的客户端可能恢复另一台删除的文件。NAS 目录使用 `flock` 防止本应用的多个客户端同时写入；遇到占用需稍后重试或等下次定时同步。其他程序不受这个锁约束。

1. 新建双向任务默认勾选「自动同步」，默认关闭删除传播。输入任务名、同步间隔和两端目录，点击「保存并预览」。可先用两个独立、已存在的本地测试目录试用。请勿让多个任务的目录交叉，也不要将同一目录通过不同挂载点或 SSH 同时选为两端。
2. 核对任务卡片里的方向、更新、冲突和回收数量，点击「确认同步并开启自动同步」。首次同步成功后卡片显示「自动同步中」。预览只读且不过期，明细最多展示 500 条，确认作用于全部。确认时会再次检查两端并复用预览摘要，发生变化需重新预览。任务出错或停止后，已完成的文件会保留，请检查两端再重试。
3. 取消勾选「自动同步」可保存手动任务，每次点击「预览差异」后再点「确认并立即同步」。已有手动任务完成过首次同步后，可直接点击「启动自动同步」。已暂停的任务点击「恢复自动同步」。本机目录间的任务可选监听，NAS 任务自动监听两端。本机变化静默约 3 秒后触发同步，NAS 的变化按任务间隔查询。移除任务会丢弃比较基线，保留两端文件。
4. 关闭窗口隐藏至托盘，可从托盘或再次打开应用恢复。托盘支持立即运行全部已启用任务、暂停全部和安全退出。停止是协作式的，可能需要等当前操作结束。退出后不再同步；下次启动时恢复已启用任务。未设置开机自启。窗口位置和尺寸保存在应用数据目录的 `window.json`，下次启动时恢复；原位置不在当前显示器范围内时仅恢复尺寸。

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
- 首次同名不同内容或双方都修改时，对端版本保留原名，本机版本另存为同目录的 `a（冲突-hoping-pc2-内容标识）.txt`。副本在两端核验后才更新本机原路径，其他客户端下次同步也会收到副本。相同内容不产生冲突。需要手动合并，单端修改时旧版存入 `.hoping-sync-versions/`。
- 默认恢复单端误删。开启传播后，仅将另一端未改动的对应文件移入该端 `.hoping-sync-trash/`。删除与修改同时发生则恢复修改版。两端都删除时不会从历史副本自动恢复。历史和回收目录不会自动清理，请留意空间。恢复前先暂停各端任务。
- 开启「传播删除」后，删除上次同步时双方共有的目录，会在回收文件后从子目录向上移除对端对应的空目录。只删除最后一个文件时保留目录。含被过滤项目或其他内容的目录也会保留。旧版已记录为单端独有的空目录需手动核对清理。
- 标识为 `local.hoping.sync`，任务保存在系统应用数据目录下的 `tasks.sqlite3`，Linux 默认路径 `~/.local/share/local.hoping.sync/tasks.sqlite3`。同步不是跨文件事务，请避免同时改写同一文件或切换挂载，不能替代独立备份。

## 单向补传

1. 从 KDE 菜单打开「多端同步」，或运行 `~/.local/bin/hoping-sync`。先选择「本地复制」，用两个互不包含的测试目录试用。
2. 选择来源和目标。复制的是来源目录的**内容**，不会额外包一层目录。请使用独立的已存在目录，而非整卷、家目录或正在修改的目录。
3. 点击「预览差异」核对路径和大小。仅列出待新增的普通文件，跳过已有同名项、点开头的隐藏项、符号链接和空目录。未列出不等于内容相同。特殊转义或不可解析的路径会中止任务。
4. 「复制全部」会再次确认方向和总数，搜索框仅筛选显示。预览有效期 10 分钟，只约束路径，不冻结文件内容。进度按传输完成的文件更新，单个大文件可能较长时间不变。出错时可能已复制部分文件，请重新预览。

## 外部运行依赖

本地复制也会调用 rsync，NAS 任务另外需要 OpenSSH。本机和 NAS 端的 rsync 均要求 **3.2.7 或更高版本**；macOS 自带的 `openrsync` 不满足要求。完整的命令版本、查找路径、文件系统、NAS 和构建要求见 [环境需求](docs/ENVIRONMENT.md)，macOS 安装步骤见 [常见问题](docs/FAQ.md)。

可先运行只读检查脚本：

```sh
python3 scripts/check_environment.py
python3 scripts/check_environment.py --nas 192.168.50.50 --user hoping --port 22
```

## NAS 连接与单向传输

NAS 模式两端均需满足「外部运行依赖」中的 rsync 版本要求。建议使用仅有指定目录权限的普通账号。应用不记录密码，系统认证框可能询问是否存入钱包。预览和传输分别连接，可能多次要求认证。

手动填写 NAS 上的绝对路径，例如 `/vol1/1000/测试备份`，不是飞牛网页显示的虚拟路径。请先创建目标目录并确认权限，rsync 在上传时也可能创建缺失的末级目标目录。仅操作可信目录，避免在任务期间更改挂载、链接或文件；检查与复制不是原子操作。请勿在传输时关闭应用。没有执行完整性回读校验，不要凭复制完成提示删除原件。

### SSH 密钥登录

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
python3 scripts/package_server.py --musl-both # 交叉构建 x86_64 / aarch64 musl 包（需 musl C 交叉链）
python3 scripts/package_server.py --verify    # 校验归档哈希与内部结构
python3 scripts/test_package_server.py        # 打包与安装脚本自动化测试（含 SIGTERM 优雅退出）
```

systemd 安装与升级（`SIGTERM` 优雅停机、原子替换二进制、`PrivateTmp` 安全兼容）、Docker / 多架构 buildx 镜像构建、防火墙端口（当前 TCP 8443）、NAS Tailscale 直连及备份说明见 [服务端部署指南](docs/SERVER_DEPLOY.md)。

## 自动打包

在目标系统的项目根目录运行同一份脚本。需要 Python 3.10+、Rust、下节列出的平台构建依赖和 Tauri CLI 2.13 或更高的 2.x 版本。可用 `cargo install tauri-cli --version "^2.13" --locked` 安装。脚本依次查找 `cargo tauri` 和 `tauri`，均未安装时通过 `npx` 获取并运行 `@tauri-apps/cli@2.13.1`。首次打包可能需要联网下载平台工具。

```sh
./scripts/package.sh --dry-run
./scripts/package.sh
```

也可直接运行 `python3 scripts/package.py`；两种入口参数相同。

Windows 可用 `py -3 scripts/package.py`。预览会输出系统、Rust 目标、包格式和目录，并校验两份 NAS Agent。打包使用本机 Rust 工具链的架构，默认输出到 `target/<Rust 目标>/release/bundle/`，设置了 Cargo 输出目录时以脚本打印的路径为准。

| 构建系统 | 默认产物 | 说明 |
| --- | --- | --- |
| Debian、Ubuntu 及衍生版 | `.deb` | 根据系统的 ID、ID_LIKE 识别 |
| Manjaro、Arch 及衍生版 | `.pkg.tar.zst` | 普通用户运行，需 base-devel、makepkg、rsync 和 openssh |
| Fedora、RHEL、openSUSE 等 | `.rpm` | 使用系统的 WebKitGTK 和托盘库 |
| 其他 Linux | `.AppImage` | NAS 功能需另装 rsync 和 OpenSSH 客户端 |
| macOS Intel、Apple Silicon | `.dmg` | 可用 `--format app` 生成应用目录 |
| Windows x64、ARM64、x86 | NSIS `.exe` | 使用 MSVC 工具链，可选 `--format msi` |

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

Linux 上需 Rust、GTK3、WebKitGTK 4.1、AppIndicator 及对应构建依赖，SQLite 随应用编译，界面无需 Node 打包。已在 Linux 和 macOS Intel 实机测试，Windows 适配尚未实机验证。运行时所需的 rsync、OpenSSH 版本和路径见「外部运行依赖」，Windows 还需使用本地盘符路径并配置免交互认证。各平台另需 Tauri 2 对应的编译环境。

直接使用 Cargo 开发构建时，Linux x86_64 或 aarch64 构建机会自动编译并内置同架构的 Linux Agent。其他平台或需要额外架构时，可将 `HOPING_SYNC_AGENT_X86_64` 和 `HOPING_SYNC_AGENT_AARCH64` 分别设为上述预编译文件的路径。缺少匹配安装包时，客户端会提示所需架构。

```sh
cargo test --workspace --locked
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
cargo run --locked --features ui-smoke
cargo build --locked   # 构建 hoping-sync-client 桌面端与 hoping-sync-server

# 无头客户端（不依赖 GTK/WebKit/Tauri）
cargo build -p hoping-sync-client --no-default-features --locked
cargo build -p hoping-sync-server --release --locked   # 构建 release 服务端二进制（VPS/NAS 分发用）
target/debug/hoping-sync-client init --data-dir /tmp/hs-client
target/debug/hoping-sync-client status --data-dir /tmp/hs-client --json

# 服务端初始化、Space 与令牌签发（运行 TLS 同步服务）
target/debug/hoping-sync-server --data-dir /tmp/hs-server init --listen 127.0.0.1:18443
target/debug/hoping-sync-server --data-dir /tmp/hs-server space add --name docs --root /绝对/服务端同步目录
target/debug/hoping-sync-server --data-dir /tmp/hs-server client invite --space docs --device pc-a --out /tmp/hs-pc-a.json
target/debug/hoping-sync-server --data-dir /tmp/hs-server serve --bind 127.0.0.1:18443

# 客户端用注册文件执行一次同步（桌面 GUI 二进制同样可用，或换无头二进制）
target/debug/hoping-sync-client sync-once --bundle /tmp/hs-pc-a.json --local-root /绝对/本机目录 --data-dir /tmp/hs-client-a
# 持续同步直到 Ctrl+C：
target/debug/hoping-sync-client run --bundle /tmp/hs-pc-a.json --local-root /绝对/本机目录 --data-dir /tmp/hs-client-a
```

在 macOS 上运行测试时，若 `TMPDIR` 是 `/var/folders/...`（`/var` 为符号链接），既有目录真实路径检查会拒绝测试目录，可用 `TMPDIR="$(python3 -c 'import os,tempfile; print(os.path.realpath(tempfile.gettempdir()))')"` 后运行测试。

`ui-smoke` 是会自动操作临时目录并退出的自测版本。日常使用请运行普通版本 `target/debug/hoping-sync-client`。当前用户菜单入口仍使用 `local.hoping.sync` 应用标识；安装版 Linux 桌面包名与可执行文件名为 `hoping-sync-client`。

## 选型记录

社区帖子所附网盘源码尚未取得，未认定其与 GitHub 项目相同。另查阅了 [kdurant/fnsync-linux 的许可证](https://github.com/kdurant/fnsync-linux/blob/da4ae9c986b3754e5ae0a929b0204ce7eaf05dff/fnsync-linux/LICENSE)、说明和同步引擎相关片段。该项目将 Rust 后端标为 GPL-3.0-or-later，未授权再分发其官方前端，且包含删除传播。本项目未引入该仓库代码、前端或 DMG 资源，不依赖私有协议。
