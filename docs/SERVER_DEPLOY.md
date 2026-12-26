# hoping-sync-server 部署指南（NAS / VPS）

`hoping-sync-server` 是单文件 Rust 守护进程：元数据索引、版本日志、上传暂存会话、自签 CA 与客户端令牌哈希统一保存在数据目录 `server.sqlite3` 与数据目录文件中；同步目录本身落盘为**普通真实文件**，可直接通过 SMB/文件管理访问（外部直写会被监听并自动广播给在线客户端）。

## 1. 网络、端口与加密认证

- **传输通道**：当前线上引擎为 **TLS 1.3 over TCP**（Rustls + ring），长轮询即时推送复用同一条持久 TCP/TLS 连接。默认监听端口 `8443`（TCP）。Docker/防火墙只需放行 **TCP 8443**（QUIC/UDP 尚未接入线上监听）。
- **服务端身份认证**：首次 `init` 在数据目录生成私有根 CA（`ca.pem`、`ca-key.pem`）与服务器证书（`server.pem`、`server-key.pem`）。客户端通过注册文件中的 `ca_pem` 钉住该 CA 证书（不依赖域名/IP 证书或公共 CA）。`ca-key.pem` 和客户端私钥/令牌务必保密。
- **客户端访问令牌**：管理员用 `client invite` 按 Space 和设备签发高熵令牌，数据库只保存令牌的 BLAKE3 哈希。建议用 `--out bundle.json` 输出注册文件（权限 `0600`），它包含服务器地址、Space、**明文 `auth_token`** 和 CA PEM，务必像私钥一样安全传输和保管，不要放在会被系统清理的临时目录里供桌面任务长期引用。吊销用 `client revoke --client-id <id>`：**新连接握手立即被拒**，但**已经建立的持久 TLS 连接不会主动断开**（客户端重连或服务端重启 `serve` 后才会彻底下线；要立即强制全部下线可吊销后重启服务）。
- **NAS 无公网 IP 场景**：客户端通过 Tailscale / ZeroTier 虚拟 IPv4/域名地址直连 NAS 上的服务端即可（客户端只拨出连接，NAT 无阻碍），注册文件的 `--server-addr` 填该地址与端口（如 `100.x.y.z:8443`）。

## 2. 方式一：二进制安装包 + systemd（VPS 或支持 systemd 的 NAS）

### 构建与打包

脚本 `scripts/package_server.py` 与桌面 Tauri 打包解耦，只编译纯 Rust 的 `hoping-sync-server`，不需要 GTK/WebKit 等桌面图形库。

```sh
# 1) 只读检查打包模板、bash 语法、TOML 与版本一致性（不编译）
python3 scripts/package_server.py --dry-run

# 2) 本机 Linux 原生构建并打包（产物在 dist/server/）
python3 scripts/package_server.py

# 3) 同时交叉构建 x86_64 与 aarch64 两个 musl 静态包（Linux 构建机需相应 musl C 工具链）
#    例如 Debian/Ubuntu：sudo apt install musl-tools gcc-aarch64-linux-gnu libc6-dev-arm64-cross
#    并配置对应 target linker（见下文）。
python3 scripts/package_server.py --musl-both

# 4) 校验产物目录所有 .tar.gz 的 SHA-256 与文件完整性（注意参数为 --out-dir）
python3 scripts/package_server.py --verify --out-dir dist/server

# 也可以直接下载 GitHub Actions 已构建并沙箱验证过的 x86_64 musl 静态包（产物保留 7 天）
gh run download <运行ID> -R htmambo/hoping-sync -n hoping-sync-server-x86_64-musl -D ./server-pkg
```

交叉编译 `ring` 和内置 SQLite 需要对应架构的 C 编译器。可在环境变量或 `.cargo/config.toml` 指定 linker，例如：

```sh
# x86_64 musl（x86_64 Linux 通常有 musl-gcc）
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=x86_64-linux-musl-gcc
# aarch64 musl（Debian 交叉链名称示例，按发行版实际安装路径填写）
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=aarch64-linux-musl-gcc
export CC_aarch64_unknown_linux_musl=aarch64-linux-musl-gcc
```

如果交叉 C 工具链配置麻烦，推荐直接用下一节的 **Docker buildx** 构建对应架构镜像，或直接用下一节的 Dockerfile 方式在目标架构容器内编译 musl 二进制。

每个归档 `hoping-sync-server-<版本>-<目标>.tar.gz` 内包含：

- `hoping-sync-server`（可执行二进制）
- `install.sh`（安装/升级/卸载脚本，兼容 bash 3.2+）
- `hoping-sync-server.service`（systemd 模板，由安装脚本渲染）
- `server.example.toml`（配置示例）
- `README.txt`

### 安装与升级

```sh
tar -xzf hoping-sync-server-*.tar.gz
cd hoping-sync-server-*
sudo ./install.sh --listen 0.0.0.0:8443
```

安装行为：

- 将二进制先复制到临时文件再原子 `mv` 到 `/usr/local/bin/hoping-sync-server`，运行中替换安全。
- 数据目录默认 `/var/lib/hoping-sync-server`（权限 `0700`）；首次自动执行 `init` 生成 `server.toml`、元数据库与 TLS CA（**重复执行 `init` 幂等，不会覆盖已有配置或 CA**）。
- 生成并安装 `/etc/systemd/system/hoping-sync-server.service`（`ProtectSystem=full`、`NoNewPrivileges=yes`、`PrivateTmp=yes` 等加固项；暂存文件全部在 Space 同步根目录内而非 `/tmp`，因此 `PrivateTmp` 不影响同步）。
- 默认非交互使用 root 运行；指定普通用户：`sudo ./install.sh --user syncuser`（自动渲染 `User=`/`Group=` 并 `chown -R` 数据目录，请确认该用户对 Space 同步目录也有读写权限）。
- 升级：解压新版包再次执行同一 `./install.sh`。systemd 发送 `SIGTERM`，服务端已实现 SIGINT/SIGTERM 优雅退出（`TimeoutStopSec=20s`），中断的上传暂存与批次恢复日志在重启后自动恢复。
- 预览安装动作不改动系统：`./install.sh --dry-run`；只装二进制不用 systemd：加 `--no-systemd`；卸载（保留数据）：`sudo ./install.sh --uninstall`。在没有 `systemctl` 的环境中，卸载仍会移除安装的二进制并保留数据目录；`--no-systemd` 会跳过所有 systemd 操作。systemd 单元会将二进制和数据目录作为带引号的完整参数传递，支持空格、反斜杠、双引号和百分号，路径不能包含换行。dry-run 只显示当前检测到的可执行动作，不创建或删除文件。

### 创建 Space 与签发客户端注册文件

```sh
# 路径必须是已存在的真实目录（例如 NAS 上 /vol1/1000/sync 或 VPS 上 /srv/sync）
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space add \
  --name docs --root /srv/sync/docs

# 默认关闭删除传播（保护删除：误删会从服务端拉回）；如需传播删除加 --delete-propagation。
# 也可在添加时指定过滤 JSON（与桌面过滤字段一致）：
#   --filter-json '{"dot_files":true,"dot_dirs":true,"system":true,"temporary":true,"empty":false,"exclude":["node_modules"]}'

sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server client invite \
  --space docs --device office-pc --server-addr 203.0.113.10:8443 --out /tmp/office-pc.json
# 安全地把 /tmp/office-pc.json 交给该台电脑（0400/0600 权限），在桌面端导入注册文件。
```

同一台服务器有公网、内网或 Tailscale 等多个可达 IP 时，可在签发时写入额外候选地址（服务端需监听 `0.0.0.0` 或覆盖这些网卡地址）：

```sh
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server client invite \
  --space docs --device office-pc \
  --server-addr 192.168.1.50:8443 --server-addrs 203.0.113.10:8443,100.64.1.20:8443 \
  --out /tmp/office-pc.json
```

客户端在主地址不可达时自动尝试候选地址；运行中的连续任务在断线重连时会重新读取该 bundle 文件，因此直接修改文件里的 `server_addr` / `server_addrs` 也会生效，无需重启客户端。本地同步基线、游标与待上传队列按“CA 指纹 + `space_id`”识别，同一服务器换 IP 不会分裂本地 Space；若把 bundle 换成另一台服务器（CA 不同）或另一个 Space，则使用独立 Space 键，旧服务器的队列不会被发送到新服务器。

### 修改已创建 Space 的删除策略（无需重建、无需重启服务）

`hoping-sync-server` 支持运行中直接修改 Space 的删除策略：

```sh
# 查看当前策略（delete=protect 为默认保护删除，delete=propagate 为传播删除）
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space list

# 改为传播删除：客户端删除自己未改动的文件时移入回收目录并同步删除给其他客户端
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy propagate

# 改回保护删除：客户端误删本地文件时由服务端拉回恢复
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy protect

# 如果跑在 Docker 容器中（在容器内执行，无需重启容器）：
docker exec hoping-sync-server /usr/local/bin/hoping-sync-server --data-dir /data space set-policy --name docs --policy propagate
```

生效与安全语义：

- **立即生效、无需重启**：只更新 `spaces.delete_propagation` 字段。运行中的 `serve` 每轮处理客户端同步批次时都会重新从 SQLite 读取 Space 配置（跨进程 WAL 读取已提交事务），因此下一轮客户端同步（包括 outbox 中排队尚未提交的删除请求）立即按新策略裁决。客户端无需重新导入注册文件，本机 `client_id`、游标与基线全部保持不变。
- **不动现有文件**：切换策略本身不扫描、不移动、不删除任何现有文件，也不改变 `head_rev` 或版本日志。服务端 `space set-policy` 会打印 `旧策略 → 新策略`；重复设置为相同策略会提示无需修改并返回成功（幂等）。
- **两档策略含义**：
  - `protect`（保护删除，默认）：客户端 A 删除本地文件并同步时，服务端拒绝该删除（`pull_server`），客户端下一轮把服务端文件拉回本地（本地已删文件相当于恢复）。删除和修改同时发生时修改优先。
  - `propagate`（传播删除）：客户端 A 删除自己未改动的文件时，服务端把该文件原子移入服务端 `.hoping-sync-trash/<批次目录>/<原路径>` 回收目录（**可找回，不是物理抹除**），并写入墓碑删除事件。其他客户端同步时，把自己未改动的本地副本也移入各自本机 `.hoping-sync-trash/`；若另一端在删除前已修改过该文件（内容不同于删除方基线），修改优先，文件保留并恢复给删除方，不会被删掉。
  - **回收目录保留期**：服务端 `.hoping-sync-trash` 中的文件保留 `tombstone_ttl_secs`（默认 30 天），之后由服务端的每小时维护任务删除，因此“可找回”只在这个期限之内成立。需要恢复误删文件请在此期限内从回收目录复制出来。回收目录按批次（一次删除提交一个目录）清理，保留期目前只能改数据库 `spaces.tombstone_ttl_secs` 字段、没有配置项。客户端本机的 `.hoping-sync-trash` 目前不会自动清理。
  - 补充边界：`delete_propagation` 裁决的是**客户端通过协议上报的删除请求**。如果管理员直接在服务端根目录（如 NAS SMB）外部物理删除文件，服务端 watcher 会将其视为中心目录的权威变更广播墓碑；各客户端拉取时同样先把本地未改动副本移入本机回收目录而非直接抹掉。
- **策略集中管理**：删除策略由 Space 在服务端统一保存，所有客户端遵循同一份配置，事后改这一处即可全端生效，不存在各端策略不一致互相恢复文件的问题。

## 3. 方式二：Docker / Docker Compose

### 构建镜像（支持多架构 buildx）

仓库根目录的 `Dockerfile`（位于 `packaging/server/Dockerfile`）采用 `rust:1-alpine` 多阶段构建，产出静态 musl 二进制，运行在精简 `alpine` 运行时中。构建上下文通过根目录 `.dockerignore` 排除了 `target/`、`dist/` 和 `.git/`。

```sh
# 本机架构构建
docker build -f packaging/server/Dockerfile -t hoping-sync-server:latest .

# 多架构构建并推送（每个平台在对应基础镜像内原生编译，无需手配交叉 C 链）
docker buildx build --platform linux/amd64,linux/arm64 \
  -f packaging/server/Dockerfile -t <你的镜像仓库>/hoping-sync-server:latest --push .
```

### 使用 Compose

参考 `packaging/server/docker-compose.yml`（复制到部署目录修改 volume 映射后 `docker compose up -d --build`）：

- `/data` 保存 `server.toml`、`server.sqlite3`、CA 证书，属于**必须持久化**的卷。
- 业务同步目录用 volume 映射进容器（例如 `- /vol1/1000/docs:/srv/sync/docs`），`space add --root` 时填**容器内路径** `/srv/sync/docs`：

```sh
docker exec hoping-sync-server hoping-sync-server --data-dir /data space add --name docs --root /srv/sync/docs
docker exec hoping-sync-server hoping-sync-server --data-dir /data client invite --space docs --device pc1 --server-addr <NAS或VPS地址>:8443 --out /tmp/pc1.json
# 把容器内生成的注册文件拷出：docker cp hoping-sync-server:/tmp/pc1.json ./pc1.json
```

注意：

- 若容器以非 root 运行（`docker run --user` 或 compose `user:`），请确保容器内 `/data` 和映射的同步目录对该 UID 可写；默认 `init` 会将私钥权限设为 `0600`。
- `stop`/`down` 默认发送 `SIGTERM`，入口脚本使用 `exec` 让服务端进程直接作为 PID 1 接收信号并优雅停机。
- 容器重启后在线客户端自动断线重连；服务端启动会先做目录核对，覆盖容器停机期间的外部直写变更。

## 4. 配置与运行参数

`server.toml` 位于数据目录，字段如下：

```toml
listen = "0.0.0.0:8443"
durability_strict = false
```

- `listen`：`serve` 默认读取该地址；命令行 `serve --bind 127.0.0.1:9443` 可临时覆盖（例如只监听本机 Tailscale 网卡或配合反向代理/隧道）。
- `durability_strict`：`true` 使用 SQLite `synchronous=FULL`（每个事务额外 fsync，抗断电更强、写入吞吐略低）；默认 `false` 为 `synchronous=NORMAL`（WAL 下抗进程崩溃安全，断电由批次恢复日志与文件系统原子 rename 配合兜底）。

## 5. 数据一致性、备份与当前边界

- **多客户端并发**：服务端按 Space 短锁串行化提交、按路径 `entry_rev` 乐观并发检查、`processed_ops` 幂等去重，无跨整个网络传输的根目录 `flock`。
- **备份**：`/data` 目录中的 `server.sqlite3`（含 `-wal`/`-shm`）是活跃 SQLite 库，不要在高频写入时直接 `cp` 单文件。推荐停机后快照，或用 SQLite 在线备份命令（`sqlite3 server.sqlite3 ".backup '/备份路径/server-backup.sqlite3'"`）并同时备份 `server.toml`、`ca.pem`、`ca-key.pem`、`server.pem`、`server-key.pem` 与各 Space 数据目录。只恢复数据库而丢失数据目录密钥/文件会导致哈希或 TLS 信任不一致。
- **安全边界**：新引擎同步目录要求普通文件，遇到符号链接会报错提示（保护重定向）；路径严格拒绝 `..`、内部 `.hoping-sync-` 前缀、Windows 保留名及大小写/NFC 冲突。令牌目前通过 TLS 加密通道提交而非独立 mTLS 客户端证书（列入后续加固项）。
- **覆盖历史版本与空间膨胀（重要）**：引擎**覆盖文件时不写 `.hoping-sync-versions/`**（直接原子 rename 替换，不保留历史版本副本）。新引擎保留的额外副本只有「冲突副本」（保留两份）和 `.hoping-sync-trash/` 回收目录。此外，**目前没有后台垃圾清理任务**：`spaces.tombstone_ttl_secs`（默认 30 天）只是预留字段，墓碑行、`changes` 版本日志、`processed_ops` 幂等记录以及服务端/客户端的 `.hoping-sync-trash` 都会持续累积；`file_blocks` 叶哈希缓存只在服务端启动时清理孤儿项。请定期监控磁盘空间，并在所有客户端暂停、服务端停机后手工清理过期回收目录；重要数据请另行独立备份，不能只依赖回收目录。

## 6. 自动化测试

```sh
# Python 打包/安装脚本测试（包含：确定性归档 sha256、篡改拒绝、dry-run 零副作用、
# 真实沙箱安装与升级保留 CA、systemd 渲染、入口脚本透传、真实进程 SIGTERM 退出码 0）
python3 scripts/test_package_server.py

# Rust 全工作区测试与严格 clippy
cargo test --workspace --locked
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings

# 真实二进制端到端冒烟（TLS、多流、SMB 外部写入、本地事件唤醒、SIGTERM 退出码、重启补扫）
cargo build --locked -p hoping-sync-server
cargo build --locked -p hoping-sync-client --no-default-features
python3 scripts/smoke_server_e2e.py
```

## 7. GitHub Actions CI

仓库包含 `.github/workflows/server-ci.yml`（推送到 `main` 或 `feat/**`、PR 到 `main` 或手动触发；纯 `docs/**` 或 `**.md` 改动通过 `paths-ignore` 跳过），包含三个独立 job。最近一次全绿运行：<https://github.com/htmambo/hoping-sync/actions/runs/51266478149>。

- **`rust-tests`（`ubuntu-24.04`）**：安装 Tauri Linux 构建依赖并运行 `check_environment.py` 本机自检。依次跑全工作区 `cargo test --workspace --all-targets`、双模式严格 clippy（含 `--no-default-features`）、桌面打包 dry-run、`test_package_server.py` 和 `test_check_environment.py`，最后构建无头客户端并运行 `scripts/smoke_server_e2e.py` 真实二进制冒烟（覆盖内置引擎的 TLS 传输、断点续传与删除同步）。
- **`musl-release`（`ubuntu-24.04`）**：安装 `musl-tools` 并设置 `CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=x86_64-linux-musl-gcc` 与 `CC_x86_64_unknown_linux_musl`，真实编译 `x86_64-unknown-linux-musl` 静态服务端二进制；用 `readelf -l` 断言无 `INTERP` 动态加载段、直接在本机执行二进制，再用 `package_server.py` 打包并 `--verify`、解包后用 `install.sh --no-systemd` 做沙箱安装，最后上传 7 天有效期的 CI 构建产物。
- **`docker-e2e`（`ubuntu-24.04`）**：构建无头 Linux 测试客户端，通过 `docker buildx build --load` 实际构建 `packaging/server/Dockerfile` musl 镜像（启用 `CARGO_PROFILE_RELEASE_STRIP=symbols` 裁剪符号）；拷出镜像内二进制用 `readelf` 检查无 `INTERP` 动态加载段且 `file` 匹配 `static-pie linked`/`statically linked`（Alpine 新工具链默认生成静态 PIE，描述文本与旧版非 PIE 略有差异），再运行 `scripts/smoke_server_container.py`：验证容器映射端口供宿主机客户端同步、写入落盘到宿主机 bind mount、宿主机直接改 bind mount 触发容器内 watcher 推送给在线客户端、`docker stop` 后 `State.ExitCode == 0`（PID 1 收到 SIGTERM 优雅退出）以及容器重启后 `/data` 卷 CA/数据库保持不变。

`scripts/smoke_server_container.py` 需在原生 Linux Docker 上运行（依赖宿主机对 bind mount 写入触发容器内 inotify；macOS Docker Desktop 的文件共享层对 inotify 传播有限制）。

**CI 未覆盖的部署路径**：CI 的 musl 原生交叉 job 只构建 **x86_64**（Docker job 在 amd64 runner 上构建本机 `amd64` 镜像 `--load`，未做 `--push`）。`package.py` / `package_server.py --musl-both` 的 **aarch64 musl 交叉编译**、Docker `buildx --platform linux/amd64,linux/arm64 --push` 多架构构建推送、ARM64 真机运行以及 `--no-systemd` 在部分非 systemd NAS 发行版上的自启动集成尚未在 CI 或实机跑通；在这些环境首次部署时建议先按本指南在目标设备本地验证一次。
