# 环境需求

本文记录多端同步的运行、NAS / 服务器和构建环境要求。新增平台或外部命令时，应同时更新本文和 `scripts/check_environment.py`，注明最低版本、查找路径、必需或可选状态及检查方法。

项目有两条独立的同步技术栈，环境要求完全不同：

- **旧 rsync / NAS Agent 引擎**：「单向补传」（本机 → 远端、远端 → 本机、本地复制）与「双向同步」。依赖 rsync（NAS 模式另需 OpenSSH 与 NAS Agent）。
- **自研服务器同步引擎**：「服务器同步」。客户端是纯 Rust 引擎直连 `hoping-sync-server`（TLS 1.3 over TCP），客户端不需要 rsync、OpenSSH 或 MSYS2；服务端运行在 Linux（NAS、VPS 或其他 Linux 主机）上。

## 一、本机运行环境（按模式区分）

### 1. rsync（仅旧模式必需；服务器同步模式不需要）

旧「本地复制」「本机 → 远端 / 远端 → 本机」和「双向同步」都会调用 rsync。本机需要 **rsync 3.2.7 或更高版本**；NAS 双向模式的 NAS 端也需满足相同版本要求。

应用使用 `--secluded-args`、`--outbuf=L`、`--from0`、`--files-from`、`--partial`、`--compress`、`--skip-compress` 等参数。`--secluded-args` 名称由 [rsync 3.2.7](https://download.samba.org/pub/rsync/NEWS) 开始提供。macOS 自带的 `openrsync` 或仅兼容 rsync 2.6.9 的命令不满足要求。

| 系统 | 客户端查找顺序 |
| --- | --- |
| Linux | `/usr/bin/rsync`、`/usr/local/bin/rsync`、`PATH` 中的 `rsync` |
| macOS | `/opt/homebrew/bin/rsync`、`/usr/local/bin/rsync`、`PATH` 中的 `rsync` |
| Windows | `C:\msys64\usr\bin\rsync.exe` |

macOS 可通过 `brew install rsync` 安装，详细步骤见 [常见问题](FAQ.md)。Windows 旧模式通过 MSYS2 安装。**只用「服务器同步」模式的 Windows 客户端不需要 MSYS2**（Windows 桌面实机尚未验证）。不要依赖 macOS 自带的 `/usr/bin/rsync`。

### 2. OpenSSH（仅旧 NAS 模式必需；服务器同步模式不需要）

仅旧 NAS 任务需要 OpenSSH 客户端；纯本机任务和服务器同步任务不需要。Linux 和 macOS 固定调用 `/usr/bin/ssh`，Windows 固定调用 `C:\msys64\usr\bin\ssh.exe`。

旧 NAS 后台自动同步和 Windows NAS 连接需要密钥免交互认证。客户端使用 `-F /dev/null`，不会读取 `~/.ssh/config` 中的别名、端口或 `IdentityFile`。Linux 的可选图形密码助手为 `/usr/bin/ksshaskpass`。

服务器同步模式在客户端侧不建立任何 SSH 连接，使用 TLS 1.3 + CA 钉住 + `hs1_...` 访问令牌认证。

### 3. 本机文件系统与目录要求

- **共同规则**：同步根目录必须是已存在的真实目录，不能经过符号链接，任务目录不能相同或互相包含。参与扫描的符号链接、特殊文件（FIFO/设备等）或跨设备边界会报错中止，可先通过过滤规则排除。
- **旧双向模式**：文件系统需支持硬链接和原子重命名（用于旧版历史归档与原子替换）。
- **服务器同步模式**：依赖原子重命名（`rename` 提交暂存文件）和普通文件读写；同目录下临时 `.part` 文件与目标文件必须在**同一文件系统**内（默认都在 Space 根目录内，满足同文件系统条件）。服务端建议在支持稀疏文件（sparse file）或快速 `set_len` 的 Linux 文件系统（ext4、btrfs、xfs、zfs 等）上运行，差分/续传暂存不会产生无谓的全文件零块写入；NAS 外挂常见 SMB 共享底层同样是 Linux 本地文件系统。目录监听在 Linux 上使用 inotify（`notify` crate），大量文件/深层目录需留意 `/proc/sys/fs/inotify/max_user_watches`。
- 两端路径组件均需满足跨平台安全约束（新引擎在两端统一执行更严格的路径校验：拒绝 `..`、反斜杠、冒号、控制字符、`.hoping-sync-` 内部前缀、Windows 保留名、单组件超 255 字节，并按 NFC + 小写路径规范化拒绝大小写/Unicode 规范化冲突）。新引擎路径安全检查使用逐组件 `symlink_metadata` 拒绝符号链接（**不依赖 Linux `openat2`**，因此不要求特定新内核版本）。

## 二、NAS 环境（旧 NAS Agent 模式）

旧 NAS 双向任务使用 `hoping-sync-agent`，支持 **Linux x86_64 和 aarch64**。NAS 端需要：

- OpenSSH 服务，允许任务账号通过密钥免交互登录；
- rsync 3.2.7 或更高版本；
- `/usr/bin/bash`；
- GNU coreutils 和 GNU findutils；
- util-linux 提供的 `flock` 和 `setsid`；
- 可选：小文件打包需要 `tar`，大文件分块需要 GNU coreutils 的 `split`；两项默认关闭；
- Linux inotify，以及支持硬链接和原子重命名的文件系统。

这些命令必须能在非交互 SSH 会话中使用。账号需有可写且允许执行程序的家目录，以及同步目录的读、写和进入权限。Agent 安装到 `~/.local/bin/hoping-sync-agent`，状态库和日志位于 `~/.local/state/hoping-sync-agent/`；设置 `XDG_STATE_HOME` 时使用该目录下的 `hoping-sync-agent/`。

## 三、运行 `hoping-sync-server` 的服务器环境（NAS / VPS / 独立 Linux 主机）

- **系统与架构**：Linux；发布目标为 x86_64（静态 `x86_64-unknown-linux-musl` 已在 CI 构建、沙箱安装和真实同步验证）。`aarch64-unknown-linux-musl` 目标代码和打包参数已支持，但交叉编译和 ARM64 真机运行尚未在 CI/实机验证。
- **二进制自包含**：静态 musl 包或本机 musl 构建不依赖系统 glibc、OpenSSL、rsync 或 OpenSSH，也不链接 GTK/WebKit/Tauri。服务端自己监听 TCP（默认 `0.0.0.0:8443`，配置项 `listen` 或 `serve --bind` 覆盖），防火墙/安全组只需放行 **TCP 8443**（UDP / QUIC 未使用）。
- **权限与运行用户**：对 Space 根目录及子目录有读、写、进入、创建和 `rename` 权限；对 `--data-dir` 有读写权限（默认 `/var/lib/hoping-sync-server`，`0700`）。若要让 SMB 外部直写与 `hoping-sync-server` 进程互相看到变更，两者操作的是同一真实目录即可（无需同一 UID，但需目录权限允许且文件属主不阻碍重命名/回收移动）。
- **systemd / Docker**：systemd 单元模板默认使用 `ProtectSystem=full`（只把 `/usr`、`/boot`、`/etc` 挂成只读）和 `PrivateTmp=yes`，`/srv`、`/var/lib`、`/vol1` 等常规数据路径默认可写，暂存文件又都在 Space 目录内（不依赖 `/tmp`），因此默认模板无需额外配置 `ReadWritePaths`。只有当你按单元注释自行 override 成更严格的 `ProtectSystem=strict` 时，才需要加上 `ReadWritePaths=<data_dir> <space_root>...`。Docker 部署把数据目录映射到 `/data`、业务目录单独 bind mount/volume，见 [服务端部署指南](SERVER_DEPLOY.md)。
- **网络拓扑**：支持 VPS 公网直连、内网直连，或 NAS 无公网 IP 时通过 Tailscale / ZeroTier 组网 IP 连接（客户端只主动拨出 TCP/TLS 连接）。公网 VPS 建议在安全组限制来源 IP 并妥善保管 bundle。

## 四、构建与打包环境

通用要求：

- Python 3.10 或更高版本（运行 `package.py`、`package_server.py`、`check_environment.py` 与冒烟测试脚本）；
- Rust stable、Cargo 和对应目标架构的 Rust target（仓库 `Cargo.lock` 已锁定依赖；CI 使用 stable，当前 1.100.x，代码同时保持与本机 1.96 工具链兼容写法）；
- Tauri CLI 2.13 或更高的 2.x 版本（仅桌面 GUI 打包需要；无头客户端与服务端编译不需要）；未安装时 `package.py` 通过 `npx` 获取 `@tauri-apps/cli@2.13.1`；
- 桌面打包需要仓库 `agent/prebuilt/` 中版本、协议和 SHA-256 与源码匹配的两份 Linux Agent（`package.py` 会校验 `hoping-sync-client`、`hoping-sync-server`、`hoping-sync-agent` 三包版本一致）。

平台要求：

- Linux 桌面 GUI：GTK3、WebKitGTK 4.1、AppIndicator 及对应开发库；不同包格式还需要 `makepkg` 等各自打包工具。旧 NAS 功能运行另需 rsync 与 OpenSSH。
- Linux 无头客户端 / 服务端 / 核心库：只需 Rust 与基础 C 编译链（构建 SQLite/ring），无需 GTK/WebKit/rsync。musl 交叉构建还需目标 musl C 编译器（如 `musl-tools` / `x86_64-linux-musl-gcc`）。
- macOS：Xcode 和 Command Line Tools（`xcode-select --install`）。本机 macOS 测试若遇到 `TMPDIR` 符号链接问题，把 `TMPDIR` 设为真实路径后再跑 `cargo test`。
- Windows：MSVC Rust 工具链和 Visual Studio C++ 构建工具。仅当使用旧 rsync/NAS 功能时运行期需要 MSYS2；仅服务器同步模式不需要 MSYS2（未实机验证）。

构建与打包命令：

```sh
# 桌面 GUI 安装包
python3 scripts/package.py --dry-run
python3 scripts/package.py

# 服务端独立包（支持 --dry-run、--verify、--musl-both、--bin、--out-dir）
python3 scripts/package_server.py --dry-run
python3 scripts/package_server.py --out-dir dist/server

# 无头客户端（不依赖 WebKit/GTK）
cargo build --locked -p hoping-sync-client --no-default-features
```

## 五、环境检查脚本

`scripts/check_environment.py` 只执行版本查询、命令查找、TCP 连接测试以及 SSH 端的只读检查，不安装软件、不修改配置，也不写入本机、NAS 或服务端文件。

仅检查本机旧模式 rsync（可加 OpenSSH 提示）：

```sh
python3 scripts/check_environment.py
```

同时检查旧 NAS 的 SSH 免交互、rsync 与目录权限（参数与旧任务中的地址、SSH 用户和端口保持一致）：

```sh
python3 scripts/check_environment.py --nas 192.168.50.50 --user hoping --port 22
python3 scripts/check_environment.py \
  --nas 192.168.50.50 --user hoping --port 22 \
  --path '/vol1/1000/我的文档'
```

检查「服务器同步」模式的服务端 TCP 端口连通（`HOST` 不带端口时默认 `8443`，IPv6 写作 `[::1]:8443`）：

```sh
python3 scripts/check_environment.py --server 203.0.113.10:8443
python3 scripts/check_environment.py --server 100.64.1.5          # 默认 8443
```

`--server` 注意事项：

- 与 `--nas` **互斥**（同时传会参数报错退出码 `2`）；`--path` 仅用于 `--nas`。
- 成功返回 `0`，连不上返回 `1`（输出 `[失败] 服务器高速同步 TCP 连通`），不会继续执行 rsync / OpenSSH 检查。
- 它**只测试 TCP 三次握手能否连通**，不验证 TLS 证书或令牌；TLS 证书/令牌验证在客户端 `hoping-sync-client sync-once` 或桌面端只读预览时完成。服务端磁盘空间与回收目录状态请在服务端侧检查。

Windows 可用 `py -3 scripts/check_environment.py`。脚本输出每项检查的实际路径、版本或错误；任一必需检查失败时退出码为 `1`，全部通过时为 `0`（参数错误为 `2`）。NAS 检查使用 `BatchMode=yes`，不会弹出密码提示，也不会自动接受未信任的主机密钥。脚本自身的自动化测试为 `python3 scripts/test_check_environment.py`。
