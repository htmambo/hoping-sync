# 环境需求

本文记录当前自研内置「双向同步」模式的客户端、服务端、网络与构建环境要求。新增平台或运行依赖时，应同时更新本文和 `scripts/check_environment.py`。

## 一、运行模式与外部依赖

当前桌面端只有「双向同步」模式，无头 CLI 也只有内置引擎子命令（`init` / `status` / `sync-once` / `run` / `protocol-version`）。客户端与服务端均使用纯 Rust 实现网络、哈希、存储和文件落盘，运行时不调用外部同步或远程登录命令行工具。

## 二、客户端运行环境

- **操作系统**：Linux、macOS、Windows 桌面环境（Tauri 2 GUI）。Windows 客户端实机验证尚未完成；Linux 与 macOS 已做桌面运行验证。
- **无头客户端**：支持 Linux（以及能编译 tokio/rustls 的目标平台），不链接 GTK/WebKit/Tauri。
- **网络**：客户端只需主动拨出到服务端 **TCP 端口**（默认 `8443`）的能力，无需入站端口、无需公网 IP。支持公网直连、内网直连或 Tailscale / ZeroTier 等虚拟组网 IP。
- **加密与信任**：内置 TLS 1.3（Rustls），客户端只信任注册文件中的私有 CA（`ca_pem`）。注册文件含明文令牌，存放路径所在目录需可被当前用户读取，建议文件权限 `0600`。
- **本机目录要求**：
  - 必须选择已存在的普通真实目录；不能是符号链接，不能是文件系统根目录。
  - 本机目录与已保存的其他双向任务本机目录不能相同或互相包含（应用保存时会校验）。
  - 暂存目录（`.hoping-sync-stage/`）与回收目录（`.hoping-sync-trash/`）创建在同步根目录内，需与目标文件在同一文件系统以支持原子重命名。
  - 参与同步的文件须为普通文件；符号链接、特殊文件、`..`、保留名及大小写/NFC 冲突路径会被拒绝。
- **监听**：客户端本地目录监听在 Linux 使用 inotify。目录或文件数量特别大时需留意 `/proc/sys/fs/inotify/max_user_watches`；监听失败不会替代每轮扫描差分，但会影响唤醒延迟。

## 三、服务端运行环境（NAS / VPS / 独立 Linux 主机）

- **操作系统与内核**：Linux，依赖 inotify 做 Space 外部目录监听；服务端不支持 Windows/macOS 原生运行（macOS 仅用于本机开发测试）。
- **文件系统**：Space 根目录必须是已存在、非根目录的真实目录（`space add` 时记录 `dev:ino`）。要求支持原子 `rename` 与普通文件读写；建议支持稀疏文件（如 ext4、btrfs、xfs、zfs），避免差分/续传暂存产生额外零块写入。SMB 共享映射到本机目录后底层仍需满足原子 rename 与权限要求。
- **二进制形态**：静态 musl 包自包含运行，不依赖图形库；监听地址由 `server.toml` 的 `listen` 或 `serve --bind` 指定（默认 `0.0.0.0:8443`）。防火墙与安全组只需放行 **TCP 8443**。
- **权限与目录**：
  - 数据目录默认 `/var/lib/hoping-sync-server`（权限 `0700`），保存 `server.toml`、`server.sqlite3`（WAL）、CA 与服务器证书。
  - 运行用户对数据目录和各 Space 根目录需有读、写、进入与创建/重命名权限；非 root 运行（`--user` 或容器 `--user`）时需提前确认 Space 目录属主与权限。
  - `ca-key.pem`、客户端令牌与 bundle 文件需保密。
- **长期磁盘空间**：墓碑、`changes`、`processed_ops` 与回收目录暂无后台 GC，需预留增长空间并定期手工维护（见 [部署指南](SERVER_DEPLOY.md)）。

## 四、构建、打包与测试环境

通用要求：

- Python 3.10 或更高版本（`package.py`、`package_server.py`、`check_environment.py` 与冒烟脚本）。
- Rust stable、Cargo 和对应目标架构的 Rust target（`Cargo.lock` 已锁定依赖）。交叉编译含 C 代码依赖（ring、SQLite）时需对应目标架构的 C 编译器/linker（如 musl 交叉构建配置 `CARGO_TARGET_*_LINKER` 与 `CC_*`）。
- Tauri CLI 2.13 或更高的 2.x 版本（仅桌面 GUI 打包需要；`package.py` 未找到 `cargo tauri`/`tauri` 时会通过 `npx` 调用 `@tauri-apps/cli@2.13.1`）。
- `scripts/package.py` 校验 `hoping-sync-client`、`hoping-sync-server` 与 `tauri.conf.json` 的版本号一致。

平台要求：

- **Linux 桌面 GUI**：GTK3、WebKitGTK 4.1、AppIndicator 及对应开发库；`pacman` 包还需 base-devel / `makepkg`。只使用内置双向同步模式运行时也无需额外同步工具包。
- **Linux 无头客户端 / 服务端 / 核心库**：只需 Rust 与基础 C 编译链（用于 SQLite/ring），不需要 GTK/WebKit/Tauri。
- **macOS**：Xcode 和 Command Line Tools（`xcode-select --install`）。运行测试若遇到 `TMPDIR` 符号链接导致真实路径校验失败，把 `TMPDIR` 指向真实路径。
- **Windows**：MSVC Rust 工具链与 Visual Studio C++ 构建工具。桌面客户端实机运行尚未验证。

构建与打包命令：

```sh
# 桌面 GUI 安装包（dry-run 只检查平台、Rust 目标与版本一致性）
python3 scripts/package.py --dry-run
python3 scripts/package.py

# 服务端独立包
python3 scripts/package_server.py --dry-run
python3 scripts/package_server.py --out-dir dist/server

# 无头客户端（不链接 GTK/WebKit/Tauri）
cargo build --locked -p hoping-sync-client --no-default-features
```

## 五、环境检查脚本

`scripts/check_environment.py` 是只读脚本，不安装软件、不修改配置、不写文件，支持以下两种用法：

1. 不带参数：输出本机系统与架构信息，提示内置双向同步无需外部命令行工具并返回 `0`（平台不受支持时退出码非 0）。
2. 加 `--server HOST:PORT`：测试服务端 TCP 端口连通性（`HOST` 不带端口时默认 `8443`；IPv6 写作 `[::1]:8443`）：

   ```sh
   python3 scripts/check_environment.py --server 203.0.113.10:8443
   python3 scripts/check_environment.py --server 100.64.1.5          # 默认 8443
   python3 scripts/check_environment.py --server '[::1]:8443'
   ```

注意事项：

- 端口不在 `1–65535` 或地址格式非法时参数报错，退出码为 `2`；TCP 连接超时 5 秒，连不上时退出码为 `1` 并输出 `[失败] 双向同步服务端 TCP 连通`。
- `--server` **只测试 TCP 三次握手**，不验证 TLS 证书或令牌；CA 与令牌正确性在桌面端只读预览或 `hoping-sync-client sync-once` 时校验。
- Windows 可用 `py -3 scripts/check_environment.py`。脚本自身的自动化测试为 `python3 scripts/test_check_environment.py`。
