# 环境需求

本文记录多端同步的运行、NAS 和构建环境要求。新增平台或外部命令时，应同时更新本文和 `scripts/check_environment.py`，注明最低版本、查找路径、必需或可选状态及检查方法。

## 本机运行环境

### rsync

本地复制和 NAS 传输都会调用 rsync。本机需要 **rsync 3.2.7 或更高版本**；NAS 模式的 NAS 端也需满足相同版本要求。

应用使用 `--secluded-args`、`--outbuf=L`、`--from0`、`--files-from`、`--partial`、`--compress`、`--skip-compress` 等参数。`--secluded-args` 名称由 [rsync 3.2.7](https://download.samba.org/pub/rsync/NEWS) 开始提供。macOS 自带的 `openrsync` 或仅兼容 rsync 2.6.9 的命令不满足要求。

| 系统 | 客户端查找顺序 |
| --- | --- |
| Linux | `/usr/bin/rsync`、`/usr/local/bin/rsync`、`PATH` 中的 `rsync` |
| macOS | `/opt/homebrew/bin/rsync`、`/usr/local/bin/rsync`、`PATH` 中的 `rsync` |
| Windows | `C:\msys64\usr\bin\rsync.exe` |

macOS 可通过 `brew install rsync` 安装，详细步骤见 [常见问题](FAQ.md)。Windows 通过 MSYS2 安装。不要依赖 macOS 自带的 `/usr/bin/rsync`。

### OpenSSH

仅 NAS 任务需要 OpenSSH 客户端；纯本机任务不需要。Linux 和 macOS 固定调用 `/usr/bin/ssh`，Windows 固定调用 `C:\msys64\usr\bin\ssh.exe`。

后台自动同步和 Windows NAS 连接需要密钥免交互认证。客户端使用 `-F /dev/null`，不会读取 `~/.ssh/config` 中的别名、端口或 `IdentityFile`。Linux 的可选图形密码助手为 `/usr/bin/ksshaskpass`。

### 文件系统

本机双向同步目录需支持硬链接和原子重命名。扫描根目录不能经过符号链接，任务目录不能相同或互相包含。参与扫描的符号链接、特殊文件和跨设备目录会使该轮同步中止，可先通过任务过滤规则排除。

## NAS 环境

双向 NAS Agent 目前支持 **Linux x86_64 和 aarch64**。NAS 端需要：

- OpenSSH 服务，允许任务账号通过密钥免交互登录；
- rsync 3.2.7 或更高版本；
- `/usr/bin/bash`；
- GNU coreutils 和 GNU findutils；
- util-linux 提供的 `flock` 和 `setsid`；
- 可选：小文件打包需要 `tar`，大文件分块需要 GNU coreutils 的 `split`；两项默认关闭；
- Linux inotify，以及支持硬链接和原子重命名的文件系统。

这些命令必须能在非交互 SSH 会话中使用。账号需有可写且允许执行程序的家目录，以及同步目录的读、写和进入权限。Agent 安装到 `~/.local/bin/hoping-sync-agent`，状态库和日志位于 `~/.local/state/hoping-sync-agent/`；设置 `XDG_STATE_HOME` 时使用该目录下的 `hoping-sync-agent/`。

## 构建与打包环境

通用要求：

- Python 3.10 或更高版本；
- Rust stable、Cargo 和对应本机架构的 Rust 目标；
- Tauri CLI 2.13 或更高的 2.x 版本；未安装时打包脚本通过 `npx` 获取 `@tauri-apps/cli@2.13.1`；
- 仓库 `agent/prebuilt/` 中版本、协议和 SHA-256 与源码匹配的两份 Linux Agent。

平台要求：

- Linux：GTK3、WebKitGTK 4.1、AppIndicator 及对应开发库；不同包格式还需要 `makepkg` 等各自打包工具。
- macOS：Xcode 和 Command Line Tools。Homebrew 从源码安装运行依赖时也需要 Command Line Tools，可运行 `xcode-select --install`。
- Windows：MSVC Rust 工具链和 Visual Studio C++ 构建工具；MSYS2 提供运行所需的 rsync 和 OpenSSH。

打包使用：

```sh
python3 scripts/package.py --dry-run
python3 scripts/package.py
```

## 环境检查脚本

检查脚本只执行版本查询、命令查找以及 SSH 端的只读检查，不安装软件、不修改配置，也不写入本机或 NAS 文件。

仅检查本机：

```sh
python3 scripts/check_environment.py
```

同时检查 NAS，参数与任务中的地址、SSH 用户和端口保持一致：

```sh
python3 scripts/check_environment.py --nas 192.168.50.50 --user hoping --port 22
```

如需检查 NAS 同步目录的读、写和进入权限，增加 `--path`：

```sh
python3 scripts/check_environment.py \
  --nas 192.168.50.50 --user hoping --port 22 \
  --path '/vol1/1000/我的文档'
```

Windows 使用 `py -3 scripts/check_environment.py`。脚本会输出每项检查的实际路径、版本或错误；任一必需检查失败时退出码为 `1`，全部通过时为 `0`。NAS 检查使用 `BatchMode=yes`，因此不会弹出密码提示，也不会接受尚未信任的主机密钥。
