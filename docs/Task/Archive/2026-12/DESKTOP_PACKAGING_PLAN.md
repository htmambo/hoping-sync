# 桌面应用自动打包

## 目标与范围

用一个脚本识别系统、Linux 发行版及 Rust 架构，按本机环境打包多端同步。覆盖 Debian、Ubuntu、Manjaro、macOS 和 Windows，提供预览与格式覆盖，补充构建说明。

## 假设和风险

- 在对应系统使用本机工具链构建，优先覆盖 x86_64、ARM64，并处理 Windows x86。通过 build.rs 的已有环境变量嵌入并复用 Linux x86_64 与 aarch64 两份静态 NAS Agent。按用户补充要求将已验证的产物放在仓库中，校验版本和摘要，避免旧文件混入。
- 衍生发行版通过 ID_LIKE 匹配，未知 Linux 使用 AppImage。系统库版本影响二进制兼容性。
- 本机为 Manjaro x86_64。其他平台通过选择逻辑和命令检查验证，记录未实测范围。

## 步骤与验收

1. 确认 Cargo 工作区、Tauri 资源、版本与本机打包工具。已完成。
2. 使用 Rust 1.100.1、Cargo.lock、musl 和 Clang 构建两份静态 Agent。x86_64 原生、aarch64 经 QEMU 验证 0.4.0 协议 1、监听、全量扫描和增量变更。打包前核对版本、协议与 SHA-256。固定 NAS 端脚本的 LF 换行。
3. 脚本使用 Tauri CLI 2.13.1。在 Manjaro x86_64 运行默认打包及格式覆盖，实际生成 pacman、DEB、RPM 和 AppImage。用 makepkg 生成安装包时交由 fakeroot 模拟所有权，解决构建容器内 chown 失败。四种包均解出客户端并逐字节核对两份 Agent，桌面文件校验通过。
4. 2026-12-21 完成。核对 README 命令和路径，25 组模拟平台选择与构建命令、错误输入、32 项工作区测试、Clippy、格式与差异检查通过。macOS、Windows 和 ARM 桌面实机构建，以及独立 NAS 和其他发行版的安装运行待实测。

## 评审记录

会话未提供 coding-bridge 的 review_plan 和 review_code，使用本地差异检查和回归测试。原 target/release 下旧 Agent 无法响应 --version，已重新构建，并单独提供双架构静态文件。保留 Tauri CLI 对 Cargo.toml 中 tauri-build 的等价声明，避免每次执行打包时改写清单。
