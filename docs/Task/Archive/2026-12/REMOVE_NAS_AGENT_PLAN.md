# 移除 NAS Agent，仅保留 sync-server

## 目标
移除旧 NAS Agent/SSH/rsync 双向同步方案，保留 sync-server 桌面端、无头客户端及服务端。

## 范围
删除 Agent crate、双向 SSH/rsync 客户端实现、预编译 Agent 和比较压测脚本。移除 agent CLI 与构建/打包依赖。更新 README 与 Docker 构建上下文。

## 假设
sync-server 现有 GUI、headless 命令、打包入口和服务端功能均需保留。历史任务归档作为历史记录保留。

## 风险
Cargo workspace/lockfile、打包校验、Docker build context 仍可能引用 Agent。确认 clean 构建及入口帮助中无 agent 命令。

## 步骤
1. 移除 Rust 模块、命令和依赖，清理 Agent 源码与产物。
2. 更新构建、打包、Docker、README 和跟踪记录。
3. 运行格式、工作区构建/测试、打包 dry-run 与全仓引用检查。
4. 记录验证结果并归档计划。

## 验收
- 客户端和服务端无 agent crate 依赖，构建不再内嵌 Agent。
- 客户端帮助仅提供 sync-server 相关同步命令。
- 桌面与 headless 构建、服务端测试和打包入口通过。
- 活跃代码、构建及使用说明中无旧 Agent 同步路径引用。

## 评审
coding-bridge review_plan/review_code 工具在本会话不可用，采用本地检查。

## 结果

- 2026-12-25 完成。移除 Agent crate、预编译二进制、双向 SSH/rsync 实现、CLI 子命令、比较压测脚本及其构建/打包依赖。README 和服务端 Docker 构建上下文已同步清理。
- 验收通过：工作区集成测试（含桌面任务与真实本地服务端）全部通过；客户端工作区构建/检查、桌面打包 dry-run、headless 帮助、修改 Rust 文件格式检查和 git diff --check 通过。
- 全工作区 cargo fmt --all -- --check 报告多个未改动文件的既有格式差异；修改的 src/headless.rs 与 build.rs 已独立通过 rustfmt 检查。
- Clippy 严格检查被 crates/client-engine/src/lib.rs:2495 既有的 question_mark lint 阻止。未修改该同步逻辑。
- 首次在受限环境执行工作区测试时，本地套接字权限导致三个 GUI 集成测试失败。获准在扩展权限下重跑后全部通过。
- coding-bridge review_plan/review_code 在本会话不可用，未获得外部评审 verdict。

## 实施记录

- 2026-12-25 已确认 agent-preview、agent-sync-once、agent-run 是唯一 Agent 产品入口。GUI 当前只使用 ClientEngine。
- 实施已完成，所有验收项已核对。
