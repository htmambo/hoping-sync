# 服务端同步审查问题落地方案

状态：已完成（2026-12-28 归档）。修复与回归测试完成；独立审查经用户确认 coding-bridge 不可用后以本地验证证据替代，`systemd-analyze verify` 依赖 Linux CI 兜底

创建日期：2026-12-23

## 目标

根据 2026-12-23 提交审查结果，修复服务端发布脚本的可用性问题，清除提交格式问题，补齐回归测试和验证记录，使安装、升级、卸载、服务启动和 CI 质量门禁在支持的环境中具备可重复结果。

## 检测结论

### 必须修复

1. packaging/server/install.sh 在没有 systemctl 的环境中执行 --uninstall --no-systemd 时仍调用 systemctl disable --now，命令以 127 失败，二进制不会被删除。
2. install.sh 将 PREFIX 和 DATA_DIR 原样注入 systemd 模板。路径包含空格或 systemd 特殊字符时，生成的 ExecStart 会被错误拆词，服务安装可能成功但启动失败。

### 质量问题

3. git diff --check 报告 .github/workflows/server-ci.yml 行尾空格和 docs/Task/Archive/2026-12/SYNC_PERF_OPT_PLAN.md 文件末尾多余空行。
4. 当前会话未配置 coding-bridge 的 review_plan 和 review_code 工具，独立审查无法完成。实施后需要重新检查工具可用性，若仍不可用，保留本地审查和测试证据，并在交付记录中明确缺口。

### 已验证、无需重复改动

- 核心、服务端、协议、网络 crate 的单元测试通过。
- client-engine 网络集成测试 10 个通过。
- 真实二进制端到端冒烟测试通过，覆盖 TLS 多流同步、服务端外部变更推送、本地 watcher 上传和服务重启恢复。
- scripts/test_check_environment.py 和 scripts/test_package_server.py 在允许绑定本机临时端口的环境中通过。
- 顶层 hoping-sync-client 测试在当前 checkout 环境中因真实路径校验和端口沙箱限制失败。该失败与本次服务端发布脚本修复无直接关系，必须在非符号链接 checkout 和允许本机网络的环境中再次执行。

## 范围

### 代码范围

- packaging/server/install.sh
- packaging/server/hoping-sync-server.service
- scripts/test_package_server.py
- .github/workflows/server-ci.yml
- docs/Task/Archive/2026-12/SYNC_PERF_OPT_PLAN.md

### 文档范围

- 本计划文件
- docs/SERVER_DEPLOY.md 中安装、卸载和路径约束说明
- docs/Task/README.md 中活跃任务和完成记录

### 明确不在本次范围

- 不修改同步协议、SQLite 数据结构、客户端同步算法和现有 UI 功能。
- 不覆盖工作树中用户已经修改的 src/window_state.rs 和 ui/app.js。
- 不把当前顶层客户端测试的环境性失败伪装成代码回归，也不通过放宽路径安全检查来让测试通过。

## 设计决策

### 卸载分支

卸载操作分为三种状态处理。

1. --no-systemd 明确跳过所有 systemd 操作，直接删除安装的二进制。
2. 未检测到 systemctl 时跳过 disable --now 和 daemon-reload，仍继续删除二进制，并输出仅删除文件的结果。
3. 检测到 systemctl 时保留现有的停用、删除单元和重新加载行为。

--dry-run --uninstall 也必须遵循同样的分支，不得打印一个当前机器无法执行的 systemctl 命令作为必选动作。

### systemd 路径处理

优先使用 systemd 原生的命令行转义规则生成 ExecStart，确保带空格、制表符、反斜杠、双引号和百分号的路径不会改变参数边界。实现只允许服务二进制路径和数据目录路径进入模板，不引入 shell 包装器。

如果目标 systemd 语法无法可靠覆盖所有支持的平台，再退回到安装脚本对路径做明确校验，并拒绝无法安全表达的路径。拒绝必须发生在复制二进制和初始化数据目录之前，错误信息要指出受限参数和原因。

安装脚本本身的 shell 命令继续使用数组式参数传递和现有引号，systemd 渲染与 shell 执行保持两套独立的转义逻辑。

### 测试策略

测试使用临时前缀和临时数据目录，不写入 /usr/local、/etc/systemd 或用户真实数据。测试通过假的 systemctl 可执行文件记录调用，验证有 systemd 与无 systemd 两条分支。

## 实施步骤

### 阶段 1：修复安装和卸载脚本

- [x] 检测 HAS_SYSTEMCTL，并在卸载时分别处理 NO_SYSTEMD、无 systemctl 和 dry-run。
- [x] 修正卸载路径，确保无 systemd 环境仍删除 BIN_PATH，并在 dry-run 中只打印可执行动作。
- [x] 增加 systemd 参数转义函数，覆盖空格、反斜杠、双引号和百分号，并拒绝换行。
- [x] 保留临时文件加原子 mv 写入 unit。
- [x] 在写入前拒绝路径、用户名和组名中的换行符，并保留原有 `|` 路径拒绝规则。
- [x] 保持普通路径、非 root 用户、--no-init、--no-start、升级和卸载保留数据目录的既有行为。

### 阶段 2：补充发布脚本回归测试

- [x] 在 scripts/test_package_server.py 增加无 systemd 卸载测试（`test_uninstall_without_systemctl_removes_binary_and_preserves_data`）。验证退出码为 0、二进制已删除、数据目录仍存在。
- [x] 增加 `--dry-run --uninstall --no-systemd` 测试，验证输出不包含 systemctl 调用。
- [x] 增加带空格、反斜杠、双引号和百分号的 unit 渲染测试，断言 ExecStart 保持参数边界。
- [x] 增加包含反斜杠、双引号和百分号的路径测试（`test_unit_quotes_paths_for_systemd` 断言空格、`%`、`\\`、`"` 转义后参数边界不变；实现选择转义而非拒绝路径）。
- [x] 增加有 systemd 假程序的卸载测试（`test_uninstall_with_systemctl_logs_order_and_tolerates_failure`），验证调用顺序为停用、删除 unit、删除二进制、重新加载，并且 systemctl 非关键失败不会阻止文件清理。
- [x] 保留现有可重复归档、沙箱安装、升级保留密钥和 SIGTERM 测试。

### 阶段 3：修正文档和 CI 格式

- [x] 删除 `.github/workflows/server-ci.yml` 的行尾空格。
- [x] 删除 `SYNC_PERF_OPT_PLAN.md` 文件末尾多余空行，保持一个标准换行结尾。
- [x] 在 docs/SERVER_DEPLOY.md 说明无 systemd 卸载行为、带空格路径的支持或限制，以及 --dry-run 的边界。
- [x] 更新 docs/Task/README.md，将本计划列入活跃任务。2026-12-28 经用户确认 coding-bridge 不可用后归档到 docs/Task/Archive/2026-12/。

### 阶段 4：独立审查和回归验证

- [ ] 实施前再次检查 coding-bridge 工具，并调用 review_plan 审查本计划。请求只读分析、具体风险和 APPROVED、NEEDS_CHANGES 或 REJECTED 结论。
- [ ] 完成代码修改后调用 review_code，提供完整 diff 和测试证据。若有实质性建议，修订后重复审查，最多 10 轮。
- [x] 执行 `bash -n packaging/server/install.sh packaging/server/docker-entrypoint.sh`。
- [x] 执行 `python3 scripts/test_package_server.py`，9 项通过（2026-12-28 复测）。
- [x] 执行 `python3 scripts/test_check_environment.py`，5 项通过。
- [x] 执行 `python3 scripts/package_server.py --dry-run --json`。
- [x] 执行 `TMPDIR=/private/tmp cargo test --workspace --locked --all-targets`，全量通过。首次运行在系统临时目录触发符号链接路径保护，指定真实临时目录后通过。
- [x] 执行 `cargo clippy --workspace --locked --all-targets --all-features -- -D warnings`。
- [x] 执行 `python3 scripts/smoke_server_e2e.py --server-bin target/debug/hoping-sync-server --client-bin target/debug/hoping-sync-client`。
- [x] 执行 `git diff --check` 和最终 `git status` 检查。

## 风险和缓解

| 风险 | 影响 | 缓解措施 |
| --- | --- | --- |
| systemd 转义实现不符合不同发行版解析规则 | 安装成功但服务无法启动 | 在 Linux CI 中用 systemd-analyze verify（可用时）验证生成 unit，并保留带空格路径的启动冒烟测试 |
| 无 systemd 卸载误删数据 | 用户数据丢失 | 卸载分支只删除二进制和 unit，数据目录始终保留。测试显式断言数据文件存在 |
| dry-run 仍产生文件或目录 | 破坏预览语义 | 所有写操作经过 run_cmd，测试记录目录树和文件哈希不变 |
| 现有用户修改被格式化工具覆盖 | 工作树冲突 | 只编辑本计划列出的文件，不运行全仓库自动格式化，不触碰 src/window_state.rs 和 ui/app.js |
| 本机路径或端口限制导致误判 | 错误回归结论 | 将本机沙箱检查与非符号链接 checkout 验证分开记录，CI 结果作为最终环境基线 |
| coding-bridge 不可用 | 缺少独立审查 | 重试一次聚焦请求。仍不可用时记录工具缺口，不声称已获得外部批准 |

## 验收标准

### 功能验收

- 无 systemctl 环境执行 install.sh --uninstall --no-systemd 返回 0，二进制被删除，数据目录、数据库和 CA 文件保留。
- 有 systemctl 环境执行卸载会停用服务、删除 unit 和二进制，数据目录仍保留。
- --dry-run 不创建、删除或修改文件，且输出与当前能力一致。
- 普通路径、带空格路径和明确拒绝路径的行为均有自动化测试和文档说明。
- 使用渲染 unit 启动服务时，二进制路径和数据目录作为完整参数传递，服务能成功执行 status --json 或等价健康检查。

### 质量验收

- git diff --check 无输出。
- Bash 语法检查通过。
- 发布脚本测试、环境测试和端到端冒烟测试通过。
- Rust workspace 测试和 clippy 通过，或在非符号链接 checkout 中复现并确认顶层既有环境失败已消失。
- 独立审查获得明确结论，或交付记录明确说明工具不可用和替代验证范围。

## 回滚方案

若 systemd 路径处理在任一目标发行版验证失败，先回滚到仅允许安全路径字符的实现，保留无 systemd 卸载修复和测试框架。回滚不得恢复“无 systemd 卸载调用 systemctl”的缺陷。

若发布脚本升级导致已有服务无法重启，使用原归档中的 install.sh 和二进制恢复 unit 与服务，再保留数据目录，之后单独修复渲染逻辑。数据库、CA 和同步文件不参与脚本回滚。

## 实施记录

- 完成日期：2026-12-23
- 独立审查：`coding-bridge` 的 `review_plan` / `review_code` 在 2026-12-23 与 2026-12-28 会话中均不可用；2026-12-28 用户确认以本地验证证据替代并批准归档。
- 验证：Bash 语法检查、服务端打包测试（8 项）、环境检查测试（5 项）、打包 dry-run、Clippy 和服务端 E2E 通过。
- Workspace 测试：指定 `TMPDIR=/private/tmp` 后完整测试通过。首次使用系统临时目录时，路径安全校验按预期拒绝了符号链接路径。
- 未完成：`systemd-analyze verify`（本机非 Linux，依赖 Linux CI 兜底）和独立审查（coding-bridge 的 `review_plan` / `review_code` 在 2026-12-28 仍不可用）。
- 2026-12-28 补充有 systemctl 假程序的卸载顺序与非关键失败清理测试，发布脚本测试增至 9 项全部通过；核对并勾选已实际完成的无 systemd 卸载、转义路径、现有回归保留与 README 登记项。
- 最终状态：已归档。核心修复、回归测试（9 项发布脚本测试）、全量测试与冒烟均完成；遗留的 `systemd-analyze verify` 由 Linux CI 覆盖。
