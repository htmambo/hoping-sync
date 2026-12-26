# 同服务器多 IP 切换与跨 Space 队列串用修复计划

状态：已完成（代码、测试与本机部署验证完成）

创建日期：2026-12-26

## 目标

1. 彻底消除因同一客户端索引库内多个 Space 的 outbox 混入同一批次，导致服务端同路径 CAS 校验必然失败并无限回滚重试（`BatchStale=13`）的问题。
2. 让同一台服务器（同一 CA 信任根、同一 `space_id`）在不同 IP/端口地址之间切换时，继续复用同一份本地 Space 游标、base、扫描缓存与待上传队列，不再因 IP 变化分裂出新的本地 Space。
3. 连续运行任务在断线重连时重新读取注册文件（bundle），支持配置多个候选地址并在当前地址不可达时自动切换；新地址若属于另一台服务器或另一 Space，则使用独立 Space 键，旧队列绝不跨 Space 发送。

## 现状与根因证据

- 本机任务 `server_tasks/2` 的 `client_index.sqlite3` 同时存在 `10.121.21.227:8443#1`（1086 条 outbox）与 `101.133.237.175:8443#1`（1085 条 outbox），共 1085 个跨 Space 同名路径。
- 当前运行的 `/usr/bin/hoping-sync-client` 编译于 2026-12-25 20:52，早于工作区 23:53 的 `outbox_batch_for_space` 未提交修复；它每次取 `ORDER BY seq LIMIT 2000`，其中 914 个路径重复。
- 报错路径 `笔记/obsidian/笔记/工作/其它/Chromium优化方案.md` 在同一批次中位于第 10 条（旧 Space）和第 1845 条（新 Space）。服务端在提交前统一规划，两条 `PlannedOp` 得到相同的 `expected_entry_rev`；第 10 条写入后版本递增，第 1845 条在 `commit_planned_in_tx` 必然 CAS 失败，整个事务（含 `processed_ops` 与 journal 清理）回滚，因此每次重试确定性失败。
- `connect_session` 原先使用 `"{cfg.server_addr}#{w.space_id}"` 作为本地 `space_key`，换 IP 即分裂 Space；连续 worker 把 `server_addr` 固化在启动时的 `ClientEngineConfig`，重连不会重读 bundle。

## 范围与兼容假设

- 保留工作区已有的上传进度修复改动，不覆盖、不回退；把 `outbox_batch_for_space` 纳入本次正式实现与部署。
- 本地 `space_key` 新格式为 `"ca-{CA证书DER的SHA256}#{Welcome.space_id}"`。CA 已由 TLS `RootCertStore` 钉住，不依赖 IP SAN，因此同一 `ca.pem` 和同一服务端数据库下任意 IP/端口得到同一键。不同服务器使用不同 CA，不同 Space 的 `space_id` 不同，天然隔离。
- 不在重连时盲目合并所有 `*#{space_id}` 旧键，因为旧格式键不含 CA 指纹，无法仅凭字符串后缀证明属于同一服务器。只原子迁移“本次实际连接地址对应的旧键 `"{本次连接地址}#{space_id}"`”到规范键；历史上其他地址遗留的 Space 行保持隔离，绝不再被当前 Space 批次读取。
- 迁移必须同步更新 `spaces_state`、`base_entries`、`local_entries`、`outbox.space_id` 及 `outbox.payload_json` 内的 `space_id` 字段，保证游标与 base 一致、`LocalOutboxOp.space_id` 与行字段一致、`op_id` 不变以保留服务端幂等性。
- 若规范键与旧键都已存在（例如先经 IP-A 迁移、后又连到带遗留队列的 IP-B），优先保留游标/base 更新（`base_initialized=1` 且 `last_server_rev` 较大）的一侧，避免游标与 base 不匹配；两侧 outbox 按路径合并（目标已有同路径项时保留目标项，下一轮本地扫描会按真实文件重新校正），最后删除旧键残留。
- `EnrollmentBundle` 新增可选 `server_addrs: Vec<String>`（`#[serde(default)]`，为空时不序列化），表示主 `server_addr` 之外的候选地址。兼容旧服务端/旧客户端 JSON：旧客户端忽略未知字段，新客户端对无此字段的旧 bundle 退化为仅 `server_addr`。
- `ClientEngineConfig` 新增 `server_addrs: Vec<String>` 与 `bundle_path: Option<PathBuf>`（仅用于每次建立新会话前重读连接参数；单轮内辅助流沿用当前已验证可达的地址及候选列表）。

## 风险与缓解

| 风险 | 缓解 |
| --- | --- |
| 重键迁移时 `outbox` 的 `UNIQUE(op_id)` 或 `UNIQUE(space_id,path)` 冲突 | 在单个 SQLite 事务内逐行读取并更新 `seq` 对应行；同路径冲突删除源行，事务失败整体回滚 |
| 重读 bundle 时文件正被写入或不完整 | 解析失败或字段为空时保留当前已验证配置继续重试，不覆盖有效地址 |
| 候选地址属于不同服务器（误配）导致连错 Space | 连接前用 `server_ca_pem` 钉住 CA 并校验 `space_name`/令牌；不同 CA 握手即失败并尝试下一个候选；不同 Space 因 `w.space_id` 不同而使用不同 `space_key` |
| 新 token 更换 `Welcome.client_id` 后复用本地 Space | `client_id` 只影响事件来源过滤与冲突命名；同路径内容一致不会重复下载，跨客户端遗留 outbox 仍按服务端 `base`/`entry_rev` 冲突规则裁决。测试覆盖换 token 场景 |
| 改动正在运行的 GUI 客户端与 `/usr/bin` 二进制 | 先跑隔离临时目录测试；部署前备份 `/usr/bin/hoping-sync-client` 与 `client_index.sqlite3`（含 WAL checkpoint），再安装并重启桌面客户端，核对日志与数据库状态 |
| coding-bridge 独立审查不可用 | 当前会话工具检索确认无 `review_plan`/`review_code`；记录缺口，执行严格本地 diff 审查、单测、网络集成测试与真实运行验证 |

## 实施步骤

1. 在 `ClientStore` 实现并单测 `rekey_space` 原子迁移/合并逻辑，覆盖 outbox JSON 同步更新、游标/base 一致性与冲突路径。
2. 在 `client-engine` 中：
   - 计算钉住 CA 的指纹生成规范 `space_key`，连接成功后将当前旧格式 `"{实际连接地址}#{space_id}"` 迁移到规范键。
   - 新增 `server_addrs` 与 `bundle_path`，实现候选地址去重与连接失败自动切换，每次新建会话前重读 bundle；主连接成功后把实际连接地址写回 `cfg.server_addr`，供本轮上传/下载辅助流复用。
   - 保留 `outbox_batch_for_space`，补充跨 Space 同名路径不混批的测试。
3. 在服务端 `client invite` 增加 `--server-addrs`（逗号分隔多个额外地址），写入 `EnrollmentBundle.server_addrs`；更新 `headless`、`remote_tasks` 和相关测试构造点。
4. 更新 `docs/SERVER_PROTOCOL.md`、`docs/SERVER_DEPLOY.md`（及必要 README 说明）和 `docs/Task/README.md`（清理已有未提交文档改动里指向不存在 Active 文件的重复项）。
5. 运行 Rust 格式化（仅触碰本次相关文件）、目标单测、`client-engine` 网络集成测试、服务端/远程任务测试、Clippy 与 `git diff --check`。
6. 备份并部署本机客户端二进制与索引库，重启桌面客户端任务，确认不再出现 `code=13`、旧 Space 队列不再发送、当前 Space 正常收敛。记录验证结果后将本计划移入 `Archive/2026-12/` 并更新 `docs/Task/README.md`。

## 验收标准

- 同一 `client_index.sqlite3` 中存在多个 Space 且同路径重复时，发往服务端的 `ClientBatch` 只包含当前 `space_key` 的操作，不再触发 CAS 回滚循环。
- 同一服务器使用不同 `server_addr` 连接同一 `data_dir` 时，两次连接的 `session.space_key` 完全一致，游标和 base 保留，旧格式行被迁移并清理。
- 主 `server_addr` 不可达而候选 `server_addrs` 可达时自动连上候选；连续运行中断开主地址并更新 bundle 地址后，无需重启进程即可重连恢复。
- 换 bundle/token 但同一 CA 与 Space 时，不生成第二份已初始化 Space，不上传重复旧队列，不发生错误删除。
- 现有未提交上传进度修复测试继续通过。

## 实施与验证记录（2026-12-26）

- 已完成代码实现：
  - `ClientStore::rekey_space`：单事务迁移/合并旧 `server_addr#space_id` 到规范 `ca-<CA DER SHA256>#space_id`，同步改写 `outbox.space_id`、`payload_json.space_id` 与由新 `space_key` 派生的 `transfer_id`，保留 `op_id`；游标、`base_entries` 与源 `filter_version` 保持同侧一致；仅迁移本次实际 TLS 连接成功的地址旧键，并预检源/目标两侧 `root_identity`。
  - `run_round` 采用 `outbox_batch_for_space`（含工作区原有进度分块字节更新修复），跨 Space 同名路径不再混入同一 `ClientBatch`。
  - `ClientEngineConfig` 新增 `server_addrs` 与 `bundle_path`；每次新建会话前重读 bundle（损坏/读取失败回退现有配置），候选地址按“上次成功地址优先、bundle 主地址、额外地址”去重尝试，成功后把实际地址写回 `cfg.server_addr` 供辅助流使用。支持旧 bundle 无 `server_addrs` 字段。
  - 服务端 `client invite` 新增 `--server-addrs`（逗号分隔），写入可选字段 `server_addrs`（空数组不序列化，不触发服务端协议或在线服务端升级要求）。
- 自动化验证全部通过：
  - `cargo test --workspace --locked --all-targets`（含新增 `rekey_space` 单测、跨 Space 同名 outbox 回归、换地址/换 token 复用 Space 回归、候选地址与 bundle 重读回归、`--server-addrs` CLI 测试）。
  - `cargo clippy --workspace --locked --all-targets --all-features -- -D warnings`。
  - `scripts/smoke_server_e2e.py`（分别用 debug 与 release 客户端二进制验证通过）。
  - `git diff --check` 与 diff 敏感信息扫描通过。未运行全仓 `cargo fmt` 以免重排无关历史代码。
- 本机部署与线上观察：
  - 部署前通过 SQLite 在线 backup 与二进制复制备份到 `~/.local/share/local.hoping.sync/backups/before-ip-fix-20261226-141733/`。
  - 编译 release 二进制并原子替换 `/usr/bin/hoping-sync-client`，旧进程 SIGTERM 干净退出后启动新客户端（PID 395434）。
  - 线上 `client_index.sqlite3` 中旧 `101.133.237.175:8443#1` 已原子迁移为 `ca-b1dc...#1`（游标 3498、`base_initialized=1` 保留，outbox 行已归入规范键）；历史 `10.121.21.227:8443#1` 的 1086 条 outbox 原样隔离保留，未被读取或混入批次。
  - 重启后未再出现新的 `code=13`（此前每约 37 秒一次持续 1 小时以上），客户端 stderr 无轮级报错，TCP 持续向服务端传输数据。
  - 线上首轮仍有迁移后当前 Space 的约 1086 个待上传项（约 348 MiB）在弱网链路中上传；本机 Clash/Mihomo TUN（`198.18.0.1`）到 `101.133.237.175` 的直连出口 TCP 观测到约 23% 重传与 `cwnd=1` 的链路拥塞。`tasks.sqlite3.message` 只在整轮结束/失败时持久化更新，界面卡片内存中的 `message` 已由 `WorkerEvent::Progress` 实时刷新为上传进度；待弱网首轮上传完成并提交后，持久化状态会变为正常同步状态。
  - 独立审查缺口：当前 Codex 会话工具列表中无 `coding-bridge` 的 `review_plan` / `review_code`（多次工具检索确认），已执行本地 diff 审查与上述自动化/实机验证替代。
