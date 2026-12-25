# 小文件下载抗断流、流水线预取与全局限速方案

- **状态**: ✅ Completed（完成时间：2026-12-25；实现与工程验收完成，实机 DERP A/B 待用户安装后验证）
- **记录日期**: 2026-12-25
- **涉及模块**: `crates/client-engine`、`src/remote_tasks.rs`、`src/headless.rs`、`ui/index.html`、`ui/app.js`

## 1. 背景与现场结论

用户固定经自建国内 DERP（腾讯云 VPS `derp.example.test:10050`，region 901）中转访问 NAS，P2P 直连不可用。现场只读诊断确认：

- 空载时经 DERP 的 `tailscale ping` 为 29–38ms，同步负载上来（外层约 1.5–2.1 Mbps、峰值 3.4 Mbps）时 DERP ping 升至 131ms–1.27s（此前曾到 1.86s），属于典型的瓶颈排队积压与内层 TCP 拥塞窗口收缩。
- 历史错误日志多次出现 3–4 条内层流同时 120s 无响应超时（`IO_TIMEOUT`）；Tailscale 日志另有 `10050` DERP Recv 连接 `connection reset by peer` 与扩展重启。
- 旧逻辑中一个小文件批次失败即终止该流剩余全部批次；任一 helper 失败导致整轮返回 `Err`，`sync_once_inner` 直接丢弃主会话并进入最高 30s 的整轮指数退避；重试需重新扫描、拉快照、重哈希暂存文件，且已暂存文件不计入进度，卡片数字反复回落。
- 当前每批（32 文件或 8 MiB）都要等全部收完并逐文件 `sync_all` 后才发下一批请求，每批之间多暴露一次 DERP 往返空窗；下载无全局限速手段，容易打满瓶颈队列。
- 现场安装运行的 App 二进制仍为 11:53 构建（`ee55cff` 前后），未包含 `98862ba` 的批量请求优化。

## 2. 目标与非目标

目标：
1. 单条下载流失败时在轮内独立重连，仅重试未完成的小文件项，健康连接继续并行推进；不因一条 helper 失败而丢弃健康主会话。
2. 同一条连接在协议原有顺序回包语义下流水线预发多个 `DownloadFiles` 批次请求，消除批间 RTT 空窗。
3. 新增全局限速（GCRA 时隙预约、所有下载流共享同一时间游标），桌面任务可配置 Mbps（支持小数），也可在无头 CLI 指定。
4. 不破坏既有落盘/账本一致性：本轮存在最终失败项时仍不落位到同步根目录、不推进游标，已验证暂存 `.part` 继续跨轮复用；连接出错后绝不复用残留未读帧的 TLS 流。

非目标（本任务不做）：
- 不改 `space_key` 生成规则、不改快照/游标提交事务结构。
- 不改大文件 `DL_RANGE_SIZE`（32 MiB）切分与跨轮 manifest 恢复语义（现有两个代理切断大文件跨轮续传测试继续验证原行为）。
- 不改服务端协议或新增能力位；不改上传限速。
- 保留小文件 `sync_all`（断电后正式落盘文件内容与 SQLite 账本一致性依赖它，不能删）。

## 3. 子任务分解与状态

- [x] S1：现场链路与代码根因核查、方案设计 ✅
- [x] S2：实现 GCRA 收块前时隙全局限速器（纯函数计时核 + 共享互斥封装）并接入小文件/范围/回退下载 ✅
- [x] S3：实现小文件共享工作队列 + 每批未完成项有界重试 + 单流断线独立重连 + 主连接干净替换 ✅
- [x] S4：实现同连接小文件批次流水线预取（窗口批数与在途字节双上限）与下载帧超时/连接超时收紧 ✅
- [x] S5：`ClientEngineConfig` 增加 `download_limit_kbps`，桌面 `RemoteJobInput`/`tasks.sqlite3` 迁移与校验/UI 表单与卡片展示，无头 `sync-once`/`run` 增加 `--download-limit-kbps` ✅
- [x] S6：补充单元测试与网络集成测试，运行 workspace 测试与严格 clippy，构建 release App 包 ✅

## 4. 具体设计与改动点

### 4.1 全局限速（`ClientEngineConfig.download_limit_kbps: u64`，0=不限）
- 十进制 1 kbps = 125 B/s；采用 GCRA 时隙预约（`RateSchedule`）：共享一条 `next_time` 时间游标，每次在读取下一块之前按预期块字节数（服务端按 1 MiB `LEAF_SIZE` 切块，预期值 `min(LEAF_SIZE, 剩余字节)` 精确已知）预约 `[start, start+incr)` 时隙，`incr = bytes/rate`，本线程睡到 `start`（释放互斥锁后 sleep）再读块。
- 多线程下各时隙在一条时间轴上互不重叠，长期稳态速率严格收敛到限速值（早期“收块后负余额令牌桶”模拟在 4×1 MiB 并发下会超速至 2 倍，已用离散事件模拟排除并改为此模型）；当 `now >= next_time`（自然链路慢于限速）时 `wait=0`，不多睡、不惩罚慢链路。
- `download_multi` 每次调用创建一个共享 `RateLimiter`，小文件、范围下载、无范围能力回退下载均使用同一个实例，多流合计受全局速率约束。

### 4.2 小文件共享队列与抗断流
- `small_todo` 按大小降序生成批次（每批仍 ≤32 文件且 ≤8 MiB，沿用 `small_download_batches`）。
- `SmallWorkQueue`（`Mutex` 保护）维护 `queue`、`in_progress`（已被 worker 领走但未完成/未归还的批次数）、每任务失败次数 `attempts`、最终失败项集合 `failed_items`、`aborted` 标志。
- worker 数取 `min(cfg.transfer_streams.clamp(1, 8), batches.len())`；worker 0 先用主会话流，其余 worker 各自 `open_stream_hello` 打开辅助流。
- `run_small_pipeline_on_conn` 在正常收完当前连接领到的批次后返回连接（干净可复用）；任何发送/接收/校验错误返回 `Err`：
  - 当前批从 `done_front` 起的剩余项 + 已预发未读的后续批全部项一次性归还 `queue.return_items`（精确扣减对应 `in_progress`），失败次数未超限（默认最多重试 3 次，共 4 次机会）的项重新拆批入队，超限项记入 `failed_items`。
  - 出错的连接立即废弃（主会话流或辅助流），绝不复用；worker 下一轮通过 `open_stream_hello` 重建干净流，连续建连失败超上限（6 次，带递增退避）则置 `queue.aborted` 让所有 worker 有界退出。
  - worker 用 `catch_unwind` 包裹并共享 `aborted` 兜底，防止意外 panic 导致其他 worker 在 `in_progress > 0` 上空等死锁。
- 主会话流一旦损坏，worker 0 后续改用新辅助流；结束时若 worker 0 持有干净的最新连接则作为 `main_replacement` 交还，调用方执行 `*session_framed = rep` 替换掉脏主连接（后续上传/批次提交照常使用干净连接）。若无法提供干净替换，则 `main_ok=false` 且计入 `failures`，本轮以 `Err` 结束并由外层丢弃整个 session。
- 失败汇总截断为有限条数与总失败数，避免上千失败路径拼成超长字符串写入卡片。
- 已验证暂存复用的文件计入 `WorkProgress` 的 `done_items`/`done_bytes`（新增不记录测速样本的 `bump_cached`），核验暂存阶段单独显示阶段名，进度不再每轮从 0 回落；最终 `bytes_downloaded` 统计口径不变（仅真实网络字节）。

### 4.3 流水线预取与超时
- 每连接维护 `in_flight: VecDeque<Vec<usize>>` 与 `in_flight_bytes`：窗口上限 `SMALL_DL_PIPELINE_BATCHES = 8` 批、`SMALL_DL_PIPELINE_BYTES = 16 MiB` 在途字节（至少保持 2 批在途，避免单大批次退化为纯串行）。
- 补充满窗口时逐批发 `DownloadFilesRequest`（服务端按现有循环顺序处理、每批 index 从 0 递增，客户端按 `in_flight` 队列顺序读取，索引天然对应）；每完成一整批即从队列补领新批并发送请求，使服务端始终有后续批次可发，隐藏批间 RTT。
- 连接出错时 `framed` 立即弃用，未读完的在途批由队列回收重发，服务端向已关闭旧 socket 写入失败自行退出该连接处理，无需改服务端。
- `open_stream_hello` 的 TCP connect 与 TLS 握手加 15s 超时，Hello/Welcome 加 30s 超时；下载 `read_one_small_item` 使用独立 `DOWNLOAD_IO_TIMEOUT = 60s`（不误伤上传 `PrepareUploads` 等长耗时 RPC，也不因 1 MiB 大帧在慢速下传得久而误杀）。

### 4.4 配置、迁移与 UI
- `RemoteJobInput` 增加 `#[serde(default)] download_limit_kbps: u64`（兼容旧调用方省略字段）；校验 `0..=100_000`。
- `server_tasks` 新增 `download_limit_kbps INTEGER NOT NULL DEFAULT 0`：更新建表 `SCHEMA`，在 `open` 中仿照 `recent_files` 做 `pragma_table_info` 检查后 `ALTER TABLE` 迁移；同步更新 `load_rows`、`persist_row`、`save`（INSERT/UPDATE）与测试中的手工 INSERT 或改用具名列兼容。
- UI 表单新增“下载限速（Mbps，0 表示不限）”数字输入（`min=0, max=100000, step=0.1`），保存时 `Math.round(mbps * 1000)` 转为 kbps；编辑回填、卡片地址行在限速 >0 时显示当前限速值。注意改配置沿用现有交互（任务暂停时可改）。
- 无头 `sync-once` / `run` 增加可选 `--download-limit-kbps`（默认 0），方便脚本和基准直接测试限速效果。

## 5. 测试与验收标准

单元测试（`client-engine` 内部）：
- GCRA 时隙纯函数：连续请求时隙间隔 ≥ incr、自然慢速流 `wait=0` 不惩罚、多线程虚拟时钟模拟稳态速率收敛到目标值且慢链路不被额外限速。
- `SmallWorkQueue`：失败只归还指定未完成项、重试上限后进入 `failed_items`、`in_progress` 归零且 `should_stop` 成立、`aborted` 立即阻止新领取、字节预算窗口领取逻辑（含 force 保底批）。

网络集成测试（`crates/client-engine/tests/network_sync.rs`，真实服务端 + 可控 TCP 代理）：
- 超过流水线窗口数量的小文件（如 300 个混合尺寸）多流批下载，字节与文件树完全一致；开启非零限速配置后仍能正确收敛。
- 代理对前若干次小文件下载连接在传了一部分数据后切断（切断次数小于队列重试预算）：第 1 轮直接 `Ok` 完成、文件内容全部正确（验证轮内断流重连与队列重排，而不是整轮失败重来）。
- 代理持续切断所有小文件下载连接直到测试手动放开：第 1 轮 `Err`，已完成的 `.part` 暂存保留；放开后第 2 轮成功收敛且内容一致（验证跨轮暂存复用语义仍成立）。
- 现有大文件范围切断跨轮续传测试（单流与 4 流）保持原断言并通过。
- 桌面任务配置测试：旧库表无 `download_limit_kbps` 列时 `RemoteTasks::open` 自动迁移；保存/重启加载后值保留；越界值拒绝。

工程验证：
- `cargo test --workspace` 全绿；GUI 与无头两种模式 clippy 按仓库既有命令通过。
- `scripts/package.py`（或仓库标准打包方式）产出 release App，并用 `git diff` 审计改动范围。
- 提交前检查 `git status` / `git diff --stat`，不留临时文件，不执行 `git commit`。

实机 A/B 建议（交付后由用户执行）：
- 在修改任务配置里先设下载限速为 VPS 瓶颈带宽的约 70–80%（如观察瓶颈约 2 Mbps 可先填 1.5 Mbps），任务暂停后保存再启动，避免打满队列；卡片出现 `下载限速 1.50 Mbps` 即生效。
- 用 `tailscale ping -c 10 <NAS的Tailscale地址>` 在下载期间观察 RTT 是否从数百 ms～1s+ 回落到接近空载水平（目标 <100–150ms），并观察是否不再每 1–2 分钟整轮 120s 超时。

## 6. 风险与缓解

- **风险：预取批已在服务端在途、连接断开时未读帧处理不当污染主会话。** 缓解：出错即置 `Err` 并绝不复用该流；主会话若出错一定用新流替换或令本轮失败丢弃 session；已有“帧流不复用”注释约束继续遵守。
- **风险：队列计数不一致导致 worker 空等。** 缓解：`in_progress` 只在持锁的 `claim`/`complete_batch`/`return_items` 内成对增减；`catch_unwind` 捕获 panic 并置 `aborted`；`should_stop` 以队列空且 `in_progress==0` 或 `aborted` 为准。
- **风险：哈希不符/服务端文件变更等持续性错误引发死循环重试。** 缓解：按任务维度记录失败次数，单任务最多重试 3 次后进入 `failed_items`，不再入队，本轮最终返回明确错误。
- **风险：限速误伤小文件首包或引入过大突发/并发超速。** 缓解：采用收块前 GCRA 时隙预约模型，按预期块字节预约互不重叠的时间片，慢链路 `wait=0`，并以虚拟时钟多线程模拟单测验证稳态收敛。
- **风险：60s 下载帧超时在极慢（<17 KiB/s）单块下误杀。** 缓解：下载单块上限为 1 MiB（`LEAF_SIZE`），60s 容忍到约 17 KiB/s 单帧平均速率；仅作用于小文件路径（大文件 `recv_range_from_server` 继续用原 120s `IO_TIMEOUT`）。

## 7. 实施顺序与依赖

S1 → S2（限速基础组件，后续下载函数签名依赖）→ S3/S4（同一文件 `lib.rs` 下载段统一实现队列、流水线与重连）→ S5（配置、迁移、CLI、UI）→ S6（测试、clippy、打包与归档）。S3/S4 与 S5 在 `ClientEngineConfig` 字段定义后汇合编译。

## External Review Opinion

- 状态：`UNREACHABLE`（当前运行时未注册任何 External Review MCP 审查接口，无法发起第 1 次工具调用，非提示词可重试错误）。
- 按规范 §1.4 第三优先级执行：不伪造审查结果，以仓库代码事实、新增确定性单元测试、真实 TCP 代理断流集成测试、workspace 测试与双模式 clippy 做独立交叉验证，并在交付说明中明确声明本次未经 External Review MCP 审查。

## 验收结果（实施完成后填写）

完成时间：2026-12-25（工程实现与自动化验收完成；实机自建 DERP 下的最终 A/B 墙钟时间需安装新包后实测）。

- 单元测试：引擎 `--lib` 9 个测试全部通过（GCRA 时隙单点与多线程虚拟时钟稳态模拟、队列未完成项重试/次数上限/预算 force/中止一致性等）。
- 新增网络集成测试 3 个全部通过：
  - `pipelined_small_files_converge_with_streams_and_rate_limit`（292 个含 0 字节与 400KB 的混合小文件，3 流+限速与单流路径均收敛）；
  - `small_file_cuts_recover_in_round_and_leave_main_session_clean`（主会话 + 3 helper 共 4 条流全部在下载中途被代理切断，第 1 轮约 4.7s 内自愈成功，替换后的主会话继续下一轮 RPC 正常）；
  - `persistent_small_file_cuts_keep_staged_parts_for_next_round`（每条连接传约 200KB 就被持续切断时，第 1 轮约 1.55s 内有界失败、不落位、`.part` 暂存保留；放开切断后第 2 轮成功且 `bytes_downloaded` 小于全量字节，证明暂存被真实复用）。
- 既有大文件代理切断跨轮 manifest 续传测试（单流、4 流）原断言未改并全部通过。
- CI 同等命令全绿：
  - `cargo clippy --workspace --locked --all-targets --all-features --keep-going -- -D warnings`
  - `cargo clippy -p hoping-sync-client --no-default-features --locked --all-targets --keep-going -- -D warnings`
  - `cargo test --workspace --locked --all-targets`（含 27 个 `network_sync` 集成测试与桌面 `remote_tasks` 测试）
  - `python3 scripts/package.py --dry-run`、`python3 scripts/test_package_server.py`、`python3 scripts/test_check_environment.py`
  - 无头真实二进制 `scripts/smoke_server_e2e.py` 全部 `[OK]`。
- 真实 release 二进制全局限速 E2E：16 MiB（128×128 KiB 随机不可压缩）经 4 流下载，`--download-limit-kbps 8000` 实测 **16.86s**（理论 16.78s，偏差 +0.5%），不限速对照 **0.70s**，所有文件逐字节一致。
- 产物：`python3 scripts/package.py --format app` 成功，`target/x86_64-apple-darwin/release/bundle/macos/多端同步.app`（22.23 MiB），`codesign --verify --deep --strict` 通过（ad-hoc `-` 签名，与项目默认一致，未公证）。
- `ui/app.js` 通过 `node --check`；diff 主机/敏感信息扫描无真实凭证或内网地址（测试仅用 `127.0.0.1` 与临时 `"tok"`/`"pem"` 占位）。
- 按提交策略未执行 `git commit`；本次未经 External Review MCP 审查（工具未注册）。
- 经验记录：
  1. 多线程限速器不能简单在“收块后”按负余额扣账 sleep（并发睡眠重叠会超速 2 倍），GCRA 时隙预约放在“读下一块前”既严格限速也不惩罚自然慢链路。
  2. 主会话流内若可能残留未读下载帧，后续绝不能直接复用它跑上传/`ClientBatch`；本实现通过用干净新连接替换回 `session_framed` 或令本轮失败丢弃 session 保证安全。
  3. 后台长编译任务在部分宿主环境中可能随会话切换被清理，改用前台分步（超时由 harness 转后台而非杀掉）更稳妥。
