**状态**: ✅ 已完成 (完成时间: 2026-12-23；开始时间: 2026-12-23)
> 对应 fullauto 状态：.omc/fullauto/sync-perf-opt/state.json

## 任务目标

对 hoping-sync 服务器同步引擎实施 10 项经静态代码分析验证的性能优化，覆盖网络传输吞吐、数据库 I/O、并发读写争用、客户端本地 I/O 四个层次。

## 问题分析

见前置性能分析报告（同一会话上文）。核心问题：

1. **每帧强制 flush**：`write_frame` 末尾每次 `writer.flush().await`，1 GiB 文件产生 1024 次系统调用 + TLS record
2. **record_ingest_leaf 每叶独立事务**：1 MiB 叶 = 1 SQLite 事务，慢盘场景 100–300 ms/GiB 额外开销
3. **ServerStore 全局单 Mutex**：所有读写串行，多客户端长轮询互相阻塞
4. **plan_client_batch 全量 entries 加载**：每批次 SELECT 全部活跃路径装内存
5. **commit_signal 惊群**：任意 Space 写入唤醒全部长轮询订阅者
6. **processed_results N+1 查询**：400 ops → 400 次单独 SELECT
7. **客户端双重文件读取**：hash_file + hash_file_leaves 对同一文件两次完整 I/O
8. **upload_group to_vec() 堆分配**：每个 1 MiB 块独立堆分配 + prost 二次拷贝
9. **辅助上传流每次重握手**：upload_multi 每条辅助流重建 TLS + Hello/Welcome
10. **Heartbeat 消息服务端未处理**：长轮询期间收到 Heartbeat 意外触发 client_closed=true

## 子任务列表

- [ ] #1 write_frame 延迟 flush
- [ ] #2 ingest 攒批事务
- [ ] #3 ServerStore 读写分离
- [ ] #4 plan_client_batch 点查替换全量加载
- [ ] #5 commit_signal 按 Space 隔离
- [ ] #6 processed_results 批量 IN 查询
- [ ] #7 客户端合并文件读取
- [ ] #8 upload UploadChunk bytes 优化
- [ ] #9 辅助流连接复用（轻量改进）
- [ ] #10 Heartbeat 服务端处理

## 每个子任务的改动内容

（见 Phase 1 实施计划）

## 预期效果和验收标准

- `cargo test --workspace --locked --all-targets` 全绿
- `cargo clippy --workspace --all-targets -- -D warnings` 无新警告
- 现有集成测试 `crates/server/tests/cli_flow.rs` + `crates/client-engine/tests/network_sync.rs` 通过
- 无协议 breaking change（PROTOCOL_MAJOR 保持 1，PROTOCOL_MINOR 保持 0）

## 风险评估和缓解措施

- write_frame 延迟 flush：需确保控制消息（Hello/Welcome/Error）仍即时发送 → 仅对数据流 chunk 延迟，控制帧保留即时 flush
- ServerStore 读写分离：SQLite WAL 多读者需测试并发正确性 → 写连接串行化，读连接只用 BEGIN DEFERRED
- ingest 攒批：崩溃一致性 → 先 write_at 再提交事务，区间表为唯一事实来源

## 实施顺序和依赖关系

优先 #10（最简，1 行）→ #6 → #5 → #4 → #7 → #2 → #1 → #3 → #8 → #9

## 阶段 0 输出（spec）

- 路径：.omc/fullauto/sync-perf-opt/spec.md
- 包含：## Assumptions Made / ## Decisions Made
- FR-8（upload to_vec）和 FR-9（辅助流重握手）标记为 WONTFIX（收益低于复杂度）
- 实施 8 项：FR-1/2/3/4/5/6/7/10

## 外部审核意见（Phase 0）

- 本次未经过 External Review MCP 审查（当前运行时未配置该 MCP）

## 实施计划

- 路径：.omc/plans/fullauto-sync-perf-opt-impl.md
- 包含：T-10/T-6/T-4/T-5/T-7/T-2/T-1/T-3 八个原子任务、逐任务验收标准、依赖图、风险登记
- Critic 内部评审：REJECTED（1 CRITICAL + 7 MAJOR）→ 计划已修订（冲突路径 reserved 兜底、T-3 db_path/Reader 架构、T-5 三处调用点、T-6 500 分片、T-7 重定向至 scan_local 侧）
- 修订后 Critic 评审：OKAY（本轮外部 MCP 未配置，以内部 critic 评审为准）

## 外部审核意见（Phase 1）

- 本次未经过 External Review MCP 审查（当前运行时未配置该 MCP）

## QA 记录（Phase 3）

- `cargo build --workspace`：通过
- `cargo clippy --workspace --all-targets -- -D warnings`：通过，零警告
- `cargo test --workspace --locked --all-targets --no-fail-fast`：除顶层 `hoping-sync-client` bin 外全绿（core 21 / server 集成 10 / client-engine 4 / net 2 / proto 2 / agent 全部）
- `hoping-sync-client` bin：13 passed / 30 failed。已做基线对照（git stash 后重跑同一测试再恢复），基线在完全相同位置 panic：`src/bidirectional/tests.rs:361 "请使用目录的真实路径，不能选择根目录或经过符号链接"` → 判定为**环境性预存在失败**（本机仓库位于符号链接路径 `/Volumes/Workarea/...`，测试内任务目录 realpath 校验拒绝），与本次性能改动无关，改动前后失败集合完全一致
- 协议兼容性：PROTOCOL_MAJOR/MINOR 未动，无新消息类型，无 breaking change

## 验证（Phase 4）

- 验证报告：`.omc/fullauto/sync-perf-opt/validation.md`
- 结论：架构、安全、代码正确性三视角核验均 APPROVED（子代理因网关配额 HTTP 403 未能启动，由主会话代行并如实记录；External Review MCP 未配置）。

## 外部审核意见（Phase 4）

- 本次未经过 External Review MCP 审查（当前运行时未配置该 MCP）

## 验收与总结

- 已落地 8 项优化（T-1/T-2/T-3/T-4/T-5/T-6/T-7/T-10），FR-8（prost bytes 分配）与 FR-9（辅助流重握手）经 Phase 1 Critic 评审定为 WONTFIX（收益不抵复杂度）。
- 全部代码未提交（遵循 commit trigger 规则，等待用户显式指令）。
- 遗留说明：本机仓库路径 `/Volumes/Workarea` 含符号链接导致顶层 `hoping-sync-client` 30 个路径 realpath 测试预存在失败；若在真实非链接路径 checkout 下运行应可通过，CI（Linux 非链接路径）此前一直绿。


