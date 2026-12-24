# 服务端同步性能第二轮优化与传输内核加固方案

**状态**: ✅ 已完成 (开始时间: 2026-12-24，完成时间: 2026-12-24)
> 对应 fullauto 记录：.omc/fullauto/server-sync-perf/（state.json 已按 Phase 5 清理，spec/validation 保留）

## 任务目标

在不改变线上协议 wire 格式（`PROTOCOL_MAJOR=1`、`PROTOCOL_MINOR=0`）与 BLAKE3 1 MiB 叶哈希规范的前提下，落地服务端 ingest 热路径、秒传物化、SQLite 索引与连接池、阻塞 IO 下沉、原子提交事务精简，以及客户端存储批处理、长轮询连接保留与失败冷却修复，并建立可复现的真实二进制性能基准脚本。

## 问题分析

详见 `.omc/fullauto/server-sync-perf/spec.md`。已证实的瓶颈：

1. `recv_upload_stream` 每 1 MiB 块重新查会话（原 `ServerStoreReader` 每次新开 SQLite 连接，实测约 256 µs/次）并重开 `.part` 文件。
2. `record_range_tx` 在批事务内逐叶 `SELECT/DELETE/INSERT` 区间并每次重算 `SUM(end-start)`；`FinishUploads` 按 tid 逐个开事务 flush 尾包，并在 async 线程串行 `sync_all`。
3. 跨路径秒传在 `PrepareUploads` 全量读盘重算哈希写 `.part` 并逐叶写 `ingest_chunks`。
4. `transfer_id` 仅由 `space_key + path + hash` 生成（同 Space 所有客户端相同），不同客户端上传同路径同内容会共享会话并互相 `cleanup_ingest` 删库。
5. 缺少 `(space_id, size, content_hash)` 与 `pending_ops(kind)` 索引；`batch_journals` 每个 `ClientBatch`（含空长轮询）全表扫 `pending_ops`；提交后清理 ingest 逐 tid 独立事务加单独删 journal 事务；ack 组装每条 op 两次 `entry_at` 点查。
6. 客户端 `synchronous=FULL`、每轮全表重写 `local_entries`、逐文件独立事务 `enqueue_outbox`、`outbox_all()` 全量反序列化、批次上限 400 导致多轮重扫；`failed_cooldown` 拿未分配的空 `op_id` 比对导致冷却恒失效；本地 watcher 无自写抑制。

## 子任务与完成情况

- [x] T0：同步性能基准脚本 `scripts/bench_sync.py` 与基线数据
- [x] T1：哈希 1 MiB 对齐快路径、索引补齐、`ServerStoreReader` 连接池（上限 8 复用）、`RangeSet::insert_sorted_batch`、`live_entries_under` 主键范围查询、`entries_at_many` 批量查询
- [x] T2/T3：`record_ingest_leaf_batches_multi` 单事务区间合并落库、上传流文件句柄/`expected_size` 缓存 + `write_at` 位置写、32 MiB 单 tid / 128 MiB 全局攒批、跨 tid 单事务收尾 flush、并发 `spawn_blocking` 执行 `sync_all` 与总哈希校验
- [x] T4：跨路径秒传 CoW clone（macOS `clonefile` / Linux `FICLONE`，回退 4 MiB 缓冲复制）+ `mark_ingest_full_range` 单行区间标记（不写预填 `ingest_chunks`）；Finish 阶段顺序读盘算哈希并回填 `file_blocks`
- [x] T5：`commit_client_batch` 单事务完成业务提交 + 清理 ingest + 删 journal（幂等缓存经 `HashMap` 预取查表保证 `results` 与 `planned` 一一对应）；`entries_at_many` 批量组装 ack；`has_space_journals` 快跳恢复扫描；`PrepareUploads` 与批次提交体在 `spawn_blocking` 执行
- [x] T6：`transfer_id` 客户端加盐隔离 + 服务端连接 `conn_id` 注册/校验 + `ingest_owners` 引用计数；上传失败无其他 owner 时清理会话与 `.part` 防空重传死循环；24h 孤儿 ingest 与孤立 `.part` 定期清理（启动 + 每小时）
- [x] T7：客户端 `synchronous=NORMAL`、`replace_local_cache` 增量 diff、`enqueue_outbox_batch` 单事务批入队、`outbox_path_pairs` 轻量查询、`OUTBOX_BATCH_LIMIT=1000` + `send_prepare_batched`（< 3 MiB 分包）、`leaves_cache` 与 `failed_cooldown` 按 `transfer_id` 修复
- [x] T8：本地 watcher `self_writes` 自写抑制、长轮询收到服务端回复保留 TLS 连接、服务端长轮询不再静默吞非预期帧
- [x] T9：文档同步（`docs/SERVER_PROTOCOL.md`）、全量测试/clippy/E2E/性能对比、三视角验证与归档

## 预期效果和验收标准（实测结果）

### 门禁验证

- `TMPDIR=/private/tmp cargo test --workspace --locked --all-targets`：全部通过（exit=0；core 25、client-engine network_sync 12、顶层客户端 bin 11、cli_flow 2、其余全部绿）。
- `cargo clippy --workspace --all-targets -- -D warnings`：零警告通过（exit=0）。
- `python3 scripts/smoke_server_e2e.py`：5 项真实二进制端到端检查全通过（SMB 外部写入推送 166 ms，本地 watcher 上传 163 ms，SIGTERM 与重启核对正常）。
- `git diff --check`：干净。
- SQL `EXPLAIN QUERY PLAN` 验证：`find_live_file_by_hash` 走覆盖索引 `entries_live_hash_size` 无临时排序。

### 性能 A/B 对比（`scripts/bench_sync.py` 本机回环实测）

- 1500 个小文件（16 KiB）初次上传：基线 12.51 s（5 轮，119.9 文件/s）→ 优化后 3.98 s（3 轮，376.4 文件/s；首轮实测 3.66 s / 409.7 文件/s），**提速约 3.1×–3.4×**。
- 150 个小文件增量上传：基线 1.31 s → 优化后 0.39 s，**提速约 3.4×**。
- 1500 个小文件初次下载：3.35 s → 3.04 s（提升约 10%）。
- 128 MiB 大文件上传吞吐：232.4 MiB/s → 270.0–301.0 MiB/s（提升约 16%–29%）。
- 128 MiB 跨路径秒传：保持 0 网络字节传输，`reused_bytes` 正确计入完整文件大小；CoW 文件系统下服务端无需预填写盘，非 CoW 下为单次大块顺序复制且只在提交时做一次叶哈希计算与 `file_blocks` 缓存。
- 双客户端并发相同内容上传收敛检查通过，无冲突副本、无共享会话互删。

## 风险评估和缓解措施

- 跨路径秒传未采用硬链接（硬链接共享 inode 的 mtime），改用独立 inode 的 CoW clone/复制并经 BLAKE3 总哈希最终校验。
- `commit_client_batch` 将业务提交、ingest 清理、journal 删除合并为一个原子事务，比原先多个独立事务在崩溃时的一致性更强；journal 仍在文件 `rename` 之前写入。
- 客户端 `synchronous=NORMAL` 保持 WAL 原子性，极端断电最多丢失最后一个元数据缓存事务，重扫 stamp 与 base 后自愈。
- 协议 1.1 进阶（FastCDC、`CAP_ZSTD_SMALL` 小文件聚合压缩、单大文件跨流区间分片、QUIC、墓碑/`changes`/`processed_ops` 游标安全 GC）已在 `spec.md` §5 给出接口契约，作为下一阶段独立任务推进。

## 外部审核意见（Phase 0 / Phase 1 / Phase 4）

- 本次未经过 External Review MCP 审查（`mcp__coding-bridge__review_plan` 多次调用均返回后端 `ConnectError`；fallback `codex` MCP 连接关闭 `CONNECTION_CLOSED`）。
- Phase 0 子代理曾因 Auto 分类器模型路由 HTTP 403 无法启动，后续权限恢复后由主会话直接串行实施并以全量自动化门禁与三视角人工核查（`.omc/fullauto/server-sync-perf/validation.md`）完成验证。

## 总结

- 所有计划子任务已完成并归档。按 commit trigger policy 未自动执行 `git commit`。
