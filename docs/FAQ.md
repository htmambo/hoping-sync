# 常见问题

完整的运行、NAS 和构建要求见 [环境需求](ENVIRONMENT.md)。

> **适用范围提示**：本文前半部分的 rsync 安装与报错只针对旧模式（「单向补传」三种方向与「双向同步」）。使用自研「服务器同步」模式（`hoping-sync-client` ↔ `hoping-sync-server`）时，客户端**不需要安装 rsync、OpenSSH 或 MSYS2**，请直接看文末的服务器同步常见问题。

## macOS 如何安装并使用兼容版本的 rsync？（仅旧模式）

旧模式要求本机使用 **rsync 3.2.7 或更高版本**。macOS 自带的 `openrsync` 不支持应用需要的 `--secluded-args` 等参数，出现以下错误时需要安装兼容版本：

```text
rsync: unrecognized option `--secluded-args'
```

### 1. 安装 Command Line Tools

在 Intel Mac 上，Homebrew 可能需要从源码编译 rsync 及其依赖。仅安装 Xcode 不足以满足要求，先运行：

```bash
xcode-select --install
```

在系统弹窗中点击「安装」，等待 Command Line Tools 安装完成。已经安装时可跳过这一步。

### 2. 安装或升级 rsync

```bash
brew install rsync
```

如果已经安装但需要升级：

```bash
brew upgrade rsync
```

### 3. 验证版本和参数

以下命令同时适用于 Intel 和 Apple Silicon：

```bash
RSYNC="$(brew --prefix rsync)/bin/rsync"
"$RSYNC" --version
"$RSYNC" --help | grep -- --secluded-args
```

版本必须为 3.2.7 或更高，第二条命令必须输出 `--secluded-args` 的说明。

也可以按处理器架构直接检查实际文件：

```bash
# Intel Mac
/usr/local/bin/rsync --version
/usr/local/bin/rsync --help | grep -- --secluded-args

# Apple Silicon Mac
/opt/homebrew/bin/rsync --version
/opt/homebrew/bin/rsync --help | grep -- --secluded-args
```

### 4. 让应用使用新版 rsync

应用启动 rsync 时依次查找：

```text
/opt/homebrew/bin/rsync
/usr/local/bin/rsync
PATH 中的 rsync
```

通过 Homebrew 安装后无需修改应用配置。重新执行「预览差异」即可；如果仍然调用旧版本，从托盘选择「安全退出」，再重新打开应用。

无需替换或删除 `/usr/bin/rsync`，系统自带的 `openrsync` 可以保留。

### 5. NAS 端也需要检查

NAS 模式要求 NAS 端同样使用 rsync 3.2.7 或更高版本。通过 SSH 登录 NAS 后执行：

```bash
rsync --version
rsync --help | grep -- --secluded-args
```

本机检查正确但 NAS 端版本过旧时，同步仍会失败。两端都需要支持 `--secluded-args`。

---

## 服务器同步（`hoping-sync-server` 模式）常见问题

### 提示「连接服务端失败」或 `check_environment.py --server` 报 TCP 不通？

1. 确认服务端在运行：`hoping-sync-server --data-dir <数据目录> status` 或 `systemctl status hoping-sync-server`（Docker 部署用 `docker ps` / `docker logs hoping-sync-server`）。
2. 确认注册文件里的 `server_addr`（例如 `IP:8443` 或 `域名:8443`）与服务端实际监听地址一致（服务端默认监听 `0.0.0.0:8443`；`serve --bind` 或 `server.toml` 的 `listen` 若改成了 `127.0.0.1` 则外部连不上）。
3. 放行防火墙和云安全组的 **TCP 8443**（注意是 TCP，不是 UDP）。跨公网无直连条件时可用 Tailscale / ZeroTier 的虚拟 IP，重新签发 bundle 或在桌面修改任务注册文件。

### TCP 端口能通，但提示「TLS 握手失败（请核对 CA 证书）」或「服务端拒绝连接（code=...）」？

- `TLS 握手失败`：客户端只信任注册文件中的 `ca_pem`。如果服务端数据目录被重建过（CA 重新生成），旧 bundle 里的 CA 就不再匹配，需要用新数据目录重新执行 `client invite --out` 生成注册文件并在桌面任务「修改配置」里指向新文件。也可能是中间有 TLS 拦截代理破坏了自签 CA 链。
- `code=3`（`AuthFailed`）或「令牌无效/已吊销」：bundle 里的 `auth_token` 不正确，或该令牌已被 `client revoke --client-id` 吊销。请让管理员重新签发令牌（吊销旧令牌后签发新 bundle 即可；已建立的老连接要等其重连后才会失效）。
- 提示 Space 不存在：服务端 Space 名称（`bundle.space_name`）与 `Hello.space_name` 需一致；若服务端重建过 Space 导致内部 `space_id` 变化但名称相同，客户端本地索引 `space_key` 含 `server_addr#space_id`，若行为异常可为该任务换一个全新的本机数据目录重新做只读预览。

### 已创建的 Space 想改删除策略，需要删掉 Space 或重启服务端吗？

不需要。直接用 `space set-policy` 在线改，下一轮客户端同步立即生效，不移动现有文件、不改变客户端游标和基线，客户端也不用重新导入 bundle：

```sh
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy protect
sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space set-policy --name docs --policy propagate
```

### 误删的文件去哪找回？为什么没有 `.hoping-sync-versions`？

- 新引擎**覆盖文件时不备份旧版到 `.hoping-sync-versions/`**（那是旧双向引擎的行为）。新引擎只有两个找回入口：
  - **删除回收**：被同步删除的文件在服务端移入 `<Space根>/.hoping-sync-trash/<批次目录>/<原路径>`；其他客户端本地被同步移除的副本也先移到各自本机的 `<本机目录>/.hoping-sync-trash/`。从里面拷回原路径前请先暂停相关任务，避免状态再次变化。
  - **冲突副本**：双方同时修改同一文件且内容不同时，服务端原路径保留服务端版本，客户端传来的版本存为同目录 `<原名>（冲突-<设备名>-<哈希前10位>）<扩展名>`，两份都在，确认后可手动合并并清理多余副本。
- 如果两边都已被覆盖或清理，新引擎没有历史版本库可回滚，请从独立备份恢复。**重要数据务必配合独立备份**（如 NAS 快照、VPS 快照或定期异地备份）。
- 墓碑记录、版本日志 `changes`、`processed_ops` 和 `.hoping-sync-trash` 目前**不会自动过期清理**（`tombstone_ttl_secs` 只是预留字段），长期使用请定期检查磁盘占用并在停机后手工清理过期回收目录。

### 注册文件（bundle）丢了、删除了或想换电脑怎么办？

- 如果只是误删了桌面任务配置里路径对应的 `.json` 文件，或服务端 bundle 忘了放哪：在服务端重新执行一次 `client invite --space <名称> --device <设备名> --server-addr <地址:端口> --out <新路径.json>` 签发新令牌和新 bundle，然后在桌面服务器任务「修改配置」中把注册文件改指向新文件（本机目录不变）。已同步文件与基线索引不会因为换 bundle 丢失；不过若换了 `--device` 设备名，后续冲突副本命名会使用新设备名。
- 换一台新电脑接入：不要直接复制旧电脑的 `client_index.sqlite3` 或 `tasks.sqlite3`，在新电脑上选择新的本地目录、导入新 bundle、先做只读预览再同步。
- 建议把 bundle 放在固定位置（不要放 `/tmp`），权限保持 `0600`，不要提交到 Git 或发到公开群聊（里面有明文令牌）。

### 如何迁移旧 NAS「双向同步」任务？迁移后旧任务还在运行吗？

在旧 NAS 双向任务卡片（非运行/已暂停状态）点「迁移到服务器」，填好表单保存后，旧任务会在同一个数据库事务里被设为暂停（`enabled=0`、`sync_mode="paused"`），**旧基线 `baseline` 原样保留**，新旧两套引擎不会同时自动写同一目录。随后在新卡片先做只读预览核对再确认同步。新卡片上的「回退迁移」会停掉高速任务并恢复旧任务为暂停态（原基线原样保留），你可以重新预览旧任务再决定是否启动。

注意：托盘的「立即同步全部已启用任务」和「暂停全部」目前只操作旧任务，服务器任务请在自己的卡片上控制；托盘「安全退出」会把两类任务一起停掉再退出。
