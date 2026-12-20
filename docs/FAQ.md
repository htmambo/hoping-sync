# 常见问题

完整的运行、NAS 和构建要求见 [环境需求](ENVIRONMENT.md)。

## macOS 如何安装并使用兼容版本的 rsync？

多端同步要求本机使用 **rsync 3.2.7 或更高版本**。macOS 自带的 `openrsync` 不支持应用需要的 `--secluded-args` 等参数，出现以下错误时需要安装兼容版本：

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
