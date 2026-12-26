#!/usr/bin/env bash
set -euo pipefail

PREFIX="/usr/local"
DATA_DIR="/var/lib/hoping-sync-server"
LISTEN=""
SERVICE_USER="root"
GROUP_NAME="root"
BIN_SRC=""
NO_SYSTEMD=0
DRY_RUN=0
NO_START=0
DO_UNINSTALL=0
NO_INIT=0
GROUP_EXPLICIT=0

usage() {
    cat <<'EOF'
用法: install.sh [选项]
  --bin <路径>        指定要安装的 hoping-sync-server 二进制（默认脚本同目录下的二进制）
  --prefix <目录>     安装前缀，默认 /usr/local（二进制装到 <prefix>/bin）
  --data-dir <目录>   服务端数据目录，默认 /var/lib/hoping-sync-server
  --listen <地址>     初始化监听地址（仅首次生成配置时生效），默认 0.0.0.0:8443
  --user <用户名>     systemd 运行账号，默认 root；非 root 时会 chown 数据目录
  --group <组名>      配合 --user 的用户组，默认与用户名相同（root 默认组为 root）
  --no-systemd        只安装二进制和初始化目录，不安装/操作 systemd 服务
  --no-init           跳过执行 init（保留已有 server.toml 与证书）
  --no-start          安装并 enable 但不立即启动/重启服务
  --uninstall         卸载二进制与 systemd 单元（保留数据目录与同步文件）
  --dry-run           只打印计划动作，不修改任何文件或系统状态
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --bin) BIN_SRC="${2:?缺少参数值}"; shift 2 ;;
        --prefix) PREFIX="${2:?缺少参数值}"; shift 2 ;;
        --data-dir) DATA_DIR="${2:?缺少参数值}"; shift 2 ;;
        --listen) LISTEN="${2:?缺少参数值}"; shift 2 ;;
        --user) SERVICE_USER="${2:?缺少参数值}"; shift 2 ;;
        --group) GROUP_NAME="${2:?缺少参数值}"; GROUP_EXPLICIT=1; shift 2 ;;
        --no-systemd) NO_SYSTEMD=1; shift ;;
        --no-init) NO_INIT=1; shift ;;
        --no-start) NO_START=1; shift ;;
        --uninstall) DO_UNINSTALL=1; shift ;;
        --dry-run) DRY_RUN=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "未知参数: $1" >&2; usage >&2; exit 2 ;;
    esac
done

if [ "$GROUP_EXPLICIT" -eq 0 ]; then
    GROUP_NAME="$SERVICE_USER"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNIT_TEMPLATE="$SCRIPT_DIR/hoping-sync-server.service"
if [ -z "$BIN_SRC" ]; then
    BIN_SRC="$SCRIPT_DIR/hoping-sync-server"
fi
BIN_PATH="$PREFIX/bin/hoping-sync-server"
UNIT_DIR="/etc/systemd/system"
UNIT_PATH="$UNIT_DIR/hoping-sync-server.service"
TMP_BIN="$PREFIX/bin/.hoping-sync-server.install.$$"

case "$BIN_PATH$DATA_DIR$UNIT_PATH" in
    *'|'*) echo "路径不能包含 '|' 字符" >&2; exit 2 ;;
esac
case "$PREFIX$DATA_DIR$SERVICE_USER$GROUP_NAME" in
    *$'\n'*) echo "路径、用户和组名不能包含换行符" >&2; exit 2 ;;
esac

run_cmd() {
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '+ '
        for arg in "$@"; do printf '%q ' "$arg"; done
        printf '\n'
    else
        "$@"
    fi
}

systemd_escape() {
    local value="$1"
    value="${value//\\/\\\\}"
    value="${value//\"/\\\"}"
    value="${value//%/%%}"
    printf '"%s"' "$value"
}

replace_token() {
    local text="$1" token="$2" replacement="$3" result="" prefix
    while [[ "$text" == *"$token"* ]]; do
        prefix="${text%%$token*}"
        result="$result$prefix$replacement"
        text="${text#*$token}"
    done
    REPLY="$result$text"
}

render_unit() {
    local escaped_bin escaped_data
    escaped_bin="$(systemd_escape "$BIN_PATH")"
    escaped_data="$(systemd_escape "$DATA_DIR")"
    while IFS= read -r line || [ -n "$line" ]; do
        if [ "$line" = "@USER_LINES@" ]; then
            if [ "$SERVICE_USER" != "root" ]; then
                printf 'User=%s\nGroup=%s\n' "$SERVICE_USER" "$GROUP_NAME"
            fi
            continue
        fi
        replace_token "$line" "@BIN@" "$escaped_bin"
        line="$REPLY"
        replace_token "$line" "@DATA_DIR@" "$escaped_data"
        line="$REPLY"
        printf '%s\n' "$line"
    done < "$UNIT_TEMPLATE"
}

HAS_SYSTEMCTL=0
if command -v systemctl >/dev/null 2>&1; then
    HAS_SYSTEMCTL=1
fi

if [ "$DO_UNINSTALL" -eq 1 ]; then
    if [ "$NO_SYSTEMD" -eq 0 ] && [ "$HAS_SYSTEMCTL" -eq 1 ]; then
        if [ "$DRY_RUN" -eq 1 ]; then
            run_cmd systemctl disable --now hoping-sync-server.service
        else
            systemctl disable --now hoping-sync-server.service >/dev/null 2>&1 || true
        fi
    fi
    run_cmd rm -f "$UNIT_PATH"
    run_cmd rm -f "$BIN_PATH"
    if [ "$NO_SYSTEMD" -eq 0 ] && [ "$HAS_SYSTEMCTL" -eq 1 ]; then
        run_cmd systemctl daemon-reload || true
    fi
    echo "已卸载二进制与 systemd 单元（数据目录 $DATA_DIR 与同步文件均保留）"
    exit 0
fi

if [ ! -f "$BIN_SRC" ] || [ ! -x "$BIN_SRC" ]; then
    echo "找不到可执行的服务端二进制: ${BIN_SRC}（用 --bin 指定或放在 install.sh 同目录）" >&2
    exit 1
fi
if [ ! -f "$UNIT_TEMPLATE" ]; then
    echo "缺少 systemd 模板: $UNIT_TEMPLATE" >&2
    exit 1
fi

cleanup_tmp() {
    if [ "$DRY_RUN" -eq 0 ] && [ -f "$TMP_BIN" ]; then
        rm -f "$TMP_BIN"
    fi
}
trap cleanup_tmp EXIT

run_cmd mkdir -p "$PREFIX/bin" "$DATA_DIR"
run_cmd chmod 700 "$DATA_DIR"
run_cmd cp "$BIN_SRC" "$TMP_BIN"
run_cmd chmod 0755 "$TMP_BIN"
# Validate the candidate binary before replacing an existing installation so a
# broken build aborts cleanly instead of clobbering the working binary.
run_cmd "$TMP_BIN" --version >/dev/null
if [ "$NO_INIT" -eq 0 ]; then
    if [ -n "$LISTEN" ]; then
        run_cmd "$TMP_BIN" --data-dir "$DATA_DIR" init --listen "$LISTEN"
    else
        run_cmd "$TMP_BIN" --data-dir "$DATA_DIR" init
    fi
fi
run_cmd mv -f "$TMP_BIN" "$BIN_PATH"

if [ "$SERVICE_USER" != "root" ]; then
    run_cmd chown -R "$SERVICE_USER:$GROUP_NAME" "$DATA_DIR"
fi

WANT_UNIT=0
if [ "$NO_SYSTEMD" -eq 0 ] && { [ "$HAS_SYSTEMCTL" -eq 1 ] || [ "$DRY_RUN" -eq 1 ]; }; then
    WANT_UNIT=1
fi
if [ "$WANT_UNIT" -eq 1 ]; then
    if [ "$DRY_RUN" -eq 1 ]; then
        echo "+ 写入 ${UNIT_PATH}（内容要点如下）"
        render_unit | grep -E '^(User|Group|ExecStart)=' || true
        run_cmd systemctl daemon-reload
        run_cmd systemctl enable hoping-sync-server.service
        if [ "$NO_START" -eq 0 ]; then
            run_cmd systemctl restart hoping-sync-server.service
        fi
    else
        render_unit > "$UNIT_PATH.tmp"
        chmod 0644 "$UNIT_PATH.tmp"
        mv -f "$UNIT_PATH.tmp" "$UNIT_PATH"
        systemctl daemon-reload
        systemctl enable hoping-sync-server.service
        if [ "$NO_START" -eq 0 ]; then
            systemctl restart hoping-sync-server.service
        fi
    fi
else
    echo "未检测到 systemctl，已仅安装二进制与数据目录。"
fi

echo "hoping-sync-server 安装完成: $BIN_PATH"
echo "数据目录: $DATA_DIR"
if [ "$HAS_SYSTEMCTL" -eq 0 ] || [ "$NO_SYSTEMD" -eq 1 ]; then
    echo "手动运行: $BIN_PATH --data-dir '$DATA_DIR' serve"
else
    echo "服务管理: systemctl status hoping-sync-server.service / systemctl restart hoping-sync-server.service"
fi
