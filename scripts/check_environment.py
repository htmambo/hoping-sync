#!/usr/bin/env python3
"""只读检查本机及可选 NAS 的多端同步运行环境。"""

import argparse
import getpass
import platform
import re
import shlex
import shutil
import socket
import subprocess
import sys
import unicodedata
from pathlib import Path

MIN_RSYNC = (3, 2, 7)


class Report:
    def __init__(self):
        self.failures = 0

    def check(self, ok, label, detail=""):
        status = "通过" if ok else "失败"
        print(f"[{status}] {label}" + (f"：{detail}" if detail else ""))
        if not ok:
            self.failures += 1

    def note(self, label, detail):
        print(f"[提示] {label}：{detail}")


def run(command):
    try:
        return subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return subprocess.CompletedProcess(command, 124, "", str(error))


def output(result, first=False):
    text = result.stdout.strip() or result.stderr.strip()
    if first:
        return text.splitlines()[0] if text else ""
    return " ".join(text.split())[:500]


def rsync_version(text):
    match = re.search(r"\brsync\s+version\s+(\d+)\.(\d+)(?:\.(\d+))?", text)
    if not match:
        return None
    return tuple(int(part or 0) for part in match.groups())


def local_rsync(system):
    paths = {
        "Linux": ["/usr/bin/rsync", "/usr/local/bin/rsync"],
        "Darwin": ["/opt/homebrew/bin/rsync", "/usr/local/bin/rsync"],
        "Windows": [r"C:\msys64\usr\bin\rsync.exe"],
    }[system]
    for path in paths:
        if Path(path).is_file():
            return path
    return shutil.which("rsync")


def local_ssh(system):
    path = r"C:\msys64\usr\bin\ssh.exe" if system == "Windows" else "/usr/bin/ssh"
    return path if Path(path).is_file() else None


def check_rsync(report, command, runner, label):
    result = runner([*command, "--version"])
    version = rsync_version(result.stdout + result.stderr)
    if result.returncode != 0 or version is None:
        report.check(False, f"{label} rsync 版本", output(result) or "无法执行 rsync")
        return
    version_text = ".".join(str(part) for part in version)
    report.check(
        version >= MIN_RSYNC,
        f"{label} rsync 版本",
        f"{version_text}（要求 >= {'.'.join(map(str, MIN_RSYNC))}）",
    )
    result = runner([*command, "--help"])
    supported = result.returncode == 0 and "--secluded-args" in result.stdout + result.stderr
    report.check(
        supported,
        f"{label} --secluded-args",
        "支持" if supported else output(result) if result.returncode else "未提供该参数",
    )


def parse_server_addr(value):
    if value.startswith("["):
        match = re.fullmatch(r"\[([0-9A-Fa-f:]+)\](?::(\d+))?", value)
        if not match:
            return None
        host, port_text = match.group(1), match.group(2)
    else:
        if value.count(":") > 1:
            return None
        if ":" in value:
            host, port_text = value.rsplit(":", 1)
        else:
            host, port_text = value, None
        if not host or not re.fullmatch(r"[A-Za-z0-9._-]+", host):
            return None
    port = int(port_text) if port_text else 8443
    if not 1 <= port <= 65535:
        return None
    return host, port


def validate_args(parser, args):
    if args.server and args.nas:
        parser.error("--server 与 --nas 不能同时使用")
    if args.server and parse_server_addr(args.server) is None:
        parser.error("--server 必须是 HOST:PORT（端口 1–65535），IPv6 使用 [地址]:端口")
    if args.path and not args.nas:
        parser.error("--path 需要同时使用 --nas")
    if not 1 <= args.port <= 65535:
        parser.error("端口必须在 1–65535 之间")
    if args.nas and not re.fullmatch(r"[A-Za-z0-9.:-]+", args.nas):
        parser.error("NAS 地址只能包含字母、数字、点、冒号和连字符")
    if args.nas and not re.fullmatch(r"[A-Za-z0-9._-]+", args.user):
        parser.error("SSH 用户只能包含字母、数字、点、下划线和连字符")
    if args.path and (
        not args.path.startswith("/")
        or any(unicodedata.category(char) == "Cc" for char in args.path)
    ):
        parser.error("NAS 同步目录必须是不含控制字符的绝对路径")


def main():
    if sys.version_info < (3, 10):
        sys.exit("检查需要 Python 3.10 或更高版本")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nas", help="同时检查 NAS 地址，例如 192.168.50.50")
    parser.add_argument("--user", default=getpass.getuser(), help="SSH 用户，默认当前本机用户")
    parser.add_argument("--port", type=int, default=22, help="SSH 端口，默认 22")
    parser.add_argument("--path", help="可选：检查 NAS 同步目录的读、写和进入权限")
    parser.add_argument("--server", help="服务器高速同步模式：检查服务端 TCP 地址（HOST:PORT，默认端口 8443）")
    args = parser.parse_args()
    validate_args(parser, args)

    system = platform.system()
    if system not in {"Linux", "Darwin", "Windows"}:
        sys.exit(f"暂不支持 {system}")
    report = Report()
    print(f"本机系统  {system} · {platform.machine()}")

    if args.server:
        host, port = parse_server_addr(args.server)
        report.note("服务器高速同步模式", "客户端使用内置 Rust TLS 引擎，不需要本机 rsync、OpenSSH 或 MSYS2")
        try:
            with socket.create_connection((host, port), timeout=5):
                pass
            report.check(True, "服务器高速同步 TCP 连通", f"{host}:{port}")
        except OSError as error:
            report.check(False, "服务器高速同步 TCP 连通", f"{host}:{port}（{error}）")
        report.note("检查范围", "仅测试 TCP 端口连通；TLS CA 与令牌由客户端同步时校验，磁盘与回收目录在服务端侧检查")
        return report.failures

    rsync = local_rsync(system)
    if rsync:
        print(f"本机 rsync  {rsync}")
        check_rsync(report, [rsync], run, "本机")
    else:
        report.check(False, "本机 rsync", "未找到；需要 rsync 3.2.7 或更高版本")

    tar = Path(r"C:\msys64\usr\bin\tar.exe" if system == "Windows" else "/usr/bin/tar")
    report.note(
        "本机 tar（可选加速）",
        str(tar) if tar.is_file() else "未找到；仅小文件打包功能需要",
    )

    ssh = local_ssh(system)
    if ssh:
        result = run([ssh, "-V"])
        report.check(result.returncode == 0, "本机 OpenSSH", output(result))
    elif args.nas:
        report.check(False, "本机 OpenSSH", "NAS 任务需要 OpenSSH 客户端")
    else:
        report.note("本机 OpenSSH", "未找到；仅 NAS 任务需要")
    if not args.nas or not ssh:
        return report.failures

    ssh_command = [
        ssh,
        "-T",
        "-F",
        "/dev/null",
        "-p",
        str(args.port),
        "-oBatchMode=yes",
        "-oStrictHostKeyChecking=yes",
        "-oConnectTimeout=10",
        f"{args.user}@{args.nas}",
    ]

    def ssh_run(command):
        return run([*ssh_command, shlex.join(command)])

    result = run([*ssh_command, "true"])
    report.check(result.returncode == 0, "NAS SSH 免交互登录", output(result))
    if result.returncode != 0:
        return report.failures

    result = ssh_run(["uname", "-s"])
    report.check(result.stdout.strip() == "Linux", "NAS 操作系统", output(result))
    result = ssh_run(["uname", "-m"])
    architecture = result.stdout.strip()
    report.check(
        architecture in {"x86_64", "aarch64"},
        "NAS Agent 架构",
        architecture or output(result),
    )
    check_rsync(report, ["rsync"], ssh_run, "NAS")

    prerequisites = """for name in bash flock setsid stat cp mv chmod sha256sum find; do
  if ! command -v "$name" >/dev/null 2>&1; then
    printf '缺少命令：%s\\n' "$name"
    exit 1
  fi
done
if [ ! -x /usr/bin/bash ]; then
  echo '缺少可执行文件：/usr/bin/bash'
  exit 1
fi
if [ ! -r /proc/sys/fs/inotify/max_user_watches ]; then
  echo 'Linux inotify 不可用'
  exit 1
fi"""
    result = run([*ssh_command, prerequisites])
    report.check(
        result.returncode == 0,
        "NAS Bash、工具命令与 inotify",
        output(result) or "均可用",
    )
    result = ssh_run(["bash", "-c", "command -v tar && command -v split"])
    report.note(
        "NAS 可选加速命令",
        output(result) or "缺少 tar 或 split；仅打包、分块功能需要",
    )
    result = ssh_run(["stat", "--version"])
    report.check("GNU coreutils" in result.stdout, "NAS GNU coreutils", output(result, True))
    result = ssh_run(["find", "--version"])
    report.check("GNU findutils" in result.stdout, "NAS GNU findutils", output(result, True))
    result = run([*ssh_command, 'test -w "$HOME" && test -x "$HOME"'])
    report.check(result.returncode == 0, "NAS 家目录可写并可执行", output(result))
    if args.path:
        path = shlex.quote(args.path)
        result = run(
            [*ssh_command, f"test -d {path} && test -r {path} && test -w {path} && test -x {path}"]
        )
        report.check(result.returncode == 0, "NAS 同步目录权限", output(result) or args.path)
    return report.failures


if __name__ == "__main__":
    try:
        failures = main()
        print(f"检查完成  {failures} 项失败")
        sys.exit(1 if failures else 0)
    except (OSError, ValueError) as error:
        sys.exit(f"检查失败  {error}")
