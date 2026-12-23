#!/usr/bin/env python3
"""只读检查多端同步内置客户端运行环境与服务端 TCP 端口连通性。"""

import argparse
import platform
import re
import socket
import sys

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


def main():
    if sys.version_info < (3, 10):
        sys.exit("检查需要 Python 3.10 或更高版本")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", help="检查服务端 TCP 地址（HOST:PORT，默认端口 8443）")
    args = parser.parse_args()
    if args.server and parse_server_addr(args.server) is None:
        parser.error("--server 必须是 HOST:PORT（端口 1–65535），IPv6 使用 [地址]:端口")

    system = platform.system()
    if system not in {"Linux", "Darwin", "Windows"}:
        sys.exit(f"暂不支持 {system}")
    report = Report()
    print(f"本机系统  {system} · {platform.machine()}")
    report.note("内置双向同步", "客户端使用自研 Rust TLS 引擎，无需安装外部同步命令行工具")

    if args.server:
        host, port = parse_server_addr(args.server)
        try:
            with socket.create_connection((host, port), timeout=5):
                pass
            report.check(True, "双向同步服务端 TCP 连通", f"{host}:{port}")
        except OSError as error:
            report.check(False, "双向同步服务端 TCP 连通", f"{host}:{port}（{error}）")
        report.note("检查范围", "仅测试 TCP 端口连通；TLS CA 与令牌由客户端同步时校验")
    return report.failures


if __name__ == "__main__":
    try:
        failures = main()
        print(f"检查完成  {failures} 项失败")
        sys.exit(1 if failures else 0)
    except (OSError, ValueError) as error:
        sys.exit(f"检查失败  {error}")
