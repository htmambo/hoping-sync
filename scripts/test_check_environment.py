#!/usr/bin/env python3
"""`check_environment.py --server` 模式测试。"""

import socket
import subprocess
import sys
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "check_environment.py"


def run_script(*args):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=15,
        check=False,
    )


class CheckEnvironmentServerTests(unittest.TestCase):
    def test_reachable_server_port_passes(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", 0))
            sock.listen(1)
            port = sock.getsockname()[1]
            result = run_script("--server", f"127.0.0.1:{port}")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("[通过] 服务器高速同步 TCP 连通", result.stdout)
        self.assertNotIn("[失败]", result.stdout)
        self.assertIn("0 项失败", result.stdout)

    def test_unreachable_server_port_fails(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        result = run_script("--server", f"127.0.0.1:{port}")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[失败] 服务器高速同步 TCP 连通", result.stdout)

    def test_server_conflicts_with_nas(self):
        result = run_script("--server", "127.0.0.1:8443", "--nas", "192.168.50.50")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_invalid_server_port_rejected(self):
        result = run_script("--server", "127.0.0.1:70000")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_parse_server_addr_defaults_and_ipv6(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("check_environment", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(module.parse_server_addr("sync.example.com"), ("sync.example.com", 8443))
        self.assertEqual(module.parse_server_addr("[::1]:9443"), ("::1", 9443))
        self.assertIsNone(module.parse_server_addr("::1:9443"))


if __name__ == "__main__":
    unittest.main()
