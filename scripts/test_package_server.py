#!/usr/bin/env python3
"""package_server.py 与 install.sh / docker-entrypoint.sh 的自动化测试。

运行：python3 scripts/test_package_server.py
"""

import hashlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGER = ROOT / "scripts" / "package_server.py"
INSTALLER = ROOT / "packaging" / "server" / "install.sh"
ENTRYPOINT = ROOT / "packaging" / "server" / "docker-entrypoint.sh"


def run(cmd, env=None, check=True):
    result = subprocess.run(cmd, capture_output=True, text=True, env=env, cwd=ROOT)
    if check and result.returncode != 0:
        raise AssertionError(f"命令失败 {cmd}:\nstdout={result.stdout}\nstderr={result.stderr}")
    return result


class PackageServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        run(["cargo", "build", "--locked", "-p", "hoping-sync-server", "--bin", "hoping-sync-server"])
        cls.server_bin = ROOT / "target" / "debug" / "hoping-sync-server"
        assert cls.server_bin.is_file()

    def test_dry_run_json_and_bash_syntax(self):
        r = run([sys.executable, str(PACKAGER), "--dry-run", "--json"])
        data = json.loads(r.stdout)
        self.assertTrue(data["dry_run"])
        self.assertEqual(data["package"], "hoping-sync-server")
        self.assertTrue(data["templates_ok"])
        self.assertTrue(data["bash_syntax_checked"])
        self.assertIn("hoping-sync-server", data["package"])

    def test_reproducible_archive_and_sha256_verify_tamper_detection(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            fake_bin = base / "hoping-sync-server"
            fake_bin.write_bytes(b"#!/bin/sh\necho fake-server\n")
            fake_bin.chmod(0o755)
            out1, out2 = base / "out1", base / "out2"
            label = "x86_64-unknown-linux-musl"
            for out in (out1, out2):
                run([sys.executable, str(PACKAGER), "--bin", str(fake_bin), "--targets", label, "--out-dir", str(out)])
            version = json.loads((Path(__file__).resolve().parents[1] / "tauri.conf.json").read_text(encoding="utf-8"))["version"]
            a1 = out1 / f"hoping-sync-server-{version}-{label}.tar.gz"
            a2 = out2 / f"hoping-sync-server-{version}-{label}.tar.gz"
            self.assertTrue(a1.is_file())
            self.assertEqual(hashlib.sha256(a1.read_bytes()).hexdigest(), hashlib.sha256(a2.read_bytes()).hexdigest())
            with tarfile.open(a1, "r:gz") as tf:
                names = [m.name for m in tf.getmembers() if m.isfile()]
            self.assertEqual(len(names), 5)

            r_ok = run([sys.executable, str(PACKAGER), "--verify", "--out-dir", str(out1)], check=False)
            self.assertEqual(r_ok.returncode, 0, r_ok.stderr)

            with open(a1, "ab") as fh:
                fh.write(b"tamper")
            r_bad = run([sys.executable, str(PACKAGER), "--verify", "--out-dir", str(out1)], check=False)
            self.assertNotEqual(r_bad.returncode, 0, "tampered archive must fail sha256 verification")

    def test_install_dry_run_renders_unit_without_side_effects(self):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            dummy = tmp / "dummy-bin"
            dummy.write_bytes(b"#!/bin/sh\nexit 0\n")
            dummy.chmod(0o755)
            prefix = tmp / "prefix"
            data_dir = tmp / "data"
            r = run([
                "bash", str(INSTALLER), "--dry-run", "--bin", str(dummy),
                "--prefix", str(prefix), "--data-dir", str(data_dir),
                "--user", "syncsvc", "--group", "syncgrp",
            ])
            self.assertIn("User=syncsvc", r.stdout)
            self.assertIn("Group=syncgrp", r.stdout)
            expected = f'ExecStart="{prefix}/bin/hoping-sync-server" --data-dir "{data_dir}" serve'
            self.assertIn(expected, r.stdout)
            self.assertFalse(prefix.exists(), "--dry-run must not create prefix directory")
            self.assertFalse(data_dir.exists(), "--dry-run must not create data directory")

    def test_uninstall_without_systemctl_removes_binary_and_preserves_data(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            prefix = root / "prefix"
            data_dir = root / "data"
            installed = prefix / "bin" / "hoping-sync-server"
            installed.parent.mkdir(parents=True)
            installed.write_text("binary")
            data_dir.mkdir()
            (data_dir / "ca.pem").write_text("keep")
            empty_path = root / "empty-path"
            empty_path.mkdir()
            for command in ("dirname", "rm"):
                target = shutil.which(command)
                assert target
                (empty_path / command).symlink_to(target)
            env = dict(os.environ, PATH=str(empty_path))
            result = run([
                "/bin/bash", str(INSTALLER), "--uninstall", "--prefix", str(prefix),
                "--data-dir", str(data_dir),
            ], env=env)
            self.assertEqual(result.returncode, 0)
            self.assertFalse(installed.exists())
            self.assertEqual((data_dir / "ca.pem").read_text(), "keep")

    def test_dry_run_uninstall_without_systemd_skips_systemctl(self):
        with tempfile.TemporaryDirectory() as td:
            prefix = Path(td) / "prefix"
            result = run([
                "bash", str(INSTALLER), "--dry-run", "--uninstall", "--no-systemd",
                "--prefix", str(prefix),
            ])
            self.assertNotIn("systemctl", result.stdout)
            self.assertIn("hoping-sync-server", result.stdout)
            self.assertFalse(prefix.exists())

    def test_uninstall_with_systemctl_logs_order_and_tolerates_failure(self):
        for fail in (False, True):
            with self.subTest(systemctl_fail=fail):
                with tempfile.TemporaryDirectory() as td:
                    root = Path(td)
                    prefix = root / "prefix"
                    data_dir = root / "data"
                    installed = prefix / "bin" / "hoping-sync-server"
                    installed.parent.mkdir(parents=True)
                    installed.write_text("binary")
                    data_dir.mkdir()
                    (data_dir / "ca.pem").write_text("keep")
                    fakebin = root / "fakebin"
                    fakebin.mkdir()
                    for command in ("dirname", "rm"):
                        target = shutil.which(command)
                        assert target
                        (fakebin / command).symlink_to(target)
                    log = root / "systemctl.log"
                    fail_flag = root / "fail-flag"
                    if fail:
                        fail_flag.write_text("1")
                    systemctl = fakebin / "systemctl"
                    systemctl.write_text(
                        "#!/bin/sh\n"
                        "{\n"
                        "    printf 'systemctl'\n"
                        "    for arg in \"$@\"; do printf ' %s' \"$arg\"; done\n"
                        "    printf '\\n'\n"
                        "    if [ -e \"$HS_BIN_PATH\" ]; then\n"
                        "        echo binary=present\n"
                        "    else\n"
                        "        echo binary=gone\n"
                        "    fi\n"
                        "} >> \"$HS_LOG\"\n"
                        "if [ -e \"$HS_FAIL_FLAG\" ]; then exit 1; fi\n"
                        "exit 0\n"
                    )
                    systemctl.chmod(0o755)
                    env = dict(
                        os.environ,
                        PATH=str(fakebin),
                        HS_BIN_PATH=str(installed),
                        HS_LOG=str(log),
                        HS_FAIL_FLAG=str(fail_flag),
                    )
                    result = run([
                        "/bin/bash", str(INSTALLER), "--uninstall",
                        "--prefix", str(prefix), "--data-dir", str(data_dir),
                    ], env=env, check=False)
                    self.assertEqual(result.returncode, 0)
                    self.assertFalse(installed.exists())
                    self.assertEqual((data_dir / "ca.pem").read_text(), "keep")
                    # 假 systemctl 记录调用时二进制是否仍在，锁定顺序：
                    # disable（二进制在）-> 删除 unit 与二进制 -> daemon-reload（二进制已删）。
                    self.assertEqual(
                        log.read_text().splitlines(),
                        [
                            "systemctl disable --now hoping-sync-server.service",
                            "binary=present",
                            "systemctl daemon-reload",
                            "binary=gone",
                        ],
                    )

    def test_unit_quotes_paths_for_systemd(self):
        with tempfile.TemporaryDirectory(prefix="server install ") as td:
            root = Path(td)
            dummy = root / "dummy-bin"
            dummy.write_text("#!/bin/sh\nexit 0\n")
            dummy.chmod(0o755)
            prefix = root / 'prefix space%\\"quoted'
            data_dir = root / 'data space%\\"quoted'
            result = run([
                "bash", str(INSTALLER), "--dry-run", "--bin", str(dummy),
                "--prefix", str(prefix), "--data-dir", str(data_dir),
            ])
            expected_bin = str(prefix / "bin" / "hoping-sync-server").replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"')
            expected_data = str(data_dir).replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"')
            expected = f'ExecStart="{expected_bin}" --data-dir "{expected_data}" serve'
            self.assertIn(expected, result.stdout)

            analyzer = shutil.which("systemd-analyze")
            if analyzer:
                clean_bin = root / "clean-bin"
                clean_prefix = root / "clean prefix"
                clean_bin.write_text("#!/bin/sh\nexit 0\n")
                clean_bin.chmod(0o755)
                verify_result = run([
                    "bash", str(INSTALLER), "--dry-run", "--bin", str(clean_bin),
                    "--prefix", str(clean_prefix), "--data-dir", str(data_dir),
                ])
                exe_path = clean_prefix / "bin" / "hoping-sync-server"
                exe_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(clean_bin, exe_path)
                exec_line = next(line for line in verify_result.stdout.splitlines() if line.startswith("ExecStart="))
                unit_path = root / "verify.service"
                unit_path.write_text(
                    f"[Unit]\nDescription=quote verify\n[Service]\nType=simple\n{exec_line}\n",
                    encoding="utf-8",
                )
                verify = run([analyzer, "verify", str(unit_path)], check=False)
                self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)

    def test_real_sandbox_install_and_upgrade_preserves_keys(self):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            prefix = tmp / "usr-local"
            data_dir = tmp / "data"
            sync_root = tmp / "sync-root"
            sync_root.mkdir()

            base_cmd = [
                "bash", str(INSTALLER), "--bin", str(self.server_bin),
                "--prefix", str(prefix), "--data-dir", str(data_dir), "--no-systemd",
            ]
            r1 = run(base_cmd)
            self.assertIn("安装完成", r1.stdout)
            installed = prefix / "bin" / "hoping-sync-server"
            self.assertTrue(installed.is_file() and os.access(installed, os.X_OK))
            for name in ("server.toml", "server.sqlite3", "ca.pem", "ca-key.pem", "server-key.pem"):
                self.assertTrue((data_dir / name).is_file(), f"missing {name}")
            self.assertEqual((data_dir / "ca-key.pem").stat().st_mode & 0o777, 0o600)
            key_before = (data_dir / "ca-key.pem").read_bytes()

            run([str(installed), "--data-dir", str(data_dir), "space", "add", "--name", "docs", "--root", str(sync_root)])
            status = json.loads(run([str(installed), "--data-dir", str(data_dir), "status", "--json"]).stdout)
            self.assertEqual(len(status["spaces"]), 1)

            # Upgrade with --no-init keeps configuration, database and CA intact.
            run(base_cmd + ["--no-init", "--no-start"])
            self.assertEqual((data_dir / "ca-key.pem").read_bytes(), key_before)
            status2 = json.loads(run([str(installed), "--data-dir", str(data_dir), "status", "--json"]).stdout)
            self.assertEqual(status2["spaces"][0]["name"], "docs")

            # A broken candidate failing init must not clobber the installed binary.
            broken = tmp / "broken-server"
            broken.write_text("#!/bin/sh\necho candidate-crash >&2\nexit 139\n")
            broken.chmod(0o755)
            before_hash = hashlib.sha256(installed.read_bytes()).hexdigest()
            bad_run = run(base_cmd + ["--bin", str(broken)], check=False)
            self.assertNotEqual(bad_run.returncode, 0)
            self.assertEqual(hashlib.sha256(installed.read_bytes()).hexdigest(), before_hash)
            self.assertFalse(list((prefix / "bin").glob(".hoping-sync-server.install.*")))

            # Entrypoint delegates non-serve commands to server binary via env override.
            env = dict(os.environ, HOPING_SYNC_SERVER_BIN=str(installed), HOPING_SYNC_DATA_DIR=str(data_dir))
            r_ep = run(["sh", str(ENTRYPOINT), "--data-dir", str(data_dir), "protocol-version"], env=env)
            self.assertIn("protocol 1.2", r_ep.stdout)

    def test_server_sigterm_exits_gracefully_with_code_zero(self):
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td) / "data"
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            s.close()
            run([str(self.server_bin), "--data-dir", str(data_dir), "init", "--listen", f"127.0.0.1:{port}"])
            proc = subprocess.Popen(
                [str(self.server_bin), "--data-dir", str(data_dir), "serve"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                deadline = time.time() + 5
                while True:
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                            break
                    except OSError:
                        if time.time() > deadline:
                            raise AssertionError("server did not start listening")
                        time.sleep(0.05)
                proc.send_signal(signal.SIGTERM)
                out, err = proc.communicate(timeout=5)
                self.assertEqual(proc.returncode, 0, f"SIGTERM exit={proc.returncode}\n{out}\n{err}")
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()


if __name__ == "__main__":
    unittest.main(verbosity=2)
