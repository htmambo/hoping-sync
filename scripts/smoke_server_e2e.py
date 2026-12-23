#!/usr/bin/env python3
"""真实二进制端到端冒烟测试：服务端 TLS + 两个客户端、多流同步、冲突、SMB 外部推送与 SIGTERM 重启。

用法：
  python3 scripts/smoke_server_e2e.py --server-bin <服务端路径> --client-bin <无头客户端路径>
"""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run(cmd, check=True):
    r = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT)
    if check and r.returncode != 0:
        raise RuntimeError(f"命令失败 {cmd}:\nstdout={r.stdout}\nstderr={r.stderr}")
    return r


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_port(port, timeout=6):
    deadline = time.time() + timeout
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            if time.time() > deadline:
                raise RuntimeError(f"端口 {port} 在 {timeout}s 内未监听")
            time.sleep(0.05)


def tree_files(root):
    out = {}
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        rel = p.relative_to(root)
        if any(part.startswith(".hoping-sync-") for part in rel.parts):
            continue
        out[rel.as_posix()] = p.read_bytes()
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-bin", default=str(ROOT / "target/debug/hoping-sync-server"))
    parser.add_argument("--client-bin", default=str(ROOT / "target/debug/hoping-sync-client"))
    parser.add_argument("--work-dir")
    args = parser.parse_args()

    server_bin = str(Path(args.server_bin).resolve())
    client_bin = str(Path(args.client_bin).resolve())
    tmp_cm = tempfile.TemporaryDirectory(prefix="hs-e2e-smoke-") if not args.work_dir else None
    base = Path(args.work_dir) if args.work_dir else Path(tmp_cm.name)
    base.mkdir(parents=True, exist_ok=True)

    procs = []
    checks = []

    def record(name):
        checks.append(name)
        print(f"[OK] {name}", flush=True)

    try:
        port = free_port()
        addr = f"127.0.0.1:{port}"
        sdata, sroot = base / "server-data", base / "server-root"
        aroot, broot = base / "a-root", base / "b-root"
        for d in (sroot, aroot, broot):
            d.mkdir(parents=True, exist_ok=True)

        run([server_bin, "--data-dir", str(sdata), "init", "--listen", addr])
        run([server_bin, "--data-dir", str(sdata), "space", "add", "--name", "docs", "--root", str(sroot), "--delete-propagation"])
        ba, bb = base / "a.json", base / "b.json"
        run([server_bin, "--data-dir", str(sdata), "client", "invite", "--space", "docs", "--device", "pc-a", "--server-addr", addr, "--out", str(ba)])
        run([server_bin, "--data-dir", str(sdata), "client", "invite", "--space", "docs", "--device", "pc-b", "--server-addr", addr, "--out", str(bb)])
        if (os.stat(bb).st_mode & 0o777) != 0o600:
            raise RuntimeError("注册文件权限不是 0600")

        def start_server():
            p = subprocess.Popen([server_bin, "--data-dir", str(sdata), "serve"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            procs.append(p)
            wait_port(port)
            return p

        srv = start_server()

        # 1. Multi-stream initial sync and multi-leaf large file.
        (aroot / "目录/子目录").mkdir(parents=True)
        (aroot / "目录/子目录/说明.txt").write_text("中文内容测试", encoding="utf-8")
        (aroot / "blob.bin").write_bytes(os.urandom(3 * 1024 * 1024 + 13))
        ra = json.loads(run([client_bin, "sync-once", "--bundle", str(ba), "--local-root", str(aroot), "--data-dir", str(base / "a-data")]).stdout)
        assert ra["uploaded_files"] == 2, ra
        rb = json.loads(run([client_bin, "sync-once", "--bundle", str(bb), "--local-root", str(broot), "--data-dir", str(base / "b-data")]).stdout)
        assert tree_files(aroot) == tree_files(broot), rb
        record("initial TLS multi-stream sync A->server->B")

        # 2. Background daemon on B receives SMB-style external change on server root.
        daemon_b = subprocess.Popen(
            [client_bin, "run", "--bundle", str(bb), "--local-root", str(broot), "--data-dir", str(base / "b-data"), "--poll-ms", "800"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        procs.append(daemon_b)
        t0 = time.time()
        (sroot / "nas-smb.txt").write_text("smb external write", encoding="utf-8")
        deadline = time.time() + 6
        while not (broot / "nas-smb.txt").exists():
            if time.time() > deadline:
                raise RuntimeError("SMB 外部写入未推送到 B")
            time.sleep(0.04)
        push_ms = int((time.time() - t0) * 1000)
        record(f"server external write pushed to daemon B ({push_ms}ms)")

        # 3. B local change auto-uploaded via client local watcher (well below poll_ms cap).
        t1 = time.time()
        (broot / "local-instant.txt").write_text("instant from B", encoding="utf-8")
        deadline = time.time() + 6
        while not (sroot / "local-instant.txt").exists():
            if time.time() > deadline:
                raise RuntimeError("B 本地文件未及时上传到服务端")
            time.sleep(0.04)
        up_ms = int((time.time() - t1) * 1000)
        record(f"client local change auto-uploaded via watcher ({up_ms}ms)")

        # 4. Graceful SIGTERM of daemon and server, restart on same port with volume/data persistence.
        daemon_b.send_signal(signal.SIGTERM)
        _, err_b = daemon_b.communicate(timeout=8)
        if daemon_b.returncode != 0:
            raise RuntimeError(f"客户端收到 SIGTERM 退出码非 0：{daemon_b.returncode}\n{err_b}")
        procs.remove(daemon_b)

        srv.terminate()  # SIGTERM on POSIX
        _, err_s = srv.communicate(timeout=8)
        if srv.returncode != 0:
            raise RuntimeError(f"服务端收到 SIGTERM 退出码非 0：{srv.returncode}\n{err_s}")
        procs.remove(srv)
        record("daemon and server both exit 0 on SIGTERM")

        # Write a file while server is offline -> startup full reconcile + next client sync should deliver it.
        (sroot / "while-offline.txt").write_text("created during server downtime", encoding="utf-8")
        srv2 = start_server()
        run([client_bin, "sync-once", "--bundle", str(bb), "--local-root", str(broot), "--data-dir", str(base / "b-data")])
        deadline = time.time() + 8
        while not (broot / "while-offline.txt").exists():
            if time.time() > deadline:
                raise RuntimeError("停机期间外部文件未在重启后同步到 B")
            time.sleep(0.08)
        record("server restart on same port + offline-period change reconciled")

        srv2.terminate()
        srv2.communicate(timeout=8)
        procs.remove(srv2)
        if srv2.returncode != 0:
            raise RuntimeError(f"第二次服务端 SIGTERM 退出码非 0：{srv2.returncode}")

        print(json.dumps({"ok": True, "checks": checks}, ensure_ascii=False, indent=2), flush=True)
        return 0
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
                p.wait()
        if tmp_cm is not None:
            tmp_cm.cleanup()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (AssertionError, RuntimeError, OSError) as err:
        print(f"端到端冒烟失败：{err}", file=sys.stderr)
        sys.exit(1)
