#!/usr/bin/env python3
"""Docker 容器端到端冒烟：映射端口给宿主机客户端、bind mount 外部写入推送、docker stop SIGTERM 退出码与卷持久化。

供 Linux CI（原生 Docker 与内核 inotify bind mount 传播）使用：
  python3 scripts/smoke_server_container.py --image hoping-sync-server:ci --client-bin target/debug/hoping-sync-client
"""

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def run(cmd, check=True, timeout=120):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"命令失败 {cmd}:\nstdout={r.stdout}\nstderr={r.stderr}")
    return r


def wait_port(port, timeout=15):
    deadline = time.time() + timeout
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                return
        except OSError:
            if time.time() > deadline:
                raise RuntimeError(f"容器映射端口 {port} 在 {timeout}s 内未监听")
            time.sleep(0.1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="hoping-sync-server:ci")
    parser.add_argument("--client-bin", default="target/debug/hoping-sync-client")
    args = parser.parse_args()

    client_bin = str(Path(args.client_bin).resolve())
    name = f"hs-container-ci-{os.getpid()}"
    tmp = Path(tempfile.mkdtemp(prefix="hs-docker-e2e-"))
    data_dir = tmp / "data"
    sync_dir = tmp / "sync"
    data_dir.mkdir(mode=0o777)
    sync_dir.mkdir(mode=0o777)
    data_dir.chmod(0o777)
    sync_dir.chmod(0o777)

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()

    srv_bin_in_container = "/usr/local/bin/hoping-sync-server"
    procs = []
    try:
        run([
            "docker", "run", "-d", "--name", name,
            "-p", f"127.0.0.1:{port}:8443",
            "-e", "HOPING_SYNC_LISTEN=0.0.0.0:8443",
            "-v", f"{data_dir}:/data",
            "-v", f"{sync_dir}:/srv/sync",
            args.image, "serve",
        ], timeout=60)
        wait_port(port)
        print("[OK] container started and listening on mapped port", flush=True)

        run(["docker", "exec", name, srv_bin_in_container, "--data-dir", "/data",
             "space", "add", "--name", "docs", "--root", "/srv/sync", "--delete-propagation"])
        bundles = []
        for dev in ("ca", "cb"):
            out = f"/tmp/{dev}.json"
            run(["docker", "exec", name, srv_bin_in_container, "--data-dir", "/data",
                 "client", "invite", "--space", "docs", "--device", dev,
                 "--server-addr", f"127.0.0.1:{port}", "--out", out])
            host_out = tmp / f"{dev}.json"
            run(["docker", "cp", f"{name}:{out}", str(host_out)])
            bundles.append(host_out)
        print("[OK] space created and enrollment bundles exported via docker cp", flush=True)

        # 1. Host client A uploads into container -> visible in host bind mount.
        a_root, b_root = tmp / "a-root", tmp / "b-root"
        a_root.mkdir(); b_root.mkdir()
        (a_root / "from-a.txt").write_text("hello from host A", encoding="utf-8")
        ra = json.loads(run([client_bin, "sync-once", "--bundle", str(bundles[0]),
                             "--local-root", str(a_root), "--data-dir", str(tmp / "da")]).stdout)
        assert ra["uploaded_files"] == 1, ra
        assert (sync_dir / "from-a.txt").read_text(encoding="utf-8") == "hello from host A"
        print("[OK] client upload lands in bind-mounted host directory", flush=True)

        # 2. Host client B daemon receives host-side external edit to bind-mounted sync dir.
        daemon_b = subprocess.Popen(
            [client_bin, "run", "--bundle", str(bundles[1]), "--local-root", str(b_root),
             "--data-dir", str(tmp / "db"), "--poll-ms", "800"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        procs.append(daemon_b)
        time.sleep(0.5)
        (sync_dir / "external-on-bind.txt").write_text("written on host into bind mount", encoding="utf-8")
        deadline = time.time() + 10
        while not (b_root / "external-on-bind.txt").exists():
            if time.time() > deadline:
                raise RuntimeError("bind mount 上的外部写入未通过容器内 watcher 推送给客户端 B")
            time.sleep(0.05)
        print("[OK] bind-mount external write observed by container watcher and pushed to client B", flush=True)

        # Read CA bytes through container exec (file inside is root:0600).
        ca_before = subprocess.run(["docker", "exec", name, "cat", "/data/ca.pem"], check=True, capture_output=True).stdout

        # 3. docker stop (SIGTERM to PID 1) must exit cleanly with code 0; state persists across restart.
        run(["docker", "stop", "--time", "10", name], timeout=30)
        exit_code = run(["docker", "inspect", "-f", "{{.State.ExitCode}}", name]).stdout.strip()
        if exit_code != "0":
            raise RuntimeError(f"容器 docker stop 退出码为 {exit_code}（期望 0），说明 SIGTERM 未优雅处理")

        daemon_b.send_signal(signal.SIGTERM)
        daemon_b.communicate(timeout=8)
        if daemon_b.returncode != 0:
            raise RuntimeError(f"客户端后台进程退出码非 0：{daemon_b.returncode}")
        procs.remove(daemon_b)
        print("[OK] docker stop sends SIGTERM -> PID1 exits with code 0", flush=True)

        run(["docker", "start", name])
        wait_port(port)
        ca_after = subprocess.run(["docker", "exec", name, "cat", "/data/ca.pem"], check=True, capture_output=True).stdout
        (sync_dir / "after-restart.txt").write_text("persisted after container restart", encoding="utf-8")
        # Old bundle (pinned old CA) still trusted after container restart because /data volume persisted CA.
        # Server performs initial external-root reconcile asynchronously after serve starts, so poll sync-once.
        delivered = False
        for _ in range(25):
            run([client_bin, "sync-once", "--bundle", str(bundles[1]), "--local-root", str(b_root),
                 "--data-dir", str(tmp / "db")])
            if (b_root / "after-restart.txt").is_file():
                delivered = True
                break
            time.sleep(0.3)
        assert delivered, f"重启后外部文件未同步到客户端，B 目录内容：{list(b_root.iterdir())}"
        assert ca_after == ca_before, "重启前后 CA 证书发生变化，说明 /data 卷未持久化"
        print("[OK] container restart preserves /data CA and SQLite volume state", flush=True)
        print(json.dumps({"ok": True}, indent=2), flush=True)
        return 0
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
                p.wait()
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=30)
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, AssertionError, subprocess.TimeoutExpired) as err:
        print(f"容器端到端测试失败：{err}", file=sys.stderr)
        sys.exit(1)
