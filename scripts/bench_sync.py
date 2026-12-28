#!/usr/bin/env python3
"""服务端同步性能基准脚本（真实二进制，纯标准库）。

用法：
  python3 scripts/bench_sync.py --server-bin target/debug/hoping-sync-server --client-bin target/debug/hoping-sync-client

输出 JSON 指标：海量小文件初始上传/下载与增量上传、大文件上传与下载、跨路径秒传。
支持 --server-bin / --client-bin 指向任意历史构建，用于改造前后严格 A/B 对比。
"""

import argparse
import json
import os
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
            time.sleep(0.03)


def sync_once(client_bin, bundle, local_root, data_dir):
    r = run([client_bin, "sync-once", "--bundle", str(bundle), "--local-root", str(local_root), "--data-dir", str(data_dir)])
    return json.loads(r.stdout)


def sync_until_idle(client_bin, bundle, local_root, data_dir, max_rounds=30):
    """Loop sync-once until no uploads/downloads/conflicts remain; returns aggregate stats."""
    t0 = time.perf_counter()
    total_up, total_dl, total_del, rounds = 0, 0, 0, 0
    up_bytes, dl_bytes = 0, 0
    last_report = None
    for _ in range(max_rounds):
        r = sync_once(client_bin, bundle, local_root, data_dir)
        last_report = r
        rounds += 1
        total_up += r["uploaded_files"]
        total_dl += r["downloaded_files"]
        total_del += r["deleted_files"]
        up_bytes += r["bytes_uploaded"]
        dl_bytes += r["bytes_downloaded"]
        if r["uploaded_files"] == 0 and r["downloaded_files"] == 0 and r["conflicts"] == 0 and r["deleted_files"] == 0:
            # One extra confirmation round? No: reaching zero work in a round means converged.
            break
    return {
        "rounds": rounds,
        "seconds": round(time.perf_counter() - t0, 4),
        "uploaded_files": total_up,
        "downloaded_files": total_dl,
        "bytes_uploaded": up_bytes,
        "bytes_downloaded": dl_bytes,
        "last_report": last_report,
    }


def write_small_tree(root: Path, count: int, size: int, compressible: bool = False):
    """`compressible` mimics text/source/config trees; default is incompressible random data."""
    for i in range(count):
        sub = root / f"dir-{i % 64:03d}"
        sub.mkdir(parents=True, exist_ok=True)
        if compressible:
            line = f"file {i}: small file payload for compression benchmark\n".encode()
            payload = (line * (size // len(line) + 1))[:size]
        else:
            payload = os.urandom(size)
        (sub / f"f-{i:06d}.bin").write_bytes(payload)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-bin", default=str(ROOT / "target/debug/hoping-sync-server"))
    parser.add_argument("--client-bin", default=str(ROOT / "target/debug/hoping-sync-client"))
    parser.add_argument("--small-files", type=int, default=1500)
    parser.add_argument("--small-size", type=int, default=16 * 1024)
    parser.add_argument("--delta-files", type=int, default=150)
    parser.add_argument("--large-mib", type=int, default=128)
    parser.add_argument("--small-compressible", action="store_true", help="use compressible small-file content instead of random bytes")
    parser.add_argument("--work-dir")
    args = parser.parse_args()

    if not 0 <= args.delta_files <= args.small_files or args.small_size < 1 or args.large_mib < 1:
        parser.error("需要 0 <= delta-files <= small-files，文件大小必须为正")
    server_bin = str(Path(args.server_bin).resolve())
    client_bin = str(Path(args.client_bin).resolve())
    tmp_cm = tempfile.TemporaryDirectory(prefix="hs-bench-", dir="/tmp") if not args.work_dir else None
    base = Path(args.work_dir) if args.work_dir else Path(tmp_cm.name)
    base.mkdir(parents=True, exist_ok=True)

    srv_proc = None
    metrics = {}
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
        run([server_bin, "--data-dir", str(sdata), "client", "invite", "--space", "docs", "--device", "bench-a", "--server-addr", addr, "--out", str(ba)])
        run([server_bin, "--data-dir", str(sdata), "client", "invite", "--space", "docs", "--device", "bench-b", "--server-addr", addr, "--out", str(bb)])

        srv_proc = subprocess.Popen([server_bin, "--data-dir", str(sdata), "serve"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        wait_port(port)

        # 1. Small files initial upload A->S and download S->B (loop until converged)
        write_small_tree(aroot, args.small_files, args.small_size, args.small_compressible)
        r_up = sync_until_idle(client_bin, ba, aroot, base / "a-data")
        assert r_up["uploaded_files"] == args.small_files, f"small upload mismatch: {r_up}"

        r_dl = sync_until_idle(client_bin, bb, broot, base / "b-data")
        assert r_dl["downloaded_files"] == args.small_files, f"small download mismatch: {r_dl}"

        metrics["small_initial_upload"] = {
            "files": args.small_files,
            "seconds": r_up["seconds"],
            "rounds": r_up["rounds"],
            "files_per_sec": round(args.small_files / r_up["seconds"], 1),
            "bytes": args.small_files * args.small_size,
            "wire_bytes": r_up["bytes_uploaded"],
            "compressible": args.small_compressible,
        }
        metrics["small_initial_download"] = {
            "files": args.small_files,
            "seconds": r_dl["seconds"],
            "rounds": r_dl["rounds"],
            "files_per_sec": round(args.small_files / r_dl["seconds"], 1),
            "wire_bytes": r_dl["bytes_downloaded"],
        }

        # 2. Small files delta upload (modify subset + add subset)
        for i in range(args.delta_files):
            sub = aroot / f"dir-{i % 64:03d}"
            (sub / f"f-{i:06d}.bin").write_bytes(os.urandom(args.small_size))
        t0 = time.perf_counter()
        r_delta = sync_until_idle(client_bin, ba, aroot, base / "a-data")
        t_delta = time.perf_counter() - t0
        assert r_delta["uploaded_files"] == args.delta_files
        caught_up = sync_until_idle(client_bin, bb, broot, base / "b-data")
        assert caught_up["downloaded_files"] == args.delta_files
        metrics["small_delta_upload"] = {
            "files": args.delta_files,
            "seconds": round(t_delta, 4),
            "reported_uploaded": r_delta["uploaded_files"],
        }

        # 3. Idle sync round (no changes) — measures scan + store + batch round-trip overhead
        t0 = time.perf_counter()
        sync_once(client_bin, ba, aroot, base / "a-data")
        t_idle = time.perf_counter() - t0
        metrics["idle_sync_round"] = {"seconds": round(t_idle, 4)}

        # 4. Large file upload A and download B
        large_bytes = args.large_mib * 1024 * 1024
        block = os.urandom(4 * 1024 * 1024)
        with open(aroot / "large.bin", "wb") as f:
            remaining = large_bytes
            while remaining > 0:
                n = min(remaining, len(block))
                f.write(block[:n])
                remaining -= n
        t0 = time.perf_counter()
        r_lup = sync_once(client_bin, ba, aroot, base / "a-data")
        t_lup = time.perf_counter() - t0
        assert r_lup["bytes_uploaded"] == large_bytes, f"large upload bytes mismatch: {r_lup['bytes_uploaded']}"
        metrics["large_upload"] = {
            "mib": args.large_mib,
            "seconds": round(t_lup, 4),
            "mib_per_sec": round(args.large_mib / t_lup, 1),
        }

        t0 = time.perf_counter()
        r_ldl = sync_once(client_bin, bb, broot, base / "b-data")
        t_ldl = time.perf_counter() - t0
        assert r_ldl["downloaded_files"] == 1 and r_ldl["bytes_downloaded"] == large_bytes
        assert (broot / "large.bin").stat().st_size == large_bytes
        metrics["large_download"] = {
            "mib": args.large_mib,
            "seconds": round(t_ldl, 4),
            "mib_per_sec": round(args.large_mib / t_ldl, 1),
        }

        # 5. Cross-path instant upload (same content at another path on A)
        (aroot / "dup").mkdir(parents=True, exist_ok=True)
        os.link(aroot / "large.bin", aroot / "dup" / "large-copy.bin")
        # hardlink shares mtime/size but client hashes content — identical bytes, expected 0 network bytes
        t0 = time.perf_counter()
        r_inst = sync_once(client_bin, ba, aroot, base / "a-data")
        t_inst = time.perf_counter() - t0
        metrics["cross_path_instant_upload"] = {
            "mib": args.large_mib,
            "seconds": round(t_inst, 4),
            "network_bytes_uploaded": r_inst["bytes_uploaded"],
            "reused_bytes": r_inst["reused_bytes"],
        }
        assert r_inst["bytes_uploaded"] == 0, f"instant upload should send 0 bytes: {r_inst}"

        # 6. Multi-client simultaneous identical file upload (collision regression guard)
        aroot_c = base / "c-root"
        aroot_c.mkdir(parents=True, exist_ok=True)
        bc = base / "c.json"
        run([server_bin, "--data-dir", str(sdata), "client", "invite", "--space", "docs", "--device", "bench-c", "--server-addr", addr, "--out", str(bc)])
        same_payload = os.urandom(2 * 1024 * 1024)
        (aroot_c / "shared-c.bin").write_bytes(same_payload)
        # Pick a brand new filename on both clients simultaneously
        name = "simultaneous-collision.bin"
        (aroot / name).write_bytes(same_payload)
        (aroot_c / name).write_bytes(same_payload)
        p1 = subprocess.Popen([client_bin, "sync-once", "--bundle", str(ba), "--local-root", str(aroot), "--data-dir", str(base / "a-data")], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        p2 = subprocess.Popen([client_bin, "sync-once", "--bundle", str(bc), "--local-root", str(aroot_c), "--data-dir", str(base / "c-data")], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        out1, err1 = p1.communicate(timeout=120)
        out2, err2 = p2.communicate(timeout=120)
        # Sync other client once more so both converge on server truth
        run([client_bin, "sync-once", "--bundle", str(ba), "--local-root", str(aroot), "--data-dir", str(base / "a-data")])
        run([client_bin, "sync-once", "--bundle", str(bc), "--local-root", str(aroot_c), "--data-dir", str(base / "c-data")])
        collision_ok = (sroot / name).exists() and (aroot / name).read_bytes() == same_payload and (aroot_c / name).read_bytes() == same_payload
        assert p1.returncode == p2.returncode == 0 and collision_ok, "并发上传未收敛"
        metrics["concurrent_identical_upload_converged"] = collision_ok

        srv_proc.terminate()
        srv_proc.communicate(timeout=8)
        srv_proc = None
        metrics["ok"] = True
        print(json.dumps(metrics, ensure_ascii=False, indent=2))
        return 0
    finally:
        if srv_proc is not None and srv_proc.poll() is None:
            srv_proc.kill()
            srv_proc.wait()
        if tmp_cm is not None:
            tmp_cm.cleanup()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (AssertionError, RuntimeError, OSError) as err:
        print(f"基准测试失败：{err}", file=sys.stderr)
        sys.exit(1)
