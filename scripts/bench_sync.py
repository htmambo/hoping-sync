#!/usr/bin/env python3
"""服务端同步性能基准脚本（真实二进制，纯标准库）。

用法：
  python3 scripts/bench_sync.py --server-bin target/release/hoping-sync-server --client-bin target/release/hoping-sync-client
  python3 scripts/bench_sync.py --suite extra --json-out /tmp/bench-extra.json

场景套件：
  default              小文件初始上传/下载、增量上传、空闲轮、大文件上传/下载、跨路径秒传、并发冲突
  extra                tiny_dl_4k、ranged_dl_rtt（RTT/限速中继）、smallpack_mass_upload、longpoll_fanout
  all                  default + extra

--repetitions N 会把每个场景独立重复 N 次（每次全新服务器/空间），输出 runs 与中位数汇总；
默认 repetitions=1 且套件为 default 时，输出与历史单次 JSON 字段完全一致。

支持 --server-bin / --client-bin 指向任意历史构建，用于改造前后严格 A/B 对比。
"""

import argparse
import hashlib
import json
import os
import random
import selectors
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections import deque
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


def wait_port(port, timeout=10):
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
    """循环 sync-once 直到无上传/下载/冲突；返回聚合统计。"""
    t0 = time.perf_counter()
    total_up = total_dl = total_del = rounds = 0
    up_bytes = dl_bytes = 0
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


def write_small_tree(root, count, size, compressible=False, size_jitter=0):
    """compressible 模拟文本/配置树；默认不可压缩随机数据。

    size_jitter > 0 时每个文件大小在 [size-jitter, size+jitter] 内波动（最小 1 字节）。
    """
    rng = random.Random(0x5EED)
    for i in range(count):
        sub = root / f"dir-{i % 64:03d}"
        sub.mkdir(parents=True, exist_ok=True)
        n = size
        if size_jitter > 0:
            n = max(1, size + rng.randint(-size_jitter, size_jitter))
        if compressible:
            line = f"file {i}: small file payload for compression benchmark\n".encode()
            payload = (line * (n // len(line) + 1))[:n]
        else:
            payload = os.urandom(n)
        (sub / f"f-{i:06d}.bin").write_bytes(payload)


def write_big_file(path, total, block):
    with open(path, "wb") as f:
        remaining = total
        while remaining > 0:
            n = min(remaining, len(block))
            f.write(block[:n])
            remaining -= n


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def pctl(values, q):
    if not values:
        return None
    sv = sorted(values)
    idx = min(len(sv) - 1, max(0, int(round(q * (len(sv) - 1)))))
    return sv[idx]


def fd_count(pid):
    try:
        return len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        pass
    try:
        out = subprocess.run(["lsof", "-a", "-p", str(pid)], capture_output=True, text=True, timeout=5).stdout
        return max(0, sum(1 for _ in out.splitlines()) - 1)
    except Exception:
        return -1


class ServerHandle:
    """单场景独立的临时服务端：init + space add + serve。"""

    def __init__(self, server_bin, base):
        self.port = free_port()
        self.addr = f"127.0.0.1:{self.port}"
        self.data_dir = base / "server-data"
        self.root = base / "server-root"
        self.root.mkdir(parents=True, exist_ok=True)
        run([server_bin, "--data-dir", str(self.data_dir), "init", "--listen", self.addr])
        run([server_bin, "--data-dir", str(self.data_dir), "space", "add", "--name", "docs",
             "--root", str(self.root), "--delete-propagation"])
        self.proc = subprocess.Popen(
            [server_bin, "--data-dir", str(self.data_dir), "serve"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        wait_port(self.port)

    def terminate(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.communicate(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


def invite(server_bin, server, device, out, server_addr=None):
    run([server_bin, "--data-dir", str(server.data_dir), "client", "invite",
         "--space", "docs", "--device", device,
         "--server-addr", server_addr or server.addr, "--out", str(out)])


class TcpRelay:
    """单线程 selectors TCP 中继：双向到期队列模拟 RTT，全局 pacing 时钟模拟总限速。

    所有多路连接共享一条 pacing 管道：发送按字节数推进全局时钟，总吞吐严格
    不超过限速值，多流下载与新建 TLS 握手都不会饿死；读取侧用全局积压上限
    做准入控制，内存有界；每次 flush 轮转起点，保证各连接公平。
    """

    BURST = 512 * 1024
    CHUNK = 16 * 1024

    def __init__(self, target_host, target_port, rtt_ms=80.0, mbps=100.0):
        self.target = (target_host, target_port)
        self.delay = max(rtt_ms, 0.0) / 2000.0
        self.rate = mbps * 125000.0 if mbps and mbps > 0 else 0.0
        # 积压准入上限取带宽时延积压（BDP）与 512KiB 的较大值，
        # 保证高 RTT 下管道仍能被填满、有效吞吐逼近限速值。
        self.backlog_cap = max(512 * 1024, int(self.rate * self.delay * 2)) if self.rate else 0
        self.sel = selectors.DefaultSelector()
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.listener.setblocking(False)
        self.port = self.listener.getsockname()[1]
        self.sel.register(self.listener, selectors.EVENT_READ, "listen")
        self.conns = {}
        self.queues = {}
        self.queued = 0
        self.pace = 0.0
        self._rr = 0
        self.pending_close = set()
        self.stop_flag = False
        self.thread = None

    def start(self):
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_flag = True
        if self.thread is not None:
            self.thread.join(timeout=3)
        try:
            self.listener.close()
        except OSError:
            pass
        for sock in list(self.conns):
            self._teardown(sock)

    def _loop(self):
        while not self.stop_flag:
            timeout = self._select_timeout()
            try:
                events = self.sel.select(timeout)
            except (OSError, ValueError):
                continue
            now = time.perf_counter()
            for key, _mask in events:
                if key.data == "listen":
                    self._accept()
                else:
                    sock = key.fileobj
                    if sock.fileno() >= 0 and sock in self.conns:
                        self._read(sock)
            self._flush(time.perf_counter())
            self._drain_closes()

    def _select_timeout(self):
        now = time.perf_counter()
        timeout = 0.05
        for q in self.queues.values():
            if q:
                timeout = min(timeout, max(0.0, q[0][0] - now))
                break
        if self.rate and self.queued:
            if self.pace > now:
                timeout = min(timeout, max(0.0, self.pace - now))
            else:
                timeout = min(timeout, 0.002)
        return timeout

    def _accept(self):
        try:
            client_sock, _addr = self.listener.accept()
        except OSError:
            return
        try:
            server_sock = socket.create_connection(self.target, timeout=5)
        except OSError:
            client_sock.close()
            return
        for s in (client_sock, server_sock):
            s.setblocking(False)
            try:
                self.sel.register(s, selectors.EVENT_READ, "conn")
            except (KeyError, ValueError):
                pass
            self.conns[s] = server_sock if s is client_sock else client_sock
            self.queues[s] = deque()

    def _read(self, sock):
        peer = self.conns.get(sock)
        if peer is None:
            return
        if self.rate and self.queued >= self.backlog_cap:
            return
        rounds = 1 if self.rate else 16
        for _ in range(rounds):
            try:
                data = sock.recv(self.CHUNK)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                self._teardown(sock)
                return
            if not data:
                try:
                    self.sel.unregister(sock)
                except (KeyError, ValueError):
                    pass
                try:
                    sock.close()
                except OSError:
                    pass
                self.conns.pop(sock, None)
                self.queues.pop(sock, None)
                if peer in self.conns:
                    self.pending_close.add(peer)
                return
            self.queued += len(data)
            self.queues[peer].append([time.perf_counter() + self.delay, memoryview(data), 0])
            if self.rate and self.queued >= self.backlog_cap:
                return

    def _flush(self, now):
        if self.rate and self.pace > now:
            return
        socks = list(self.queues.keys())
        if socks:
            self._rr = (self._rr + 1) % len(socks)
            socks = socks[self._rr:] + socks[:self._rr]
        sent_total = 0
        for sock in socks:
            q = self.queues.get(sock)
            if not q:
                continue
            socket_sent = 0
            while q:
                item = q[0]
                if item[0] > now:
                    break
                mv, off = item[1], item[2]
                try:
                    sent = sock.send(mv[off:])
                except (BlockingIOError, InterruptedError):
                    break
                except OSError:
                    self._teardown(sock)
                    return
                sent_total += sent
                socket_sent += sent
                off += sent
                self.queued -= sent
                if off >= len(mv):
                    q.popleft()
                    if self.rate and socket_sent >= self.CHUNK * 8:
                        break
                else:
                    item[2] = off
                    break
            if self.rate and sent_total >= self.BURST:
                break
        if self.rate and sent_total:
            self.pace = now + sent_total / self.rate

    def _drain_closes(self):
        for sock in list(self.pending_close):
            if not self.queues.get(sock):
                self._teardown(sock)

    def _teardown(self, sock):
        peer = self.conns.pop(sock, None)
        for s in (sock, peer):
            if s is None:
                continue
            try:
                self.sel.unregister(s)
            except (KeyError, ValueError):
                pass
            try:
                s.close()
            except OSError:
                pass
            self.queues.pop(s, None)
            self.pending_close.discard(s)


def scenario_default(client_bin, server_bin, base, p):
    server = ServerHandle(server_bin, base)
    try:
        sroot = server.root
        aroot, broot = base / "a-root", base / "b-root"
        aroot.mkdir(parents=True, exist_ok=True)
        broot.mkdir(parents=True, exist_ok=True)
        ba, bb = base / "a.json", base / "b.json"
        invite(server_bin, server, "bench-a", ba)
        invite(server_bin, server, "bench-b", bb)

        # 1. 小文件初始上传 A->S 与下载 S->B（循环至收敛）
        write_small_tree(aroot, p.small_files, p.small_size, p.small_compressible)
        r_up = sync_until_idle(client_bin, ba, aroot, base / "a-data")
        assert r_up["uploaded_files"] == p.small_files, f"small upload mismatch: {r_up}"

        r_dl = sync_until_idle(client_bin, bb, broot, base / "b-data")
        assert r_dl["downloaded_files"] == p.small_files, f"small download mismatch: {r_dl}"

        metrics = {}
        metrics["small_initial_upload"] = {
            "files": p.small_files,
            "seconds": r_up["seconds"],
            "rounds": r_up["rounds"],
            "files_per_sec": round(p.small_files / r_up["seconds"], 1),
            "bytes": p.small_files * p.small_size,
            "wire_bytes": r_up["bytes_uploaded"],
            "compressible": p.small_compressible,
        }
        metrics["small_initial_download"] = {
            "files": p.small_files,
            "seconds": r_dl["seconds"],
            "rounds": r_dl["rounds"],
            "files_per_sec": round(p.small_files / r_dl["seconds"], 1),
            "wire_bytes": r_dl["bytes_downloaded"],
        }

        # 2. 小文件增量上传（修改子集）
        for i in range(p.delta_files):
            sub = aroot / f"dir-{i % 64:03d}"
            (sub / f"f-{i:06d}.bin").write_bytes(os.urandom(p.small_size))
        t0 = time.perf_counter()
        r_delta = sync_until_idle(client_bin, ba, aroot, base / "a-data")
        t_delta = time.perf_counter() - t0
        assert r_delta["uploaded_files"] == p.delta_files
        caught_up = sync_until_idle(client_bin, bb, broot, base / "b-data")
        assert caught_up["downloaded_files"] == p.delta_files
        metrics["small_delta_upload"] = {
            "files": p.delta_files,
            "seconds": round(t_delta, 4),
            "reported_uploaded": r_delta["uploaded_files"],
        }

        # 3. 空闲同步轮（无变化）
        t0 = time.perf_counter()
        sync_once(client_bin, ba, aroot, base / "a-data")
        t_idle = time.perf_counter() - t0
        metrics["idle_sync_round"] = {"seconds": round(t_idle, 4)}

        # 4. 大文件上传 A 与下载 B
        large_bytes = p.large_mib * 1024 * 1024
        block = os.urandom(4 * 1024 * 1024)
        write_big_file(aroot / "large.bin", large_bytes, block)
        t0 = time.perf_counter()
        r_lup = sync_once(client_bin, ba, aroot, base / "a-data")
        t_lup = time.perf_counter() - t0
        assert r_lup["bytes_uploaded"] == large_bytes, f"large upload bytes mismatch: {r_lup['bytes_uploaded']}"
        metrics["large_upload"] = {
            "mib": p.large_mib,
            "seconds": round(t_lup, 4),
            "mib_per_sec": round(p.large_mib / t_lup, 1),
        }

        t0 = time.perf_counter()
        r_ldl = sync_once(client_bin, bb, broot, base / "b-data")
        t_ldl = time.perf_counter() - t0
        assert r_ldl["downloaded_files"] == 1 and r_ldl["bytes_downloaded"] == large_bytes
        assert (broot / "large.bin").stat().st_size == large_bytes
        metrics["large_download"] = {
            "mib": p.large_mib,
            "seconds": round(t_ldl, 4),
            "mib_per_sec": round(p.large_mib / t_ldl, 1),
        }

        # 5. 跨路径秒传上传（同内容硬链接到新路径）
        (aroot / "dup").mkdir(parents=True, exist_ok=True)
        os.link(aroot / "large.bin", aroot / "dup" / "large-copy.bin")
        t0 = time.perf_counter()
        r_inst = sync_once(client_bin, ba, aroot, base / "a-data")
        t_inst = time.perf_counter() - t0
        metrics["cross_path_instant_upload"] = {
            "mib": p.large_mib,
            "seconds": round(t_inst, 4),
            "network_bytes_uploaded": r_inst["bytes_uploaded"],
            "reused_bytes": r_inst["reused_bytes"],
        }
        assert r_inst["bytes_uploaded"] == 0, f"instant upload should send 0 bytes: {r_inst}"

        # 6. 多客户端并发同内容上传（冲突回归守卫）
        aroot_c = base / "c-root"
        aroot_c.mkdir(parents=True, exist_ok=True)
        bc = base / "c.json"
        invite(server_bin, server, "bench-c", bc)
        same_payload = os.urandom(2 * 1024 * 1024)
        (aroot_c / "shared-c.bin").write_bytes(same_payload)
        name = "simultaneous-collision.bin"
        (aroot / name).write_bytes(same_payload)
        (aroot_c / name).write_bytes(same_payload)
        p1 = subprocess.Popen([client_bin, "sync-once", "--bundle", str(ba), "--local-root", str(aroot), "--data-dir", str(base / "a-data")], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        p2 = subprocess.Popen([client_bin, "sync-once", "--bundle", str(bc), "--local-root", str(aroot_c), "--data-dir", str(base / "c-data")], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        p1.communicate(timeout=120)
        p2.communicate(timeout=120)
        run([client_bin, "sync-once", "--bundle", str(ba), "--local-root", str(aroot), "--data-dir", str(base / "a-data")])
        run([client_bin, "sync-once", "--bundle", str(bc), "--local-root", str(aroot_c), "--data-dir", str(base / "c-data")])
        collision_ok = (sroot / name).exists() and (aroot / name).read_bytes() == same_payload and (aroot_c / name).read_bytes() == same_payload
        assert p1.returncode == p2.returncode == 0 and collision_ok, "并发上传未收敛"
        metrics["concurrent_identical_upload_converged"] = collision_ok
        return metrics
    finally:
        server.terminate()


def scenario_tiny_dl(client_bin, server_bin, base, p):
    server = ServerHandle(server_bin, base)
    relay = None
    try:
        aroot, broot = base / "a-root", base / "b-root"
        aroot.mkdir(parents=True, exist_ok=True)
        broot.mkdir(parents=True, exist_ok=True)
        ba, bb = base / "a.json", base / "b.json"
        invite(server_bin, server, "tiny-a", ba)
        b_addr = server.addr
        if p.tiny_relay:
            relay = TcpRelay("127.0.0.1", server.port, rtt_ms=p.rtt_ms, mbps=p.mbps)
            relay.start()
            b_addr = f"127.0.0.1:{relay.port}"
        invite(server_bin, server, "tiny-b", bb, server_addr=b_addr)
        write_small_tree(aroot, p.tiny_files, p.tiny_size, False, p.tiny_jitter)
        r_up = sync_until_idle(client_bin, ba, aroot, base / "a-data", max_rounds=60)
        assert r_up["uploaded_files"] == p.tiny_files, f"tiny upload mismatch: {r_up}"
        t0 = time.perf_counter()
        r_dl = sync_until_idle(client_bin, bb, broot, base / "b-data", max_rounds=60)
        seconds = time.perf_counter() - t0
        assert r_dl["downloaded_files"] == p.tiny_files, f"tiny download mismatch: {r_dl}"
        return {
            "files": p.tiny_files,
            "relay_rtt_ms": p.rtt_ms if p.tiny_relay else None,
            "relay_mbps": p.mbps if p.tiny_relay else None,
            "upload_seconds": r_up["seconds"],
            "download_seconds": round(seconds, 4),
            "download_files_per_sec": round(p.tiny_files / seconds, 1),
            "download_rounds": r_dl["rounds"],
            "wire_bytes_downloaded": r_dl["bytes_downloaded"],
        }
    finally:
        if relay is not None:
            relay.stop()
        server.terminate()


def scenario_smallpack_mass_upload(client_bin, server_bin, base, p):
    server = ServerHandle(server_bin, base)
    try:
        aroot = base / "a-root"
        aroot.mkdir(parents=True, exist_ok=True)
        ba = base / "a.json"
        invite(server_bin, server, "mass-a", ba)

        peak = {"fd": -1}
        stop = threading.Event()

        def sampler():
            while not stop.is_set():
                n = fd_count(server.proc.pid)
                if n > peak["fd"]:
                    peak["fd"] = n
                stop.wait(0.1)

        thread = threading.Thread(target=sampler, daemon=True)
        thread.start()
        write_small_tree(aroot, p.mass_files, p.mass_size)
        result = sync_until_idle(client_bin, ba, aroot, base / "a-data", max_rounds=80)
        stop.set()
        thread.join(timeout=2)
        assert result["uploaded_files"] == p.mass_files, f"mass upload mismatch: {result}"
        sync_once(client_bin, ba, aroot, base / "a-data")
        part_left = sum(1 for _ in server.data_dir.rglob("*.part"))
        return {
            "files": p.mass_files,
            "seconds": result["seconds"],
            "rounds": result["rounds"],
            "files_per_sec": round(p.mass_files / result["seconds"], 1),
            "wire_bytes": result["bytes_uploaded"],
            "server_fd_peak": peak["fd"],
            "part_files_remaining": part_left,
        }
    finally:
        server.terminate()


def scenario_longpoll_fanout(client_bin, server_bin, base, p):
    server = ServerHandle(server_bin, base)
    receivers = []
    stop_detect = threading.Event()
    try:
        writer_root = base / "writer-root"
        writer_root.mkdir(parents=True, exist_ok=True)
        bw = base / "w.json"
        invite(server_bin, server, "fan-writer", bw)

        n_recv = max(1, p.fanout_clients - 1)
        recv_roots = []
        for i in range(n_recv):
            root = base / f"r{i}-root"
            root.mkdir(parents=True, exist_ok=True)
            bundle = base / f"r{i}.json"
            invite(server_bin, server, f"fan-r{i}", bundle)
            recv_roots.append(root)
            receivers.append(subprocess.Popen(
                [client_bin, "run", "--bundle", str(bundle), "--local-root", str(root),
                 "--data-dir", str(base / f"r{i}-data"), "--poll-ms", str(p.fanout_poll_ms)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            ))
        time.sleep(1.0)

        # 预热：确认所有长轮询接收端在线并完成一次端到端传播。
        (writer_root / "warm.bin").write_bytes(os.urandom(64))
        sync_until_idle(client_bin, bw, writer_root, base / "w-data")
        deadline = time.time() + 30
        for root in recv_roots:
            while not (root / "warm.bin").exists():
                if time.time() > deadline:
                    raise RuntimeError(f"预热超时：{root} 未收到 warm.bin")
                time.sleep(0.05)

        pending = {}
        delays = []

        def detector():
            while not stop_detect.is_set():
                for key in list(pending):
                    idx, rel = key
                    if (recv_roots[idx] / rel).exists():
                        delays.append(time.perf_counter() - pending.pop(key))
                time.sleep(0.02)

        detect_thread = threading.Thread(target=detector, daemon=True)
        detect_thread.start()

        t_measure = time.perf_counter()
        writer_rounds = 0
        for b in range(p.fanout_batches):
            t_b = time.perf_counter()
            for i in range(p.fanout_batch_size):
                rel = f"fan/b{b:03d}/f{i:04d}.bin"
                path = writer_root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(os.urandom(1024))
                t_write = time.perf_counter()
                for idx in range(n_recv):
                    pending[(idx, rel)] = t_write
            result = sync_until_idle(client_bin, bw, writer_root, base / "w-data")
            writer_rounds += result["rounds"]
            remain = (t_b + 1.0) - time.perf_counter()
            if remain > 0:
                time.sleep(remain)

        deadline = time.perf_counter() + 120
        while pending and time.perf_counter() < deadline:
            time.sleep(0.05)
        stop_detect.set()
        detect_thread.join(timeout=2)
        measure_seconds = time.perf_counter() - t_measure
        missed = len(pending)
        assert missed == 0, f"扇出未收敛：{missed} 个文件在超时前未被全部接收端看到"
        assert delays, "未采样到任何可见延迟"
        return {
            "clients": p.fanout_clients,
            "receivers": n_recv,
            "batches": p.fanout_batches,
            "files": p.fanout_batches * p.fanout_batch_size,
            "samples": len(delays),
            "measure_seconds": round(measure_seconds, 4),
            "visibility_ms_p50": round(pctl(delays, 0.50) * 1000, 1),
            "visibility_ms_p95": round(pctl(delays, 0.95) * 1000, 1),
            "visibility_ms_max": round(max(delays) * 1000, 1),
            "writer_rounds": writer_rounds,
        }
    finally:
        stop_detect.set()
        for proc in receivers:
            if proc.poll() is None:
                proc.terminate()
        for proc in receivers:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        server.terminate()


def scenario_ranged_dl_rtt(client_bin, server_bin, base, p):
    server = ServerHandle(server_bin, base)
    relay = None
    try:
        aroot, broot = base / "a-root", base / "b-root"
        aroot.mkdir(parents=True, exist_ok=True)
        broot.mkdir(parents=True, exist_ok=True)
        ba, bb = base / "a.json", base / "b.json"
        invite(server_bin, server, "rtt-a", ba)
        relay = TcpRelay("127.0.0.1", server.port, rtt_ms=p.rtt_ms, mbps=p.mbps)
        relay.start()
        invite(server_bin, server, "rtt-b", bb, server_addr=f"127.0.0.1:{relay.port}")

        total = p.ranged_mib * 1024 * 1024
        block = os.urandom(4 * 1024 * 1024)
        write_big_file(aroot / "big.bin", total, block)
        t0 = time.perf_counter()
        r_up = sync_once(client_bin, ba, aroot, base / "a-data")
        t_up = time.perf_counter() - t0
        assert r_up["bytes_uploaded"] == total, f"ranged upload mismatch: {r_up}"

        t0 = time.perf_counter()
        attempts = 0
        r_dl = None
        proc = None
        wire_total = 0
        while attempts < 6:
            attempts += 1
            proc = subprocess.run(
                [client_bin, "sync-once", "--bundle", str(bb), "--local-root", str(broot),
                 "--data-dir", str(base / "b-data")],
                capture_output=True, text=True, cwd=ROOT,
            )
            if proc.returncode == 0:
                r_dl = json.loads(proc.stdout)
                wire_total += r_dl.get("bytes_downloaded", 0)
                if r_dl["downloaded_files"] == 1:
                    break
            time.sleep(1.0)
        t_dl = time.perf_counter() - t0
        assert r_dl and r_dl.get("downloaded_files") == 1, (
            f"ranged download mismatch: attempts={attempts} stderr={(proc.stderr or '')[-300:] if proc else ''}"
        )
        got = broot / "big.bin"
        assert got.stat().st_size == total
        assert sha256_file(got) == sha256_file(aroot / "big.bin"), "中继下载内容哈希不一致"
        return {
            "mib": p.ranged_mib,
            "rtt_ms": p.rtt_ms,
            "mbps_limit": p.mbps,
            "upload_seconds": round(t_up, 4),
            "download_seconds": round(t_dl, 4),
            "download_attempts": attempts,
            "download_eff_mbps": round(total * 8 / 1e6 / t_dl, 1),
            "wire_bytes": r_dl["bytes_downloaded"],
        }
    finally:
        if relay is not None:
            relay.stop()
        server.terminate()


SCENARIOS = {
    "default": scenario_default,
    "tiny_dl_4k": scenario_tiny_dl,
    "ranged_dl_rtt": scenario_ranged_dl_rtt,
    "smallpack_mass_upload": scenario_smallpack_mass_upload,
    "longpoll_fanout": scenario_longpoll_fanout,
}

SUITES = {
    "default": ["default"],
    "extra": ["tiny_dl_4k", "ranged_dl_rtt", "smallpack_mass_upload", "longpoll_fanout"],
    "all": ["default", "tiny_dl_4k", "ranged_dl_rtt", "smallpack_mass_upload", "longpoll_fanout"],
}


def numeric_leaves(obj, prefix=""):
    for key, value in obj.items():
        path = f"{prefix}.{key}" if prefix else key
        if isinstance(value, bool) or value is None:
            continue
        if isinstance(value, (int, float)):
            yield path, value
        elif isinstance(value, dict):
            yield from numeric_leaves(value, path)


def summarize(runs):
    by_scenario = {}
    for scenario, metrics in runs:
        by_scenario.setdefault(scenario, []).append(metrics)
    summary = {}
    for scenario, metric_list in by_scenario.items():
        paths = {}
        for metrics in metric_list:
            for path, value in numeric_leaves(metrics):
                paths.setdefault(path, []).append(value)
        agg = {}
        for path, values in paths.items():
            sv = sorted(values)
            mid = len(sv) // 2
            median = sv[mid] if len(sv) % 2 else (sv[mid - 1] + sv[mid]) / 2
            agg[path] = {"median": median, "min": sv[0], "max": sv[-1], "runs": len(sv)}
        summary[scenario] = agg
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server-bin", default=str(ROOT / "target/debug/hoping-sync-server"))
    parser.add_argument("--client-bin", default=str(ROOT / "target/debug/hoping-sync-client"))
    parser.add_argument("--suite", choices=["default", "extra", "all"], default="default")
    parser.add_argument("--only", choices=sorted(SCENARIOS), help="只运行单个场景（忽略 --suite 的场景集合）")
    parser.add_argument("--json-out", help="把最终 JSON 结果同时写入该文件")
    parser.add_argument("--repetitions", type=int, default=1, help="每个场景独立重复次数（每次全新服务器）")
    parser.add_argument("--small-files", type=int, default=1500)
    parser.add_argument("--small-size", type=int, default=16 * 1024)
    parser.add_argument("--delta-files", type=int, default=150)
    parser.add_argument("--large-mib", type=int, default=128)
    parser.add_argument("--small-compressible", action="store_true", help="use compressible small-file content instead of random bytes")
    parser.add_argument("--tiny-files", type=int, default=5000)
    parser.add_argument("--tiny-size", type=int, default=5120, help="tiny 场景平均文件大小（字节）")
    parser.add_argument("--tiny-jitter", type=int, default=3072, help="tiny 场景大小抖动半径，0 为固定大小")
    parser.add_argument("--tiny-relay", action="store_true", help="tiny 场景下载客户端经 RTT/限速中继连接")
    parser.add_argument("--mass-files", type=int, default=20000)
    parser.add_argument("--mass-size", type=int, default=1024)
    parser.add_argument("--ranged-mib", type=int, default=256)
    parser.add_argument("--rtt-ms", type=float, default=80.0)
    parser.add_argument("--mbps", type=float, default=100.0)
    parser.add_argument("--fanout-clients", type=int, default=8)
    parser.add_argument("--fanout-batches", type=int, default=10)
    parser.add_argument("--fanout-batch-size", type=int, default=20)
    parser.add_argument("--fanout-poll-ms", type=int, default=200)
    parser.add_argument("--work-dir", help="复用该目录作为全部运行的根（不自动清理）；默认用临时目录")
    args = parser.parse_args()

    if args.repetitions < 1:
        parser.error("repetitions 必须 >= 1")
    if not 0 <= args.delta_files <= args.small_files or args.small_size < 1 or args.large_mib < 1:
        parser.error("需要 0 <= delta-files <= small-files，文件大小必须为正")
    if args.tiny_files < 1 or args.tiny_size < 1 or args.tiny_jitter < 0 or args.tiny_jitter >= args.tiny_size:
        parser.error("tiny 场景参数非法")
    if args.mass_files < 1 or args.mass_size < 1 or args.ranged_mib < 1:
        parser.error("mass/ranged 场景参数必须为正")
    if args.rtt_ms < 0 or args.mbps < 0:
        parser.error("rtt-ms 与 mbps 不能为负")
    if args.fanout_clients < 2 or args.fanout_batches < 1 or args.fanout_batch_size < 1 or args.fanout_poll_ms < 50:
        parser.error("fanout 需要 clients >= 2、batches >= 1、batch-size >= 1、poll-ms >= 50")

    server_bin = str(Path(args.server_bin).resolve())
    client_bin = str(Path(args.client_bin).resolve())
    scenarios = [args.only] if args.only else SUITES[args.suite]

    runs = []
    tmp_root = None
    if not args.work_dir:
        tmp_root = tempfile.TemporaryDirectory(prefix="hs-bench-")
    try:
        for rep in range(1, args.repetitions + 1):
            for name in scenarios:
                if args.work_dir:
                    run_base = Path(args.work_dir) / f"{name}-rep{rep}"
                    run_base.mkdir(parents=True, exist_ok=True)
                    metrics = SCENARIOS[name](client_bin, server_bin, run_base, args)
                else:
                    with tempfile.TemporaryDirectory(prefix=f"hs-{name}-", dir=tmp_root.name) as td:
                        metrics = SCENARIOS[name](client_bin, server_bin, Path(td), args)
                runs.append((name, metrics))
                print(f"[bench] {name} rep{rep} 完成", file=sys.stderr)
    finally:
        if tmp_root is not None:
            tmp_root.cleanup()

    if args.suite == "default" and args.repetitions == 1:
        output = runs[0][1]
        output["ok"] = True
    else:
        output = {
            "suite": args.suite,
            "repetitions": args.repetitions,
            "runs": [{"scenario": name, "metrics": metrics} for name, metrics in runs],
            "summary": summarize(runs),
            "ok": True,
        }
    text = json.dumps(output, ensure_ascii=False, indent=2)
    print(text)
    if args.json_out:
        Path(args.json_out).write_text(text + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (AssertionError, RuntimeError, OSError) as err:
        print(f"基准测试失败：{err}", file=sys.stderr)
        sys.exit(1)
