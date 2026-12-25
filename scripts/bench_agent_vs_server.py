#!/usr/bin/env python3
"""Agent (SSH + rsync + inotify Agent) vs built-in sync-server benchmark.

Run on a Linux host with root privileges (tc netem, network namespaces, cgroup v2):
  sudo python3 scripts/bench_agent_vs_server.py \
    --client-bin /path/to/hoping-sync-client \
    --server-bin /path/to/hoping-sync-server \
    --work-dir /tmp/hs-ab-bench \
    --results-json /tmp/hs-ab-results.json

The test server / sshd live in an isolated network namespace and per-case cgroup.
The client also runs on the NAS host namespace and connects over a veth pair whose
egress qdiscs are shaped with tc netem. Production ports and roots are untouched.
"""

import argparse
import collections
import hashlib
import json
import os
import resource
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

NS_NAME = "hsbench"
VETH_HOST = "hsbench-h"
VETH_NS = "hsbench-n"
HOST_IP = "10.203.0.1"
NS_IP = "10.203.0.2"
SRV_PORT = 18443
CG_ROOT = Path("/sys/fs/cgroup")
PROC_CGROUP = CG_ROOT

PROFILES = {
    "lan": {"delay_ms": 0, "jitter_ms": 0, "loss_pct": 0, "rate_mbit": 0},
    "wan20": {"delay_ms": 60, "jitter_ms": 15, "loss_pct": 1, "rate_mbit": 20},
    "wan5": {"delay_ms": 120, "jitter_ms": 30, "loss_pct": 2, "rate_mbit": 5},
}

FILTERS_JSON = json.dumps({
    "dot_files": True,
    "dot_dirs": True,
    "system": False,
    "temporary": False,
    "empty": False,
    "exclude": [],
})


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", file=sys.stderr, flush=True)


def run(cmd, check=True, timeout=120, env=None, input_data=None):
    r = subprocess.run(cmd, input=input_data, capture_output=True, text=isinstance(input_data, str) or input_data is None,
                       timeout=timeout, env=env)
    if check and r.returncode != 0:
        raise RuntimeError(f"命令失败 ({r.returncode}): {' '.join(map(str, cmd))}\nstdout={r.stdout[-1000:]}\nstderr={r.stderr[-1500:]}")
    return r


def ip(*args, check=True):
    return run(["ip", *args], check=check)


def ns_exec(*args, check=True, timeout=120):
    return run(["ip", "netns", "exec", NS_NAME, *map(str, args)], check=check, timeout=timeout)


def tc_netem(target_ns: bool, dev: str, profile: dict):
    prefix = ["ip", "netns", "exec", NS_NAME, "tc"] if target_ns else ["tc"]
    run(prefix + ["qdisc", "del", "dev", dev, "root"], check=False)
    if profile["delay_ms"] == 0 and profile["loss_pct"] == 0 and profile["rate_mbit"] == 0:
        return
    args = prefix + ["qdisc", "replace", "dev", dev, "root", "netem", "limit", "10000"]
    if profile["delay_ms"]:
        args += ["delay", f"{profile['delay_ms']}ms", f"{profile['jitter_ms']}ms", "distribution", "normal"]
    if profile["loss_pct"]:
        args += ["loss", "random", f"{profile['loss_pct']}%"]
    if profile["rate_mbit"]:
        args += ["rate", f"{profile['rate_mbit']}mbit"]
    run(args)


def apply_profile(profile_name: str):
    p = PROFILES[profile_name]
    tc_netem(False, VETH_HOST, p)
    tc_netem(True, VETH_NS, p)


def qdisc_snapshot() -> dict:
    host_q = run(["tc", "qdisc", "show", "dev", VETH_HOST]).stdout.strip()
    ns_q = ns_exec("tc", "qdisc", "show", "dev", VETH_NS).stdout.strip()
    return {"host_egress": host_q, "ns_egress": ns_q}


def ns_dev_bytes() -> int:
    out = ns_exec("cat", "/proc/net/dev").stdout
    for line in out.splitlines():
        if VETH_NS + ":" in line:
            rest = line.split(":", 1)[1].split()
            return int(rest[0]) + int(rest[8])
    return 0


def cgroup_usage_usec(cg: Path) -> int:
    data = (cg / "cpu.stat").read_text()
    for line in data.splitlines():
        if line.startswith("usage_usec "):
            return int(line.split()[1])
    return 0


def cgroup_rss_sum_kib(cg: Path) -> int:
    total = 0
    try:
        pids = (cg / "cgroup.procs").read_text().split()
    except OSError:
        return 0
    for pid in pids:
        try:
            with open(f"/proc/{pid}/status", "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        total += int(line.split()[1])
                        break
        except OSError:
            continue
    return total


def reset_memory_peak(cg: Path):
    try:
        (cg / "memory.peak").write_text("0")
    except OSError:
        pass


def memory_peak_mib(cg: Path) -> float:
    try:
        return round(int((cg / "memory.peak").read_text()) / 1048576, 2)
    except OSError:
        return 0.0


class RssSampler:
    def __init__(self, cg: Path, interval=0.25):
        self.cg = cg
        self.interval = interval
        self.peak_kib = 0
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _sample(self):
        rss = cgroup_rss_sum_kib(self.cg)
        if rss > self.peak_kib:
            self.peak_kib = rss

    def _run(self):
        while not self.stop_event.is_set():
            self._sample()
            self.stop_event.wait(self.interval)

    def __enter__(self):
        self._sample()
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop_event.set()
        self.thread.join(timeout=3)
        self._sample()


class Measured:
    def __init__(self, lab, cg: Path):
        self.lab = lab
        self.cg = cg

    def measure(self, fn):
        cpu0 = cgroup_usage_usec(self.cg)
        child_ru0 = resource.getrusage(resource.RUSAGE_CHILDREN)
        child_cpu0 = child_ru0.ru_utime + child_ru0.ru_stime
        wire0 = ns_dev_bytes()
        t0 = time.perf_counter()
        reset_memory_peak(self.cg)
        with RssSampler(self.cg) as sampler:
            result = fn()
        elapsed = time.perf_counter() - t0
        cpu_s = (cgroup_usage_usec(self.cg) - cpu0) / 1e6
        child_ru1 = resource.getrusage(resource.RUSAGE_CHILDREN)
        client_cpu_s = (child_ru1.ru_utime + child_ru1.ru_stime) - child_cpu0
        wire = ns_dev_bytes() - wire0
        return result, {
            "seconds": round(elapsed, 3),
            "cpu_seconds": round(cpu_s, 3),
            "avg_cpu_percent_one_core": round(cpu_s / elapsed * 100, 1) if elapsed > 0 else 0,
            "client_cpu_seconds": round(client_cpu_s, 3),
            "rss_peak_sum_mib": round(sampler.peak_kib / 1024, 2),
            "cgroup_memory_peak_mib": memory_peak_mib(self.cg),
            "wire_bytes_rx_plus_tx": wire,
        }


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def tree_hashes(root: Path) -> dict:
    out = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if not d.startswith(".hoping-sync"))
        for name in sorted(filenames):
            if name.startswith(".hoping-sync"):
                continue
            full = Path(dirpath) / name
            rel = full.relative_to(root).as_posix()
            out[rel] = sha256_file(full)
    return out


def write_small_tree(root: Path, count: int, size: int, subdir="small"):
    target = root / subdir
    for i in range(count):
        sub = target / f"dir-{i % 32:02d}"
        sub.mkdir(parents=True, exist_ok=True)
        (sub / f"f-{i:05d}.bin").write_bytes(os.urandom(size))


def write_large_files(root: Path, count: int, mib: int, subdir="large"):
    target = root / subdir
    target.mkdir(parents=True, exist_ok=True)
    for i in range(count):
        path = target / f"large-{i:03d}.bin"
        with open(path, "wb") as f:
            for j in range(mib):
                f.write(os.urandom(1024 * 1024))


def modify_partial(path: Path, bytes_to_change: int = 256 * 1024):
    with open(path, "r+b") as f:
        f.seek(1024 * 1024)
        f.write(os.urandom(bytes_to_change))


class Lab:
    def __init__(self, args):
        self.args = args
        self.work = Path(args.work_dir)
        self.client_bin = args.client_bin
        self.server_bin = args.server_bin
        self.case_seq = 0
        self.procs = []
        self.cgroups = []
        self.cg_counter = 0

    def setup(self):
        if os.geteuid() != 0:
            raise RuntimeError("请以 root 运行（sudo）")
        self.cleanup_stale()
        self.work.mkdir(parents=True, exist_ok=True)
        (self.work / "cases").mkdir(exist_ok=True)
        os.makedirs("/run/sshd", exist_ok=True)

        ip("netns", "add", NS_NAME)
        ip("link", "add", VETH_HOST, "type", "veth", "peer", "name", VETH_NS)
        ip("addr", "add", f"{HOST_IP}/24", "dev", VETH_HOST)
        ip("link", "set", VETH_HOST, "up")
        ip("link", "set", VETH_NS, "netns", NS_NAME)
        ns_exec("ip", "addr", "add", f"{NS_IP}/24", "dev", VETH_NS)
        ns_exec("ip", "link", "set", VETH_NS, "up")
        ns_exec("ip", "link", "set", "lo", "up")

        subprocess.run(["userdel", "-f", "hsbench"], capture_output=True)
        self.home = self.work / "home-hsbench"
        if self.home.exists():
            shutil.rmtree(self.home)
        (self.home / ".ssh").mkdir(parents=True)
        run(["useradd", "-M", "-d", str(self.home), "-s", "/bin/bash", "hsbench"])
        pw_hash = subprocess.run(["openssl", "passwd", "-6", "hsbench-isolated-bench"], check=True, capture_output=True, text=True).stdout.strip()
        run(["usermod", "-p", pw_hash, "hsbench"])
        ssh_dir = self.work / "ssh"
        if ssh_dir.exists():
            shutil.rmtree(ssh_dir)
        ssh_dir.mkdir()
        self.key_path = ssh_dir / "id_ed25519"
        run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(self.key_path)])
        self.host_key = ssh_dir / "host_ed25519"
        run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(self.host_key)])
        auth = self.home / ".ssh/authorized_keys"
        shutil.copyfile(str(self.key_path) + ".pub", auth)
        known = ssh_dir / "known_hosts"
        pub_fields = Path(str(self.host_key) + ".pub").read_text().split()
        known.write_text(f"{NS_IP} {pub_fields[0]} {pub_fields[1]}\n")
        for p, mode in [(self.home, 0o755), (self.home / ".ssh", 0o700), (auth, 0o600)]:
            os.chown(p, 0, 0)
            os.chmod(p, mode)
        run(["chown", "-R", "hsbench:hsbench", str(self.home)])

        self.sshd_conf = ssh_dir / "sshd_config"
        self.sshd_conf.write_text(f"""Port 22
ListenAddress 0.0.0.0
HostKey {self.host_key}
PidFile {ssh_dir}/sshd.pid
AuthorizedKeysFile {auth}
PermitRootLogin no
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
StrictModes no
AllowUsers hsbench
Subsystem sftp /usr/lib/openssh/sftp-server
LogLevel VERBOSE
""")
        self.ssh_env = os.environ.copy()
        self.ssh_env["HOPING_SYNC_SSH_KNOWN_HOSTS"] = str(known)
        self.ssh_env["HOPING_SYNC_SSH_IDENTITY"] = str(self.key_path)
        # Verify clean path routing before any netem shaping.
        ip("netns", "exec", NS_NAME, "ping", "-c", "1", "-W", "2", HOST_IP, check=False)

    def cleanup_stale(self):
        if Path("/run/netns", NS_NAME).exists() or subprocess.run(["ip", "netns", "list"], capture_output=True, text=True).stdout.split().__contains__(NS_NAME):
            pids = subprocess.run(["ip", "netns", "pids", NS_NAME], capture_output=True, text=True).stdout.split()
            for pid in pids:
                try:
                    os.kill(int(pid), signal.SIGKILL)
                except OSError:
                    pass
            time.sleep(0.3)
            ip("netns", "del", NS_NAME, check=False)
        ip("link", "del", VETH_HOST, check=False)
        for d in CG_ROOT.glob("hsbench-*"):
            self._kill_cgroup(d)
            try:
                d.rmdir()
            except OSError:
                pass

    def _kill_cgroup(self, cg: Path):
        try:
            pids = [int(p) for p in (cg / "cgroup.procs").read_text().split()]
        except OSError:
            return
        for pid in pids:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass

    def new_cgroup(self, prefix: str) -> Path:
        self.cg_counter += 1
        cg = CG_ROOT / f"hsbench-{prefix}-{self.cg_counter}"
        cg.mkdir(exist_ok=False)
        self.cgroups.append(cg)
        return cg

    def start_in_cgroup_netns(self, cg: Path, cmd: list, log_path: Path):
        f = open(log_path, "ab")
        wrapper = ["bash", "-c", f'echo $$ > "{cg}/cgroup.procs" && exec "$@"', "hsbench-launch",
                   "ip", "netns", "exec", NS_NAME, *map(str, cmd)]
        proc = subprocess.Popen(wrapper, stdin=subprocess.DEVNULL, stdout=f, stderr=f, start_new_session=True)
        f.close()
        self.procs.append((proc, cg))
        deadline = time.time() + 10
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"服务启动即退出，查看 {log_path}:\n{log_path.read_text()[-1500:]}")
            if (cg / "cgroup.procs").read_text().strip():
                return proc
            time.sleep(0.05)
        raise RuntimeError(f"进程未进入 cgroup {cg}")

    def stop_cgroup(self, cg: Path, proc=None, graceful=True):
        if proc and proc.poll() is None and graceful:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except OSError:
                pass
            try:
                proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                pass
        self._kill_cgroup(cg)
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                if not (cg / "cgroup.procs").read_text().strip():
                    cg.rmdir()
                    if cg in self.cgroups:
                        self.cgroups.remove(cg)
                    return
            except OSError:
                return
            time.sleep(0.1)

    def cleanup(self):
        for proc, cg in self.procs:
            self.stop_cgroup(cg, proc, graceful=True)
        for cg in list(self.cgroups):
            self.stop_cgroup(cg)
        subprocess.run(["userdel", "-f", "hsbench"], capture_output=True)
        for iface in (VETH_HOST,):
            ip("link", "del", iface, check=False)
        ip("netns", "del", NS_NAME, check=False)
        time.sleep(0.2)

    def wait_tcp(self, host: str, port: int, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with socket.create_connection((host, port), timeout=0.5):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"端口 {host}:{port} 未在 {timeout}s 内监听")

    def server_bundle(self, sdata: Path, sroot: Path, case_dir: Path, device: str):
        bundle = case_dir / f"{device}.json"
        run([self.server_bin, "--data-dir", str(sdata), "client", "invite",
             "--space", "docs", "--device", device,
             "--server-addr", f"{NS_IP}:{SRV_PORT}", "--out", str(bundle)])
        return bundle

    def sync_once_server(self, bundle: Path, local_root: Path, data_dir: Path):
        r = run([self.client_bin, "sync-once", "--bundle", str(bundle),
                 "--local-root", str(local_root), "--data-dir", str(data_dir)],
                timeout=self.args.op_timeout, env=self.ssh_env)
        return json.loads(r.stdout)

    def sync_once_agent(self, aroot: Path, nas_root: Path, data_dir: Path, device: str,
                        pack_small=False, chunk_large=False):
        cmd = [self.client_bin, "agent-sync-once",
               "--local-root", str(aroot), "--nas-root", str(nas_root),
               "--host", NS_IP, "--user", "hsbench", "--port", "22",
               "--device", device, "--data-dir", str(data_dir),
               "--delete-propagation"]
        if pack_small:
            cmd.append("--pack-small-files")
        if chunk_large:
            cmd.append("--chunk-large-files")
        r = run(cmd, timeout=self.args.op_timeout, env=self.ssh_env)
        return json.loads(r.stdout)

    def sync_until_idle(self, kind: str, args_tuple: tuple):
        totals = collections.Counter()
        last = {}
        rounds = 0
        failed_rounds = 0
        errors = []
        t0 = time.perf_counter()
        while rounds < 40:
            try:
                if kind == "server":
                    last = self.sync_once_server(*args_tuple)
                else:
                    last = self.sync_once_agent(*args_tuple)
            except (RuntimeError, subprocess.TimeoutExpired) as err:
                failed_rounds += 1
                lines = str(err).strip().splitlines()
                sample = lines[-1][:240] if lines else str(err)[:240]
                if sample not in errors and len(errors) < 5:
                    errors.append(sample)
                if failed_rounds > self.args.max_failed_rounds:
                    raise RuntimeError(f"失败轮次超过 {self.args.max_failed_rounds}，错误样本：{errors}") from err
                time.sleep(min(0.5 * failed_rounds, 4.0))
                continue
            rounds += 1
            totals["uploaded_files"] += last.get("uploaded_files", 0)
            totals["downloaded_files"] += last.get("downloaded_files", 0)
            totals["deleted_files"] += last.get("deleted_files", 0)
            totals["conflicts"] += last.get("conflicts", 0)
            if kind == "server":
                totals["reported_bytes"] += last.get("bytes_uploaded", 0) + last.get("bytes_downloaded", 0)
            else:
                totals["reported_bytes"] += last.get("bytes_transferred", 0)
            if (last.get("uploaded_files", 0) == 0 and last.get("downloaded_files", 0) == 0
                    and last.get("deleted_files", 0) == 0 and last.get("conflicts", 0) == 0):
                break
        else:
            raise RuntimeError(f"40 个成功轮后仍未收敛：{last}")
        return dict(totals, rounds=rounds, failed_rounds=failed_rounds, error_samples=errors,
                    loop_seconds=round(time.perf_counter() - t0, 3))

    def prepare_case(self, profile_name: str, label: str):
        self.case_dir = Path(self.work) / "cases" / profile_name / label
        if self.case_dir.exists():
            shutil.rmtree(self.case_dir)
        self.case_dir.mkdir(parents=True)
        self.aroot = self.case_dir / "a-root"
        self.broot = self.case_dir / "b-root"
        self.remote = self.case_dir / "remote-root"
        for d in (self.aroot, self.broot, self.remote):
            d.mkdir()
        run(["chown", "hsbench:hsbench", str(self.remote)])
        self.adat = self.case_dir / "a-data"
        self.bdat = self.case_dir / "b-data"
        self.adat.mkdir()
        self.bdat.mkdir()

    def start_server(self) -> tuple:
        sdata = self.case_dir / "server-data"
        sroot = self.remote
        run([self.server_bin, "--data-dir", str(sdata), "init", "--listen", f"{NS_IP}:{SRV_PORT}"])
        run([self.server_bin, "--data-dir", str(sdata), "space", "add", "--name", "docs",
             "--root", str(sroot), "--delete-propagation", "--filter-json", FILTERS_JSON])
        ba = self.server_bundle(sdata, sroot, self.case_dir, "bench-a")
        bb = self.server_bundle(sdata, sroot, self.case_dir, "bench-b")
        cg = self.new_cgroup("server")
        log_path = self.case_dir / "server.log"
        proc = self.start_in_cgroup_netns(cg, [self.server_bin, "--data-dir", str(sdata), "serve"], log_path)
        self.wait_tcp(NS_IP, SRV_PORT)
        return cg, proc, (ba, str(sroot)), (bb, str(sroot))

    def start_sshd(self) -> tuple:
        cg = self.new_cgroup("agent")
        proc = self.start_in_cgroup_netns(cg, ["/usr/sbin/sshd", "-D", "-e", "-f", str(self.sshd_conf)],
                                         self.case_dir / "sshd.log")
        self.wait_tcp(NS_IP, 22)
        return cg, proc




def measure_fn(m: Measured, fn):
    return m.measure(fn)


def run_small_case(lab: Lab, profile: str, kind: str, pack_small=False):
    label = "server" if kind == "server" else ("agent-pack" if pack_small else "agent")
    lab.prepare_case(profile, f"small-{label}")
    cg = None
    srv_proc = None
    m = None
    try:
        if kind == "server":
            cg, srv_proc, (ba, _), (bb, _) = lab.start_server()
            m = Measured(lab, cg)
            up_fn = lambda: lab.sync_until_idle("server", (ba, lab.aroot, lab.adat))
            dl_fn = lambda: lab.sync_until_idle("server", (bb, lab.broot, lab.bdat))
            delta_fn = up_fn
            idle_fn = lambda: [lab.sync_once_server(ba, lab.aroot, lab.adat) for _ in range(3)]
        else:
            cg, srv_proc = lab.start_sshd()
            m = Measured(lab, cg)
            up_fn = lambda: lab.sync_until_idle("agent", (lab.aroot, lab.remote, lab.adat, "bench-a", pack_small, False))
            dl_fn = lambda: lab.sync_until_idle("agent", (lab.broot, lab.remote, lab.bdat, "bench-b", pack_small, False))
            delta_fn = up_fn
            idle_fn = lambda: [lab.sync_once_agent(lab.aroot, lab.remote, lab.adat, "bench-a", pack_small, False) for _ in range(3)]

        n = lab.args.small_files if profile != "wan5" else lab.args.wan5_small_files
        write_small_tree(lab.aroot, n, lab.args.small_size)
        log(f"{profile} / {label}: small upload {n} files")
        up_summary, up_m = m.measure(up_fn)
        log(f"{profile} / {label}: small download")
        dl_summary, dl_m = m.measure(dl_fn)
        assert tree_hashes(lab.aroot) == tree_hashes(lab.broot) == tree_hashes(lab.remote), "small initial trees differ"

        log(f"{profile} / {label}: daemon idle 15s")
        idle_daemon, idle_daemon_m = m.measure(lambda: time.sleep(15))
        log(f"{profile} / {label}: idle client rounds")
        idle_client, idle_client_m = m.measure(idle_fn)

        for i in range(min(lab.args.delta_files, max(1, n // 8))):
            sub = lab.aroot / "small" / f"dir-{i % 32:02d}"
            (sub / f"f-{i:05d}.bin").write_bytes(os.urandom(lab.args.small_size))
        log(f"{profile} / {label}: small delta upload")
        delta_summary, delta_m = m.measure(delta_fn)
        assert tree_hashes(lab.aroot) == tree_hashes(lab.remote), "small delta A!=remote"

        return {
            "files": n,
            "small_upload": {**up_summary, **up_m},
            "small_download": {**dl_summary, **dl_m},
            "daemon_idle_15s": idle_daemon_m,
            "client_idle_3_rounds": idle_client_m,
            "small_delta_upload": {**delta_summary, **delta_m},
            "verified_trees_equal": True,
        }
    finally:
        if cg:
            lab.stop_cgroup(cg, srv_proc)


def run_large_case(lab: Lab, profile: str, kind: str, with_resume=True):
    label = "server" if kind == "server" else "agent"
    lab.prepare_case(profile, f"large-{label}")
    cg = None
    srv_proc = None
    try:
        if kind == "server":
            cg, srv_proc, (ba, _), (bb, _) = lab.start_server()
            m = Measured(lab, cg)
            up_fn = lambda: lab.sync_until_idle("server", (ba, lab.aroot, lab.adat))
            dl_fn = lambda: lab.sync_until_idle("server", (bb, lab.broot, lab.bdat))
            one_a = lambda: lab.sync_once_server(ba, lab.aroot, lab.adat)
        else:
            cg, srv_proc = lab.start_sshd()
            m = Measured(lab, cg)
            up_fn = lambda: lab.sync_until_idle("agent", (lab.aroot, lab.remote, lab.adat, "bench-a", False, False))
            dl_fn = lambda: lab.sync_until_idle("agent", (lab.broot, lab.remote, lab.bdat, "bench-b", False, False))
            one_a = lambda: lab.sync_once_agent(lab.aroot, lab.remote, lab.adat, "bench-a", False, False)

        large_count = lab.args.large_files if profile != "wan5" else 2
        large_mib = lab.args.large_mib if profile != "wan5" else 4
        write_large_files(lab.aroot, large_count, large_mib)
        log(f"{profile} / {label}: large upload {large_count}x{large_mib}MiB")
        up_summary, up_m = m.measure(up_fn)
        log(f"{profile} / {label}: large download")
        dl_summary, dl_m = m.measure(dl_fn)
        assert tree_hashes(lab.aroot) == tree_hashes(lab.broot) == tree_hashes(lab.remote), "large trees differ"

        for i in range(max(1, large_count // 4)):
            modify_partial(lab.aroot / "large" / f"large-{i:03d}.bin")
        log(f"{profile} / {label}: large partial delta")
        delta_summary, delta_m = m.measure(lambda: lab.sync_until_idle("server" if kind == "server" else "agent",
            (ba, lab.aroot, lab.adat) if kind == "server" else (lab.aroot, lab.remote, lab.adat, "bench-a", False, False)))
        assert tree_hashes(lab.aroot) == tree_hashes(lab.remote), "large delta mismatch"

        result = {
            "files": large_count,
            "file_mib": large_mib,
            "large_upload": {**up_summary, **up_m},
            "large_download": {**dl_summary, **dl_m},
            "large_partial_delta": {**delta_summary, **delta_m},
        }
        if with_resume:
            # 3 x 24 MiB = 72 MiB incompressible resume payload.
            resume_dir = lab.aroot / "resume"
            resume_dir.mkdir()
            payload_bytes = 0
            chunk_mib = 8 if profile == "wan5" else 24
            for i in range(3):
                path = resume_dir / f"r-{i}.bin"
                with open(path, "wb") as f:
                    for _ in range(chunk_mib):
                        chunk = os.urandom(1024 * 1024)
                        f.write(chunk)
                        payload_bytes += len(chunk)
            apply_profile(profile)
            cmd = ([lab.client_bin, "sync-once", "--bundle", str(ba),
                    "--local-root", str(lab.aroot), "--data-dir", str(lab.adat)] if kind == "server"
                   else [lab.client_bin, "agent-sync-once", "--local-root", str(lab.aroot),
                         "--nas-root", str(lab.remote), "--host", NS_IP, "--user", "hsbench",
                         "--port", "22", "--device", "bench-a", "--data-dir", str(lab.adat), "--delete-propagation"])
            log(f"{profile} / {label}: starting interrupted upload {payload_bytes / 1048576:.0f} MiB")
            cpu0 = cgroup_usage_usec(cg)
            wire0 = ns_dev_bytes()
            t0 = time.perf_counter()
            p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=lab.ssh_env, start_new_session=True)
            threshold = int(payload_bytes * 0.25)
            deadline = time.time() + 45
            killed_at_wire = 0
            while time.time() < deadline and p.poll() is None:
                transferred_wire = ns_dev_bytes() - wire0
                if transferred_wire >= threshold:
                    os.killpg(p.pid, signal.SIGKILL)
                    break
                time.sleep(0.1)
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGKILL)
            p.wait(timeout=10)
            killed_at_wire = ns_dev_bytes() - wire0
            interrupt_cpu = (cgroup_usage_usec(cg) - cpu0) / 1e6
            time.sleep(3)
            _, resume_m = m.measure(lambda: lab.sync_until_idle("server" if kind == "server" else "agent",
                (ba, lab.aroot, lab.adat) if kind == "server" else (lab.aroot, lab.remote, lab.adat, "bench-a", False, False)))
            assert tree_hashes(lab.aroot) == tree_hashes(lab.remote), "resume trees differ"
            result["interrupted_resume"] = {
                "resume_payload_bytes": payload_bytes,
                "killed_after_wall_seconds": round(time.perf_counter() - t0, 3),
                "wire_bytes_before_kill": killed_at_wire,
                "first_attempt_cpu_seconds": round(interrupt_cpu, 3),
                "resume": {**resume_m, "resume_mib_per_sec": round(payload_bytes / 1048576 / resume_m["seconds"], 2) if resume_m["seconds"] else 0},
            }
        result["verified_trees_equal"] = True
        return result
    finally:
        if cg:
            lab.stop_cgroup(cg, srv_proc)


def print_summary(results: dict):
    for profile, data in results.items():
        print(f"\n=== {profile} ===")
        for scenario, row in data.items():
            if scenario.startswith("small_"):
                up, dl = row['small_upload'], row['small_download']
                print(f"  {scenario:18s} 上传 {up['seconds']:7.2f}s (CPU {up['cpu_seconds']:6.2f}s, RSS {up['rss_peak_sum_mib']:6.1f}MiB, 线上 {up['wire_bytes_rx_plus_tx']/1048576:6.1f}MiB, 失败轮 {up.get('failed_rounds',0)}) | 下载 {dl['seconds']:7.2f}s (失败轮 {dl.get('failed_rounds',0)})")
            elif scenario.startswith("large_"):
                print(f"  {scenario:18s} 上传 {row['large_upload']['seconds']:7.2f}s (CPU {row['large_upload']['cpu_seconds']:6.2f}s, RSS {row['large_upload']['rss_peak_sum_mib']:6.1f}MiB) | 下载 {row['large_download']['seconds']:7.2f}s")
            if "daemon_idle_15s" in row:
                idle_cpu = row["daemon_idle_15s"]["cpu_seconds"]
                print(f"    空闲15s NAS侧CPU {idle_cpu:.3f}s ({row['daemon_idle_15s']['avg_cpu_percent_one_core']:.1f}%) · 3轮空闲同步 {row['client_idle_3_rounds']['seconds']:.2f}s / CPU {row['client_idle_3_rounds']['cpu_seconds']:.2f}s")
            if "interrupted_resume" in row:
                r = row["interrupted_resume"]
                print(f"    中断后恢复 {r['resume']['seconds']:.2f}s, 恢复线上流量 {r['resume']['wire_bytes_rx_plus_tx']/1048576:.1f} MiB")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client-bin", required=True)
    parser.add_argument("--server-bin", required=True)
    parser.add_argument("--work-dir", default="/tmp/hs-agent-server-bench")
    parser.add_argument("--results-json", default="")
    parser.add_argument("--small-files", type=int, default=2000)
    parser.add_argument("--wan5-small-files", type=int, default=600)
    parser.add_argument("--small-size", type=int, default=16 * 1024)
    parser.add_argument("--delta-files", type=int, default=150)
    parser.add_argument("--large-files", type=int, default=12)
    parser.add_argument("--large-mib", type=int, default=8)
    parser.add_argument("--op-timeout", type=int, default=1800)
    parser.add_argument("--max-failed-rounds", type=int, default=12)
    parser.add_argument("--suite", choices=["quick", "standard", "severe", "full"], default="standard")
    args = parser.parse_args()

    lab = Lab(args)
    results = {}
    out_path = Path(args.results_json) if args.results_json else None

    def capture(profile, key, fn, *a, **kw):
        apply_profile(profile)
        log(f"开始 {profile} / {key} · qdisc: {qdisc_snapshot()['ns_egress']}")
        value = fn(*a, **kw)
        value["profile"] = {"name": profile, **PROFILES[profile], **qdisc_snapshot()}
        results.setdefault(profile, {})[key] = value
        if out_path is not None:
            tmp = out_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
            tmp.replace(out_path)
        log(f"完成 {profile} / {key}")
        return value

    lab.setup()
    try:
        apply_profile("lan")
        if args.suite in ("standard", "full"):
            for kind in (("server", "agent", "agent-pack") if args.suite == "full" else ("server", "agent")):
                pack = kind == "agent-pack"
                capture("lan", f"small_{kind}", run_small_case, lab, "lan", "agent" if pack else kind, pack)
        if args.suite in ("quick", "standard", "full"):
            for kind in ("server", "agent", "agent-pack"):
                pack = kind == "agent-pack"
                capture("wan20", f"small_{kind}", run_small_case, lab, "wan20", "agent" if pack else kind, pack)
            for kind in ("server", "agent"):
                capture("wan20", f"large_{kind}", run_large_case, lab, "wan20", kind, True)
        if args.suite == "severe":
            for kind in ("server", "agent", "agent-pack"):
                pack = kind == "agent-pack"
                capture("wan5", f"small_{kind}", run_small_case, lab, "wan5", "agent" if pack else kind, pack)
            for kind in ("server", "agent"):
                capture("wan5", f"large_{kind}", run_large_case, lab, "wan5", kind, True)
    finally:
        lab.cleanup()

    out = json.dumps(results, ensure_ascii=False, indent=2)
    if args.results_json:
        Path(args.results_json).write_text(out, encoding="utf-8")
    print_summary(results)
    print("RESULTS_JSON=" + (args.results_json or ""))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as err:
        log(f"基准失败：{err}")
        raise
