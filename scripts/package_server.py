#!/usr/bin/env python3
"""构建并打包 hoping-sync-server 发布产物（与 Tauri 桌面打包解耦）。

典型用法：
  # 只读检查模板、脚本语法、Dockerfile 与版本，不编译
  python3 scripts/package_server.py --dry-run

  # 本机目标构建并打包到 dist/server/
  python3 scripts/package_server.py

  # 两个 Linux musl 静态目标交叉构建（需相应 musl 交叉 C 工具链）
  python3 scripts/package_server.py --musl-both

  # 用已编译好的 musl 二进制打包
  python3 scripts/package_server.py --bin target/x86_64-unknown-linux-musl/release/hoping-sync-server \
      --targets x86_64-unknown-linux-musl

  # 校验输出目录中归档的 sha256 与内部文件结构
  python3 scripts/package_server.py --verify
"""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PKG_DIR = ROOT / "packaging" / "server"
MUSL_TARGETS = ("x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl")
PACKAGE_NAME = "hoping-sync-server"

if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover
    tomllib = None


def run_output(cmd, **kwargs):
    return subprocess.run(cmd, cwd=ROOT, check=True, text=True, capture_output=True, **kwargs).stdout.strip()


def host_triple():
    info = run_output(["rustc", "-vV"])
    for line in info.splitlines():
        if line.startswith("host: "):
            return line.split(": ", 1)[1].strip()
    raise RuntimeError("无法从 rustc -vV 解析 host 三元组")


def package_version():
    metadata = json.loads(run_output([
        "cargo", "metadata", "--locked", "--no-deps", "--format-version", "1",
    ]))
    versions = {p["name"]: p["version"] for p in metadata["packages"]}
    if PACKAGE_NAME not in versions:
        raise RuntimeError("工作区中未找到 hoping-sync-server 包")
    version = versions[PACKAGE_NAME]
    client = versions.get("hoping-sync-client")
    if client and client != version:
        raise RuntimeError(f"客户端版本 {client} 与服务端版本 {version} 不一致")
    return version


def static_checks():
    required_files = [
        "install.sh",
        "hoping-sync-server.service",
        "server.example.toml",
        "Dockerfile",
        "docker-compose.yml",
        "docker-entrypoint.sh",
    ]
    missing = [name for name in required_files if not (PKG_DIR / name).is_file()]
    if missing:
        raise RuntimeError(f"缺少打包模板文件：{', '.join(missing)}")

    bash_checked = False
    if shutil.which("bash"):
        for script in ("install.sh", "docker-entrypoint.sh"):
            subprocess.run(["bash", "-n", str(PKG_DIR / script)], check=True)
        bash_checked = True

    if tomllib is not None:
        with open(PKG_DIR / "server.example.toml", "rb") as fh:
            parsed = tomllib.load(fh)
        if "listen" not in parsed:
            raise RuntimeError("server.example.toml 缺少 listen 配置")

    dockerfile = (PKG_DIR / "Dockerfile").read_text(encoding="utf-8")
    if "-p hoping-sync-server" not in dockerfile or "docker-entrypoint.sh" not in dockerfile:
        raise RuntimeError("Dockerfile 未正确构建或启动 hoping-sync-server")
    unit = (PKG_DIR / "hoping-sync-server.service").read_text(encoding="utf-8")
    for token in ("@BIN@", "@DATA_DIR@", "@USER_LINES@"):
        if token not in unit:
            raise RuntimeError(f"systemd 模板缺少占位符 {token}")
    return bash_checked


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def add_bytes(tar, arcname, data, mode, is_dir=False):
    info = tarfile.TarInfo(arcname)
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    info.mode = mode
    if is_dir:
        info.type = tarfile.DIRTYPE
        info.size = 0
        tar.addfile(info)
    else:
        info.type = tarfile.REGTYPE
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))


def build_archive(binary_path, target_label, out_dir, version):
    binary_path = Path(binary_path)
    if not binary_path.is_file() or binary_path.stat().st_size == 0:
        raise RuntimeError(f"二进制不存在或为空：{binary_path}")
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    top = f"hoping-sync-server-{version}-{target_label}"
    archive = out_dir / f"{top}.tar.gz"

    readme = (
        f"hoping-sync-server {version}（目标 {target_label}）\n\n"
        "快速安装（Linux，推荐 root）：\n"
        "  sudo ./install.sh --listen 0.0.0.0:8443\n\n"
        "安装后管理：\n"
        "  sudo systemctl status hoping-sync-server\n"
        "  sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server space add --name docs --root /你的同步目录\n"
        "  sudo hoping-sync-server --data-dir /var/lib/hoping-sync-server client invite --space docs --device pc1 --out /tmp/pc1.json\n"
        "  sudo systemctl restart hoping-sync-server\n\n"
        "无 systemd 环境加 --no-systemd 后手动运行二进制 serve。\n"
        "完整说明见仓库 docs/SERVER_DEPLOY.md。\n"
    ).encode("utf-8")

    with open(archive, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
            with tarfile.open(fileobj=gz, mode="w", format=tarfile.USTAR_FORMAT) as tar:
                add_bytes(tar, top, b"", 0o755, is_dir=True)
                entries = [
                    ("hoping-sync-server", binary_path.read_bytes(), 0o755),
                    ("install.sh", (PKG_DIR / "install.sh").read_bytes(), 0o755),
                    ("hoping-sync-server.service", (PKG_DIR / "hoping-sync-server.service").read_bytes(), 0o644),
                    ("server.example.toml", (PKG_DIR / "server.example.toml").read_bytes(), 0o644),
                    ("README.txt", readme, 0o644),
                ]
                for name, data, mode in entries:
                    add_bytes(tar, f"{top}/{name}", data, mode)

    digest = sha256_file(archive)
    (archive.parent / f"{archive.name}.sha256").write_text(f"{digest}  {archive.name}\n", encoding="utf-8")
    return archive


def verify_archive(archive):
    archive = Path(archive)
    sidecar = archive.parent / f"{archive.name}.sha256"
    if not sidecar.is_file():
        raise RuntimeError(f"缺少 sha256 文件：{sidecar.name}")
    expected = sidecar.read_text(encoding="utf-8").split()[0].strip()
    actual = sha256_file(archive)
    if actual != expected:
        raise RuntimeError(f"SHA-256 校验失败：{archive.name}")

    required = {
        "hoping-sync-server", "install.sh", "hoping-sync-server.service",
        "server.example.toml", "README.txt",
    }
    with tarfile.open(archive, "r:gz") as tar:
        names = set()
        exec_modes = {}
        top_dirs = set()
        for member in tar.getmembers():
            parts = Path(member.name).parts
            if not parts or parts[0] in (".", ".."):
                raise RuntimeError(f"归档包含异常路径：{member.name}")
            top_dirs.add(parts[0])
            if member.isdir():
                continue
            rel = parts[1] if len(parts) == 2 else None
            if rel is None or parts[1].startswith(".."):
                raise RuntimeError(f"归档包含非预期层级：{member.name}")
            names.add(rel)
            exec_modes[rel] = bool(member.mode & 0o111)
        if len(top_dirs) != 1 or names != required:
            raise RuntimeError(f"归档内容不完整：{sorted(names)}")
        if not exec_modes.get("hoping-sync-server") or not exec_modes.get("install.sh"):
            raise RuntimeError("二进制或 install.sh 缺少可执行权限")
    return archive.name


def verify_dir(out_dir):
    archives = sorted(Path(out_dir).glob("*.tar.gz"))
    if not archives:
        raise RuntimeError(f"目录下没有 .tar.gz 归档：{out_dir}")
    return [verify_archive(a) for a in archives]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="只检查模板与元数据，不编译")
    parser.add_argument("--json", action="store_true", help="dry-run 输出 JSON")
    parser.add_argument("--verify", action="store_true", help="校验 out-dir 中已有归档")
    parser.add_argument("--targets", help="逗号分隔 Rust target 三元组（默认本机 host）")
    parser.add_argument("--musl-both", action="store_true", help="目标为 x86_64 与 aarch64 两个 Linux musl 三元组")
    parser.add_argument("--bin", help="直接使用已编译好的二进制打包（不运行 cargo）")
    parser.add_argument("--out-dir", default=str(ROOT / "dist" / "server"))
    args = parser.parse_args()

    bash_ok = static_checks()
    version = package_version()

    if args.dry_run:
        targets = args.targets.split(",") if args.targets else [host_triple()]
        summary = {
            "dry_run": True,
            "package": PACKAGE_NAME,
            "version": version,
            "bash_syntax_checked": bash_ok,
            "templates_ok": True,
            "targets": targets,
            "out_dir": str(Path(args.out_dir)),
        }
        print(json.dumps(summary, ensure_ascii=False) if args.json else json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    if args.verify:
        verified = verify_dir(args.out_dir)
        print("校验通过：\n" + "\n".join(verified))
        return 0

    if args.musl_both and args.targets:
        raise RuntimeError("--musl-both 与 --targets 不能同时使用")
    if args.musl_both:
        targets = list(MUSL_TARGETS)
    elif args.targets:
        targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    else:
        targets = [host_triple()]
    if not targets:
        raise RuntimeError("目标列表不能为空")

    out_dir = Path(args.out_dir)
    archives = []
    for target in targets:
        if args.bin:
            binary = Path(args.bin)
            label = target
        else:
            cmd = ["cargo", "build", "--release", "--locked", "-p", "hoping-sync-server",
                   "--bin", "hoping-sync-server", "--target", target]
            print("运行构建：" + " ".join(cmd), flush=True)
            subprocess.run(cmd, cwd=ROOT, check=True)
            binary = ROOT / "target" / target / "release" / ("hoping-sync-server.exe" if target.endswith("windows-msvc") else "hoping-sync-server")
            label = target
        archive = build_archive(binary, label, out_dir, version)
        verify_archive(archive)
        archives.append(archive)

    for archive in archives:
        digest = sha256_file(archive)
        print(f"{archive}  ({archive.stat().st_size} bytes, sha256={digest})")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, subprocess.CalledProcessError) as err:
        print(f"服务端打包失败：{err}", file=sys.stderr)
        sys.exit(1)
