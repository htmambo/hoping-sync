#!/usr/bin/env python3
"""在本机为多端同步打包，客户端内置两种 Linux NAS Agent。"""

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PREBUILT = ROOT / "agent/prebuilt"
FORMATS = {
    "Linux": ("appimage", "deb", "pacman", "rpm"),
    "Darwin": ("dmg", "app"),
    "Windows": ("nsis", "msi"),
}
LINUX_FAMILIES = {
    "deb": {"debian", "ubuntu", "linuxmint", "pop", "raspbian"},
    "pacman": {"arch", "manjaro", "endeavouros", "cachyos"},
    "rpm": {"fedora", "rhel", "centos", "rocky", "almalinux", "suse", "opensuse",
            "opensuse-leap", "opensuse-tumbleweed"},
}


def select_format(system, release, requested):
    if system not in FORMATS:
        raise ValueError(f"暂不支持 {system}")
    if requested:
        if requested not in FORMATS[system]:
            raise ValueError(f"{system} 支持的格式为 {', '.join(FORMATS[system])}")
        return requested
    if system == "Linux":
        for distro in [release.get("ID", ""), *release.get("ID_LIKE", "").split()]:
            for fmt, family in LINUX_FAMILIES.items():
                if distro.lower() in family:
                    return fmt
    return FORMATS[system][0]


def rust_host(system):
    # 以实际编译器为准，避免在 Rosetta 或 Windows 模拟环境下误标产物。
    host = subprocess.check_output(["rustc", "--print", "host-tuple"], cwd=ROOT, text=True).strip()
    targets = {
        "Linux": r"(x86_64|aarch64|i686|armv7)-unknown-linux-(gnu|musl)(eabihf)?",
        "Darwin": r"(x86_64|aarch64)-apple-darwin",
        "Windows": r"(x86_64|aarch64|i686)-pc-windows-msvc",
    }
    if not re.fullmatch(targets[system], host):
        raise ValueError(f"请使用本机平台的 Rust 工具链（Windows 需 MSVC），当前为 {host}")
    return host


def agent_environment(version):
    manifest = json.loads((PREBUILT / "manifest.json").read_text(encoding="utf-8"))
    source = (ROOT / "agent/src/lib.rs").read_text(encoding="utf-8")
    protocol = re.search(r'pub const PROTOCOL: &str = "([0-9]+)";', source)
    if manifest["version"] != version or not protocol or manifest["protocol"] != protocol[1]:
        raise ValueError("预编译 NAS Agent 的版本或协议与源码不匹配，请更新 agent/prebuilt")
    agents = {}
    for arch in ("x86_64", "aarch64"):
        path = PREBUILT / f"hoping-sync-agent-{arch}"
        if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["sha256"][arch]:
            raise ValueError(f"NAS Agent SHA-256 校验失败，文件为 {path}")
        agents[f"HOPING_SYNC_AGENT_{arch.upper()}"] = str(path)
    return agents


def tauri_cli():
    if shutil.which("cargo-tauri"):
        return ["cargo", "tauri"]
    if cli := shutil.which("tauri"):
        return [cli]
    if npx := shutil.which("npx"):
        return [npx, "--yes", "@tauri-apps/cli@2.13.1"]
    raise ValueError('请安装 Tauri CLI，执行 cargo install tauri-cli --version "^2.13" --locked')


def package_pacman(folder):
    # Tauri 生成归档和 PKGBUILD，makepkg 生成可直接安装的包。
    # 仅通过 fakeroot 设置包内所有权，兼容只映射当前用户的构建容器。
    env = dict(os.environ, PKGDEST=str(folder), PKGEXT=".pkg.tar.zst", FAKEROOTDONTTRYCHOWN="1")
    subprocess.run(["makepkg", "--force", "--clean", "--noconfirm"], cwd=folder, env=env, check=True)
    packages = subprocess.check_output(["makepkg", "--packagelist"], cwd=folder, env=env, text=True)
    for path in packages.splitlines():
        if not Path(path).is_file():
            raise ValueError(f"找不到生成的包 {path}")
        print(f"安装包  {path}")


def main():
    if sys.version_info < (3, 10):
        sys.exit("打包需要 Python 3.10 或更高版本")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--format", help="指定格式，支持 deb、pacman、rpm、appimage、app、dmg、nsis、msi")
    parser.add_argument("--dry-run", action="store_true", help="仅检查目标和内置 Agent")
    args = parser.parse_args()
    system = platform.system()
    release = {}
    if system == "Linux":
        try:
            release = platform.freedesktop_os_release()
        except OSError:
            pass  # 无 os-release 时按通用 Linux 处理。
    fmt = select_format(system, release, args.format)
    host = rust_host(system)
    command = ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]
    metadata = json.loads(subprocess.check_output(command, cwd=ROOT))
    version = json.loads((ROOT / "tauri.conf.json").read_text(encoding="utf-8"))["version"]
    versions = {p["name"]: p["version"] for p in metadata["packages"]}
    if any(versions[name] != version for name in ("hoping-sync-client", "hoping-sync-server", "hoping-sync-agent")):
        raise ValueError("请统一 Cargo 工作区和 tauri.conf.json 的版本")
    agents = agent_environment(version)
    output = Path(metadata["target_directory"]) / host / "release/bundle"
    print(f"{release.get('PRETTY_NAME', system)} · {host} · {fmt} · {version}")
    print("NAS Agent 校验通过 · Linux x86_64 + aarch64")
    print(f"输出目录  {output}", flush=True)
    if args.dry_run:
        return

    if fmt == "pacman" and not shutil.which("makepkg"):
        raise ValueError("请安装 makepkg 和 base-devel，或使用 --format appimage")
    cli = tauri_cli()
    config = {"bundle": {"active": True}}
    override = ROOT / "target" / f"package-{host}.json"
    override.parent.mkdir(exist_ok=True)
    if system == "Linux":
        # DEB 和 RPM 需要 ASCII 包名，中文菜单名由 desktop 模板提供。
        config["productName"] = "hoping-sync-client"
    else:
        icons = Path("target/package-icons")
        subprocess.run([*cli, "icon", "icons/bridge.svg", "-o", icons], cwd=ROOT, check=True)
        icon = "icon.icns" if system == "Darwin" else "icon.ico"
        config["bundle"]["icon"] = ["icons/icon.png", (icons / icon).as_posix()]

    content = json.dumps(config)
    if not override.exists() or override.read_text(encoding="utf-8") != content:
        override.write_text(content, encoding="utf-8")
    subprocess.run(
        [*cli, "build", "--ci", "--target", host, "--bundles", fmt,
         "--config", override.relative_to(ROOT), "--", "--locked"],
        cwd=ROOT,
        env={**os.environ, **agents},
        check=True,
    )
    if fmt == "pacman":
        package_pacman(output / "pacman")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        sys.exit(f"打包失败  {error}")
