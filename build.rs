use std::{env, fs, path::PathBuf, process::Command};

fn embed_agents() {
    for path in ["agent/src", "agent/Cargo.toml", "Cargo.lock", "Cargo.toml"] {
        println!("cargo:rerun-if-changed={path}");
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let host = env::var("HOST").unwrap();
    let mut agents = String::from("&[\n");
    for arch in ["x86_64", "aarch64"] {
        let key = format!("HOPING_SYNC_AGENT_{}", arch.to_uppercase());
        println!("cargo:rerun-if-env-changed={key}");
        let path = if let Some(path) = env::var_os(&key) {
            let path = fs::canonicalize(path).expect("无法读取指定的 NAS Agent");
            println!("cargo:rerun-if-changed={}", path.display());
            path
        } else if host.starts_with(&format!("{arch}-unknown-linux-")) {
            // A separate target directory avoids waiting on the parent's Cargo lock.
            let target = out.join("agent-build");
            let status = Command::new(env::var_os("CARGO").unwrap())
                .args([
                    "build",
                    "--locked",
                    "--release",
                    "-p",
                    "hoping-sync-agent",
                    "--target",
                    &host,
                    "--target-dir",
                ])
                .arg(&target)
                .env_remove("RUSTC_WORKSPACE_WRAPPER")
                .env_remove("CARGO_ENCODED_RUSTFLAGS")
                .status()
                .expect("无法构建 NAS Agent");
            assert!(status.success(), "构建 NAS Agent 失败");
            target.join(&host).join("release/hoping-sync-agent")
        } else {
            continue;
        };
        agents.push_str(&format!("({arch:?}, include_bytes!({path:?}) as &[u8]),\n"));
    }
    agents.push(']');
    fs::write(out.join("agents.rs"), agents).unwrap();
}

fn main() {
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_GUI");
    if env::var_os("CARGO_FEATURE_GUI").is_none() {
        return;
    }
    embed_agents();
    let mut attributes = tauri_build::Attributes::new();
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let png = include_bytes!("icons/icon.png");
        let mut icon = vec![0, 0, 1, 0, 1, 0, 128, 128, 0, 0, 1, 0, 32, 0];
        icon.extend_from_slice(&(png.len() as u32).to_le_bytes());
        icon.extend_from_slice(&22u32.to_le_bytes());
        icon.extend_from_slice(png);
        let path = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("icon.ico");
        std::fs::write(&path, icon).expect("无法生成 Windows 图标");
        attributes = attributes
            .windows_attributes(tauri_build::WindowsAttributes::new().window_icon_path(path));
    }
    tauri_build::try_build(attributes).expect("无法生成应用资源")
}
