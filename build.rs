use std::{env, fs, path::PathBuf};

fn embed_agents() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let mut agents = String::from("&[\n");
    for arch in ["x86_64", "aarch64"] {
        let key = format!("HOPING_SYNC_AGENT_{}", arch.to_uppercase());
        println!("cargo:rerun-if-env-changed={key}");
        let prebuilt = format!("agent/prebuilt/hoping-sync-agent-{arch}");
        println!("cargo:rerun-if-changed={prebuilt}");
        let path = if let Some(path) = env::var_os(&key) {
            PathBuf::from(path)
        } else {
            PathBuf::from(&prebuilt)
        };
        let path = fs::canonicalize(&path)
            .unwrap_or_else(|err| panic!("无法读取 NAS Agent {}：{err}", path.display()));
        agents.push_str(&format!("({arch:?}, include_bytes!({path:?}) as &[u8]),\n"));
    }
    agents.push(']');
    fs::write(out.join("agents.rs"), agents).unwrap();
}

fn main() {
    embed_agents();
    println!("cargo:rerun-if-changed=agent/src");
    println!("cargo:rerun-if-changed=agent/Cargo.toml");
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_GUI");
    if env::var_os("CARGO_FEATURE_GUI").is_none() {
        return;
    }
    let mut attributes = tauri_build::Attributes::new();
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let png = include_bytes!("icons/icon.png");
        let mut icon = vec![0, 0, 1, 0, 1, 0, 128, 128, 0, 0, 1, 0, 32, 0];
        icon.extend_from_slice(&(png.len() as u32).to_le_bytes());
        icon.extend_from_slice(&22u32.to_le_bytes());
        icon.extend_from_slice(png);
        let path = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("icon.ico");
        fs::write(&path, icon).expect("无法生成 Windows 图标");
        attributes = attributes.windows_attributes(tauri_build::WindowsAttributes::new().window_icon_path(path));
    }
    tauri_build::try_build(attributes).expect("无法生成应用资源");
}
