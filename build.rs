use std::{env, fs, path::PathBuf};

fn main() {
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
        attributes = attributes
            .windows_attributes(tauri_build::WindowsAttributes::new().window_icon_path(path));
    }
    tauri_build::try_build(attributes).expect("无法生成应用资源");
}
