use std::{env, fs, path::PathBuf};

/// 把 macOS 菜单栏用的单色托盘图标在编译期解码成原始 RGBA。
///
/// 菜单栏图标必须是「纯黑 + 透明背景」的模板图，系统才会按深浅色菜单栏自动反色；
/// 运行时解码 PNG 需要额外的图像依赖，因此在 build 阶段完成，产物直接内联进二进制。
fn embed_tray_icon() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    println!("cargo:rerun-if-changed=icons/tray.png");
    let data = fs::read("icons/tray.png").expect("无法读取托盘图标 icons/tray.png");
    let decoder = png::Decoder::new(std::io::Cursor::new(data));
    let mut reader = decoder.read_info().expect("无法解析托盘图标");
    let mut buffer = vec![0u8; reader.output_buffer_size().unwrap_or_default()];
    let info = reader.next_frame(&mut buffer).expect("无法解码托盘图标");
    assert_eq!(
        info.color_type,
        png::ColorType::Rgba,
        "托盘图标必须是 RGBA 通道"
    );
    fs::write(out.join("tray_icon.rgba"), &buffer).expect("无法写入托盘图标数据");
    fs::write(
        out.join("tray_icon_size.rs"),
        format!(
            "const TRAY_ICON_WIDTH: u32 = {};\nconst TRAY_ICON_HEIGHT: u32 = {};\n",
            info.width, info.height
        ),
    )
    .expect("无法写入托盘图标尺寸");
}

fn main() {
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_GUI");
    if env::var_os("CARGO_FEATURE_GUI").is_none() {
        return;
    }
    embed_tray_icon();
    let mut attributes = tauri_build::Attributes::new();
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        // Windows 可执行文件需要多尺寸的 .ico（16/24/32/48/64/256），
        // 由 tauri icon 一次生成，直接作为窗口图标资源嵌入。
        println!("cargo:rerun-if-changed=icons/icon.ico");
        let icon = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("icons/icon.ico");
        attributes = attributes
            .windows_attributes(tauri_build::WindowsAttributes::new().window_icon_path(icon));
    }
    tauri_build::try_build(attributes).expect("无法生成应用资源");
}
