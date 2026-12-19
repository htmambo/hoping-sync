use std::{fs, time::Duration};
use tauri::{webview::PageLoadEvent, Builder, Manager, Wry};

pub fn check_tray(menu: &tauri::menu::Menu<Wry>) -> tauri::Result<()> {
    let mut rows = Vec::new();
    let original = menu.items()?.len();
    let upload = "↑ 上传 · 1 个文件 · 文档";
    let download = "↓ 下载 · 2 个文件 · 文档";
    let mut labels = vec![upload.to_owned()];
    labels.extend((1..=4).map(|index| format!("排队中 · 任务{index}")));
    super::update_rows(menu, &mut rows, labels)?;
    let items = menu.items()?;
    assert_eq!(items.len(), original + 5);
    assert_eq!(items[1].as_menuitem().unwrap().text()?, upload);
    super::update_rows(menu, &mut rows, vec![download.into()])?;
    let items = menu.items()?;
    assert_eq!(items.len(), original + 1);
    assert_eq!(items[1].as_menuitem().unwrap().text()?, download);
    super::update_rows(menu, &mut rows, Vec::new())?;
    assert_eq!(menu.items()?.len(), original);
    println!("Tray smoke OK");
    Ok(())
}

pub fn attach(builder: Builder<Wry>) -> Builder<Wry> {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let target = root.path().join("target");
    let peer = root.path().join("peer");
    fs::create_dir(&peer).unwrap();
    fs::write(peer.join("对端.txt"), "other").unwrap();
    fs::create_dir(&source).unwrap();
    fs::create_dir(&target).unwrap();
    fs::write(source.join("样例.txt"), "example").unwrap();
    builder.on_page_load(move |view, event| {
        if event.event() != PageLoadEvent::Finished {
            return;
        }
        let script = include_str!("smoke.js").replace(
            "__ROOT__",
            &root
                .path()
                .to_str()
                .unwrap()
                .replace('\\', "/")
                .replace('\'', "\\'"),
        );
        view.eval(script).unwrap();
        let view = view.clone();
        let file = target.join("样例.txt");
        let incoming = source.join("对端.txt");
        let outgoing = peer.join("样例.txt");
        std::thread::spawn(move || {
            for _attempt in 0..200 {
                std::thread::sleep(Duration::from_millis(100));
                let result = fs::read_to_string(&file).is_ok_and(|text| text == "example")
                    && fs::read_to_string(&incoming).is_ok_and(|text| text == "other")
                    && fs::read_to_string(&outgoing).is_ok_and(|text| text == "example");
                let handle = view.app_handle().clone();
                view.eval_with_callback(
                    "document.getElementById('status')?.textContent",
                    move |message| {
                        if result && message.contains("单向和双向同步完成") {
                            println!("UI smoke OK: {message}");
                            handle.exit(0);
                        }
                    },
                )
                .unwrap();
            }
            eprintln!("UI smoke timeout");
            view.app_handle().exit(1);
        });
    })
}
