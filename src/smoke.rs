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
    use hoping_sync_core::rules::FilterRules;
    use hoping_sync_server::engine::{serve_tcp, ServerRuntime};
    use hoping_sync_server::{init_data_dir, inspect_root, open_store};

    let root = tempfile::tempdir().unwrap();

    // Start a real TLS sync server for the new desktop server-task smoke flow.
    let srv_data = root.path().join("srv-data");
    let srv_root = root.path().join("srv-root");
    let srv_local = root.path().join("srv-local");
    fs::create_dir_all(&srv_root).unwrap();
    fs::create_dir(&srv_local).unwrap();
    fs::write(srv_root.join("from-server.txt"), "server smoke data").unwrap();
    init_data_dir(&srv_data, Some("127.0.0.1:0")).unwrap();
    let (_, mut store) = open_store(&srv_data).unwrap();
    let (canonical_srv, dev, ino) = inspect_root(&srv_root).unwrap();
    store.create_space("docs", &canonical_srv.to_string_lossy(), dev, ino, &serde_json::to_string(&FilterRules::default()).unwrap(), true).unwrap();
    drop(store);
    let runtime = ServerRuntime::open(&srv_data).unwrap();
    let token = runtime.issue_token("docs", "smoke-pc").unwrap();
    for _ in 0..200 {
        if runtime.store().entries_for_space(1, false).unwrap().iter().any(|e| e.path == "from-server.txt") {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let addr = std_listener.local_addr().unwrap();
    let bundle_path = root.path().join("bundle.json");
    let ca_pem = fs::read_to_string(srv_data.join("ca.pem")).unwrap();
    fs::write(&bundle_path, serde_json::json!({
        "server_addr": addr.to_string(),
        "space_name": "docs",
        "device_name": "smoke-pc",
        "auth_token": token,
        "ca_pem": ca_pem,
    }).to_string()).unwrap();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let _ = serve_tcp(runtime, listener, rx).await;
        });
    });

    let bundle_str = bundle_path.to_str().unwrap().to_string();
    let srv_local_str = srv_local.to_str().unwrap().to_string();
    builder.on_page_load(move |view, event| {
        let _keep_temp_root_alive = &root;
        if event.event() != PageLoadEvent::Finished {
            return;
        }
        let script = include_str!("smoke.js")
            .replace("__SRV_BUNDLE__", &bundle_str.replace('\'', "\\'"))
            .replace("__SRV_LOCAL__", &srv_local_str.replace('\'', "\\'"));
        view.eval(script).unwrap();
        let view = view.clone();
        let delete_path = srv_local.join("from-server.txt");
        let server_file = srv_root.join("from-server.txt");
        let requested = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seed_requested = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seed_root = srv_local.clone();
        std::thread::spawn(move || {
            let mut removed_for_delete_test = false;
            let mut seeded = false;
            for _attempt in 0..400 {
                std::thread::sleep(Duration::from_millis(100));
                let seed_flag = std::sync::Arc::clone(&seed_requested);
                view.eval_with_callback("document.body.dataset.smokeSeedReady || ''", move |value| {
                    if value.contains("1") {
                        seed_flag.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }).unwrap();
                if seed_requested.load(std::sync::atomic::Ordering::Relaxed) && !seeded {
                    for i in 0..24 {
                        fs::write(seed_root.join(format!("batch-{i}.txt")), b"x").unwrap();
                    }
                    let long_dir = format!("nested-{}-{}", "a".repeat(60), "b".repeat(60));
                    let long_name = format!("{}.txt", "长文件名".repeat(16));
                    fs::create_dir_all(seed_root.join(&long_dir)).unwrap();
                    fs::write(seed_root.join(&long_dir).join(&long_name), b"deep").unwrap();
                    seeded = true;
                    view.eval("document.body.dataset.smokeSeeded = '1'").unwrap();
                }
                let flag = std::sync::Arc::clone(&requested);
                view.eval_with_callback("document.body.dataset.smokeDeleteReady || ''", move |value| {
                    if value.contains("1") {
                        flag.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }).unwrap();
                if requested.load(std::sync::atomic::Ordering::Relaxed) && !removed_for_delete_test {
                    let _ = fs::remove_file(&delete_path);
                    if !delete_path.exists() {
                        removed_for_delete_test = true;
                        view.eval("document.body.dataset.smokeFileDeleted = '1'").unwrap();
                    }
                }
                let result = !server_file.exists() && removed_for_delete_test;
                let handle = view.app_handle().clone();
                view.eval_with_callback(
                    "document.getElementById('status')?.textContent",
                    move |message| {
                        if message.contains("SMOKE-ERR") {
                        eprintln!("UI smoke JS error: {message}");
                        handle.exit(3);
                    }
                    if result && message.contains("双向同步自测完成") {
                            println!("UI smoke OK: {message}");
                            handle.exit(0);
                        }
                    },
                )
                .unwrap();
            }
            eprintln!("UI smoke timeout");
            view.eval_with_callback("document.getElementById('status')?.textContent", |m| {
                eprintln!("UI smoke last status: {m}");
            }).unwrap();
            view.app_handle().exit(1);
        });
    })
}
