mod headless;
#[cfg(feature = "gui")]
mod app_state;
#[cfg(feature = "ui-smoke")]
mod smoke;
#[cfg(feature = "ui-smoke")]
pub(crate) use gui::update_rows;
#[cfg(feature = "gui")]
mod remote_tasks;
#[cfg(feature = "gui")]
mod window_state;

#[cfg(feature = "gui")]
mod gui {
    #[cfg(target_os = "macos")]
    include!(concat!(env!("OUT_DIR"), "/tray_icon_size.rs"));

    use crate::app_state::{self, AppState, LogEntry};
    use crate::remote_tasks::{bundle_info, BundleInfo, RemoteJobInput, RemoteTaskStatus, RemoteTasks};
    use crate::window_state;
    use std::{sync::Mutex, thread, time::Duration};
    use tauri::{
        menu::{Menu, MenuItem},
        tray::TrayIconBuilder,
        Manager, State,
    };
    use tauri_plugin_dialog::DialogExt;

    #[tauri::command]
    async fn folder(app: tauri::AppHandle) -> Option<String> {
        app.dialog()
            .file()
            .blocking_pick_folder()?
            .into_path()
            .ok()?
            .into_os_string()
            .into_string()
            .ok()
    }

    #[tauri::command]
    fn set_theme(window: tauri::WebviewWindow, theme: Option<tauri::Theme>) -> Result<(), String> {
        window.set_theme(theme).map_err(|err| err.to_string())
    }

    #[tauri::command]
    fn app_version() -> String {
        env!("CARGO_PKG_VERSION").to_string()
    }

    #[tauri::command]
    async fn sync_log(state: State<'_, Mutex<AppState>>) -> Result<Vec<LogEntry>, String> {
        state.lock().map_err(|_| "日志锁冲突")?.logs()
    }

    #[tauri::command]
    async fn list_server_tasks(manager: State<'_, Mutex<RemoteTasks>>) -> Result<Vec<RemoteTaskStatus>, String> {
        manager.lock().map_err(|_| "双向任务锁冲突")?.list()
    }

    #[tauri::command]
    async fn save_server_task(
        id: Option<i64>,
        input: RemoteJobInput,
        manager: State<'_, Mutex<RemoteTasks>>,
    ) -> Result<i64, String> {
        manager.lock().map_err(|_| "双向任务锁冲突")?.save(id, input)
    }

    #[tauri::command]
    async fn server_task_action(
        id: i64,
        action: String,
        manager: State<'_, Mutex<RemoteTasks>>,
    ) -> Result<(), String> {
        manager.lock().map_err(|_| "双向任务锁冲突")?.action(id, &action)
    }

    #[tauri::command]
    async fn pick_server_bundle(app: tauri::AppHandle) -> Result<Option<BundleInfo>, String> {
        let picked = app.dialog().file().add_filter("hoping-sync 注册文件", &["json"]).blocking_pick_file();
        let Some(file) = picked else { return Ok(None) };
        let path = file.into_path().map_err(|err| err.to_string())?;
        let path_str = path.to_str().ok_or("路径不是有效 UTF-8")?;
        bundle_info(path_str).map(Some)
    }

    #[tauri::command]
    async fn inspect_server_bundle(path: String) -> Result<BundleInfo, String> {
        bundle_info(&path)
    }

    fn show_main(app: &tauri::AppHandle) {
        if let Some(window) = app.get_webview_window("main") {
            let _ = window.show();
            let _ = window.unminimize();
            let _ = window.set_focus();
        }
    }

    pub(crate) fn update_rows(
        menu: &Menu<tauri::Wry>,
        rows: &mut Vec<(MenuItem<tauri::Wry>, String)>,
        labels: Vec<String>,
    ) -> tauri::Result<()> {
        while rows.len() > labels.len() {
            menu.remove(&rows.last().unwrap().0)?;
            rows.pop();
        }
        for (index, label) in labels.into_iter().enumerate() {
            if let Some((item, previous)) = rows.get_mut(index) {
                if *previous != label {
                    item.set_text(&label)?;
                    *previous = label;
                }
            } else {
                let item = MenuItem::new(menu.app_handle(), &label, false, None::<&str>)?;
                menu.insert(&item, index + 1)?;
                rows.push((item, label));
            }
        }
        Ok(())
    }

    fn setup(app: &mut tauri::App) -> Result<(), Box<dyn std::error::Error>> {
        #[cfg(not(feature = "ui-smoke"))]
        let data = app.path().app_data_dir()?;
        #[cfg(feature = "ui-smoke")]
        let data = {
            let temporary = tempfile::tempdir()?;
            let data = temporary.path().to_owned();
            app.manage(temporary);
            data
        };
        let window_state = window_state::WindowState::open(&data);
        if let Some(window) = app.get_webview_window("main") {
            window_state.restore(&window);
        }
        app.manage(Mutex::new(window_state));
        let remote = RemoteTasks::open(data.clone())?;
        app.manage(Mutex::new(AppState::open(data)?));
        app.manage(Mutex::new(remote));
        let item = |id, label| MenuItem::with_id(app, id, label, true, None::<&str>);
        let open = item("open", "打开多端同步")?;
        let run = item("now", "立即同步全部已启用双向任务")?;
        let pause = item("pause", "暂停全部双向任务")?;
        let quit = item("quit", "安全退出")?;
        let menu = Menu::with_items(app, &[&open, &run, &pause, &quit])?;
        // macOS 菜单栏只显示单色模板图标，系统按菜单栏深浅色自动反色；
        // Windows 与 Linux 的托盘沿用彩色应用图标。
        #[cfg(target_os = "macos")]
        let tray_icon = tauri::image::Image::new(
            include_bytes!(concat!(env!("OUT_DIR"), "/tray_icon.rgba")),
            TRAY_ICON_WIDTH,
            TRAY_ICON_HEIGHT,
        );
        #[cfg(not(target_os = "macos"))]
        let tray_icon = app.default_window_icon().ok_or("缺少应用图标")?.clone();
        TrayIconBuilder::new()
            .menu(&menu)
            .icon_templated(tray_icon)
            .on_menu_event(|app, event| match event.id.as_ref() {
                "open" => show_main(app),
                "quit" => app.state::<Mutex<AppState>>().lock().unwrap().quitting = true,
                action @ ("now" | "pause") => {
                    if let Ok(mut remote) = app.state::<Mutex<RemoteTasks>>().lock() {
                        remote.all(action);
                    }
                }
                _ => (),
            })
            .build(app)?;
        #[cfg(feature = "ui-smoke")]
        crate::smoke::check_tray(&menu)?;
        let handle = app.handle().clone();
        thread::spawn(move || {
            let mut last = None;
            let mut rows = Vec::new();
            loop {
                let quitting = handle.state::<Mutex<AppState>>().lock().unwrap().quitting;
                if quitting {
                    let tasks = handle.state::<Mutex<RemoteTasks>>();
                    let workers = tasks.lock().unwrap().stop_all();
                    for worker in workers {
                        let _ = worker.join();
                    }
                    tasks.lock().unwrap().finish_stop();
                    window_state::save_main(&handle);
                    handle.exit(0);
                    return;
                }
                let statuses = handle.state::<Mutex<RemoteTasks>>().lock().unwrap().list().unwrap_or_default();
                let counts = (
                    statuses.iter().filter(|s| s.enabled).count(),
                    statuses.iter().filter(|s| s.busy).count(),
                );
                if last != Some(counts) {
                    let _ = open.set_text(format!(
                        "打开多端同步 · 已启用 {} · 处理中 {}",
                        counts.0, counts.1
                    ));
                    last = Some(counts);
                }
                let task_labels = statuses.iter().filter(|s| s.busy || s.auto_running).map(|s| {
                    let phase = s.message.split('\n').next().unwrap_or_default();
                    format!("{phase} · {}", s.job.name)
                }).collect();
                if let Err(err) = update_rows(&menu, &mut rows, app_state::tray_rows(task_labels)) {
                    eprintln!("刷新托盘任务失败：{err}");
                }
                thread::sleep(Duration::from_millis(400));
            }
        });
        Ok(())
    }

    pub fn run() {
        let builder = tauri::Builder::default();
        let builder = if cfg!(feature = "ui-smoke") {
            builder
        } else {
            builder.plugin(tauri_plugin_single_instance::init(|app, _, _| {
                show_main(app)
            }))
        };
        #[cfg(feature = "ui-smoke")]
        let builder = crate::smoke::attach(builder);
        builder
            .plugin(tauri_plugin_dialog::init())
            .setup(setup)
            .on_window_event(|window, event| {
                window_state::handle_event(window, event);
                if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                    api.prevent_close();
                    let _ = window.hide();
                }
            })
            .invoke_handler(tauri::generate_handler![
                folder,
                set_theme,
                app_version,
                sync_log,
                list_server_tasks,
                save_server_task,
                server_task_action,
                pick_server_bundle,
                inspect_server_bundle
            ])
            .run(tauri::generate_context!())
            .expect("无法启动桌面窗口");
    }
}

#[cfg(feature = "gui")]
fn main() {
    headless::early_exit_if_requested();
    gui::run();
}

#[cfg(not(feature = "gui"))]
fn main() {
    headless::run_without_gui();
}
