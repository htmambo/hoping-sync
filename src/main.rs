mod headless;
#[cfg(feature = "gui")]
mod bidirectional;
#[cfg(feature = "gui")]
mod platform;
#[cfg(feature = "ui-smoke")]
mod smoke;
#[cfg(feature = "ui-smoke")]
pub(crate) use gui::update_rows;
#[cfg(feature = "gui")]
mod sync;
#[cfg(feature = "gui")]
mod tasks;
#[cfg(feature = "gui")]
mod remote_tasks;
#[cfg(feature = "gui")]
mod window_state;

#[cfg(feature = "gui")]
mod gui {
    use crate::{bidirectional, platform, tasks, window_state};
    use crate::remote_tasks::{bundle_info, RemoteJobInput, RemoteTaskStatus, RemoteTasks};
    use crate::remote_tasks::BundleInfo;
    use crate::bidirectional::{SyncJob, SyncMode};
    use std::{sync::Mutex, thread, time::Duration};
    use crate::sync::{Job, Plan, Summary};
    use crate::tasks::{LogEntry, Status, Tasks};
    use tauri::{
        ipc::Channel,
        menu::{Menu, MenuItem},
        tray::TrayIconBuilder,
        Manager, State,
    };
    use tauri_plugin_dialog::DialogExt;

    #[derive(Default)]
    struct Session {
        plan: Mutex<Option<Plan>>,
        operation: Mutex<()>,
    }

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
    async fn sync_log(tasks: State<'_, Mutex<Tasks>>) -> Result<Vec<LogEntry>, String> {
        tasks.lock().unwrap().logs()
    }

    #[tauri::command]
    async fn preview(
        job: Job,
        session: State<'_, Session>,
        tasks: State<'_, Mutex<Tasks>>,
    ) -> Result<Summary, String> {
        let _operation = session
            .operation
            .try_lock()
            .map_err(|_| "另一个任务正在运行")?;
        let mut slot = session.plan.try_lock().map_err(|_| "另一个任务正在运行")?;
        *slot = None;
        let label = format!("单向预览 · {}", job.tray_label());
        let result = Plan::preview(job).map(|plan| {
            let summary = plan.summary();
            *slot = Some(plan);
            summary
        });
        tasks.lock().unwrap().record(&label, &result, |summary| {
            format!("待新增 {} 个文件", summary.count)
        });
        result
    }

    #[tauri::command]
    async fn transfer(
        job: Job,
        session: State<'_, Session>,
        tasks: State<'_, Mutex<Tasks>>,
        progress: Channel<Summary>,
    ) -> Result<Summary, String> {
        let _operation = session
            .operation
            .try_lock()
            .map_err(|_| "另一个任务正在运行")?;
        let mut slot = session.plan.try_lock().map_err(|_| "另一个任务正在运行")?;
        let plan = slot.take().ok_or("请先预览")?;
        let label = job.tray_label();
        tasks.lock().unwrap().manual = Some("单向补传 · 检查中…".into());
        let result = plan.transfer(job, |summary| {
            tasks.lock().unwrap().manual = Some(format!("{label} · 已传 {} 个文件", summary.count));
            if summary.count > 0 {
                let _ = progress.send(summary);
            }
        });
        let mut tasks = tasks.lock().unwrap();
        tasks.manual = None;
        tasks.record(&label, &result, |summary| {
            format!("已新增 {} 个文件", summary.count)
        });
        result
    }

    #[tauri::command]
    fn device_name() -> String {
        bidirectional::device_name()
    }

    #[tauri::command]
    async fn save_task(
        id: Option<i64>,
        mut job: SyncJob,
        previous_mode: Option<SyncMode>,
        tasks: State<'_, Mutex<Tasks>>,
    ) -> Result<i64, String> {
        if job.device.is_empty() {
            job.device = bidirectional::device_name();
        }
        tasks.lock().unwrap().save(id, job, previous_mode)
    }

    #[tauri::command]
    async fn task_action(
        id: i64,
        action: String,
        tasks: State<'_, Mutex<Tasks>>,
    ) -> Result<(), String> {
        tasks.lock().unwrap().action(id, &action)
    }

    #[tauri::command]
    async fn list_tasks(tasks: State<'_, Mutex<Tasks>>) -> Result<Vec<Status>, String> {
        Ok(tasks.lock().unwrap().list())
    }

    #[tauri::command]
    async fn list_server_tasks(manager: State<'_, Mutex<RemoteTasks>>) -> Result<Vec<RemoteTaskStatus>, String> {
        manager.lock().map_err(|_| "服务器任务锁冲突")?.list()
    }

    #[tauri::command]
    async fn save_server_task(
        id: Option<i64>,
        input: RemoteJobInput,
        migrate_from: Option<i64>,
        manager: State<'_, Mutex<RemoteTasks>>,
        legacy: State<'_, Mutex<Tasks>>,
    ) -> Result<i64, String> {
        let mut legacy = legacy.lock().map_err(|_| "旧任务锁冲突")?;
        let mut manager = manager.lock().map_err(|_| "服务器任务锁冲突")?;
        manager.save(id, input, migrate_from, &mut legacy)
    }

    #[tauri::command]
    async fn server_task_action(
        id: i64,
        action: String,
        manager: State<'_, Mutex<RemoteTasks>>,
        legacy: State<'_, Mutex<Tasks>>,
    ) -> Result<(), String> {
        let mut legacy = legacy.lock().map_err(|_| "旧任务锁冲突")?;
        let mut manager = manager.lock().map_err(|_| "服务器任务锁冲突")?;
        manager.action(id, &action, &mut legacy)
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
        platform::cleanup_orphan_nas_helpers();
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
        app.manage(Mutex::new(Tasks::open(data)?));
        app.manage(Mutex::new(remote));
        let item = |id, label| MenuItem::with_id(app, id, label, true, None::<&str>);
        let open = item("open", "打开多端同步")?;
        let run = item("now", "立即同步全部已启用任务")?;
        let pause = item("pause", "暂停全部")?;
        let quit = item("quit", "安全退出")?;
        let menu = Menu::with_items(app, &[&open, &run, &pause, &quit])?;
        TrayIconBuilder::new()
            .menu(&menu)
            .icon(app.default_window_icon().ok_or("缺少应用图标")?.clone())
            .on_menu_event(|app, event| match event.id.as_ref() {
                "open" => show_main(app),
                "quit" => app.state::<Mutex<Tasks>>().lock().unwrap().shutdown(),
                action @ ("now" | "pause") => app.state::<Mutex<Tasks>>().lock().unwrap().all(action),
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
                let (counts, labels, quitting) = {
                    let tasks = handle.state::<Mutex<Tasks>>();
                    let tasks = tasks.lock().unwrap();
                    (tasks.counts(), tasks.tray_rows(), tasks.quitting)
                };
                if quitting {
                    handle.state::<Mutex<RemoteTasks>>().lock().unwrap().shutdown();
                    let session = handle.state::<Session>();
                    let _operation = session.operation.lock().unwrap();
                    window_state::save_main(&handle);
                    handle.exit(0);
                    return;
                }
                if last != Some(counts) {
                    let _ = open.set_text(format!(
                        "打开多端同步 · 已启用 {} · 处理中 {}",
                        counts.0, counts.1
                    ));
                    last = Some(counts);
                }
                if let Err(err) = update_rows(&menu, &mut rows, labels) {
                    eprintln!("刷新托盘任务失败：{err}");
                }
                thread::sleep(Duration::from_millis(400));
            }
        });
        let handle = app.handle().clone();
        thread::spawn(move || loop {
            let session = handle.state::<Session>();
            if let Ok(_operation) = session.operation.try_lock() {
                tasks::tick(&handle.state::<Mutex<Tasks>>());
            }
            thread::sleep(Duration::from_millis(300));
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
            .manage(Session::default())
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
                sync_log,
                preview,
                transfer,
                device_name,
                save_task,
                task_action,
                list_tasks,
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
