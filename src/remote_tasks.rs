use hoping_sync_client_engine::{ClientEngine, ClientEngineConfig, MigrationPreview, SyncProgress, SyncReport};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::id as process_id;
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

const DB_BUSY_TIMEOUT: &str = "PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;";

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteJobInput {
    pub name: String,
    pub bundle_path: String,
    pub local_root: String,
    pub auto: bool,
    pub poll_ms: u64,
    #[serde(default)]
    pub download_limit_kbps: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BundleInfo {
    pub path: String,
    pub server_addr: String,
    pub space_name: String,
    pub device_name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecentSyncItem {
    pub name: String,
    pub size: u64,
    /// "up" = upload, "down" = download, "del_up" = local delete synced to server, "del_down" = remote delete applied locally.
    pub direction: String,
    #[serde(default)]
    pub time: i64,
    #[serde(default)]
    pub rev: i64,
    #[serde(default)]
    pub source: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct RemoteTaskStatus {
    pub id: i64,
    pub job: RemoteJobInput,
    pub enabled: bool,
    pub initialized: bool,
    pub busy: bool,
    pub auto_running: bool,
    pub previewed: bool,
    pub message: String,
    pub summary: String,
    pub server_addr: String,
    pub space_name: String,
    pub updated: i64,
    pub preview: Option<MigrationPreview>,
    pub recent_files: Vec<RecentSyncItem>,
}

#[derive(serde::Deserialize)]
struct BundleFile {
    server_addr: String,
    #[serde(default)]
    server_addrs: Vec<String>,
    space_name: String,
    device_name: String,
    auth_token: String,
    ca_pem: String,
}

struct LoadedBundle {
    server_addr: String,
    server_addrs: Vec<String>,
    space_name: String,
    device_name: String,
    auth_token: String,
    ca_pem: Vec<u8>,
}

fn load_bundle(path: &str) -> Result<LoadedBundle, String> {
    let text = fs::read_to_string(path).map_err(|err| format!("读取注册文件失败（请确认文件未被移动）：{err}"))?;
    let raw: BundleFile = serde_json::from_str(&text).map_err(|err| format!("注册文件格式无效：{err}"))?;
    if raw.server_addr.trim().is_empty() || raw.space_name.trim().is_empty() || raw.auth_token.is_empty() || raw.ca_pem.is_empty() {
        return Err("注册文件缺少服务器地址、Space、令牌或 CA 证书".into());
    }
    Ok(LoadedBundle {
        server_addr: raw.server_addr,
        server_addrs: raw.server_addrs,
        space_name: raw.space_name,
        device_name: raw.device_name,
        auth_token: raw.auth_token,
        ca_pem: raw.ca_pem.into_bytes(),
    })
}

pub fn bundle_info(path: &str) -> Result<BundleInfo, String> {
    let bundle = load_bundle(path)?;
    Ok(BundleInfo {
        path: path.to_string(),
        server_addr: bundle.server_addr,
        space_name: bundle.space_name,
        device_name: bundle.device_name,
    })
}

fn overlaps(a: &str, b: &str) -> bool {
    Path::new(a).starts_with(b) || Path::new(b).starts_with(a)
}

fn summarize(r: &SyncReport) -> String {
    let mut text = format!(
        "上传 {} · 下载 {} · 删除 {} · 冲突 {} · 实际上传 {} · 下载字节 {} · 版本 {}",
        r.uploaded_files, r.downloaded_files, r.deleted_files, r.conflicts, r.bytes_uploaded, r.bytes_downloaded, r.last_server_rev
    );
    if r.reused_bytes > 0 {
        text.push_str(&format!(" · 本地复用省传 {} 字节", r.reused_bytes));
    }
    text
}

const RECENT_FILES_LIMIT: usize = 100;

fn merge_recent_files(existing: &mut Vec<RecentSyncItem>, report: &SyncReport) {
    if report.items.is_empty() {
        return;
    }
    let recorded_at = now();
    let mut incoming: Vec<RecentSyncItem> = report
        .items
        .iter()
        .rev()
        .map(|it| RecentSyncItem {
            name: it.path.clone(), size: it.size, direction: it.direction.clone(),
            time: recorded_at, rev: it.rev, source: it.source.clone(),
        })
        .collect();
    incoming.append(existing);
    incoming.truncate(RECENT_FILES_LIMIT);
    *existing = incoming;
}

struct WorkerHandle {
    stop: Option<watch::Sender<bool>>,
    join: JoinHandle<()>,
    continuous: bool,
}

struct PersistedStatus {
    job: RemoteJobInput,
    enabled: bool,
    initialized: bool,
    message: String,
    summary: String,
    server_addr: String,
    space_name: String,
    recent_files: Vec<RecentSyncItem>,
}

impl PersistedStatus {
    fn from_status(status: &RemoteTaskStatus) -> Self {
        Self {
            job: status.job.clone(), enabled: status.enabled, initialized: status.initialized,
            message: status.message.clone(), summary: status.summary.clone(), server_addr: status.server_addr.clone(),
            space_name: status.space_name.clone(), recent_files: status.recent_files.clone(),
        }
    }

    fn matches(&self, status: &RemoteTaskStatus) -> bool {
        self.enabled == status.enabled && self.initialized == status.initialized && self.message == status.message
            && self.summary == status.summary && self.job == status.job && self.server_addr == status.server_addr
            && self.space_name == status.space_name && self.recent_files == status.recent_files
    }
}

struct Entry {
    status: RemoteTaskStatus,
    persisted: PersistedStatus,
    progress: Option<String>,
    generation: u64,
    handle: Option<WorkerHandle>,
}

impl Entry {
    fn new(status: RemoteTaskStatus) -> Self {
        Self { persisted: PersistedStatus::from_status(&status), status, generation: 0, handle: None, progress: None }
    }

    fn auto_running(&self) -> bool {
        self.handle.as_ref().is_some_and(|h| h.continuous && !h.join.is_finished())
    }

    fn stopping(&self) -> bool {
        self.handle.as_ref().and_then(|handle| handle.stop.as_ref()).is_some_and(|stop| *stop.borrow())
    }
}

enum WorkerEvent {
    Preview { id: i64, gen: u64, result: Result<MigrationPreview, String> },
    Round { id: i64, gen: u64, result: Result<SyncReport, String> },
    Progress { id: i64, gen: u64, progress: SyncProgress },
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS server_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    bundle_path TEXT NOT NULL,
    local_root TEXT NOT NULL,
    auto INTEGER NOT NULL DEFAULT 1,
    poll_ms INTEGER NOT NULL DEFAULT 2000,
    enabled INTEGER NOT NULL DEFAULT 0,
    initialized INTEGER NOT NULL DEFAULT 0,
    message TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    server_addr TEXT NOT NULL DEFAULT '',
    space_name TEXT NOT NULL DEFAULT '',
    updated INTEGER NOT NULL,
    recent_files TEXT NOT NULL DEFAULT '[]',
    download_limit_kbps INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS sync_log(
    id INTEGER PRIMARY KEY, time INTEGER NOT NULL, label TEXT NOT NULL,
    failed INTEGER NOT NULL, message TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS trim_sync_log AFTER INSERT ON sync_log BEGIN
    DELETE FROM sync_log WHERE id <= NEW.id - 200;
END;
"#;

pub struct RemoteTasks {
    data: PathBuf,
    db: Connection,
    items: BTreeMap<i64, Entry>,
    tx: mpsc::Sender<WorkerEvent>,
    rx: mpsc::Receiver<WorkerEvent>,
    last_error: BTreeMap<i64, String>,
    last_progress_at: BTreeMap<i64, (String, Instant)>,
    quitting: bool,
}

impl RemoteTasks {
    pub fn open(data: PathBuf) -> Result<Self, String> {
        fs::create_dir_all(&data).map_err(|err| err.to_string())?;
        let db = Connection::open(data.join("tasks.sqlite3")).map_err(|err| err.to_string())?;
        db.execute_batch(DB_BUSY_TIMEOUT).map_err(|err| err.to_string())?;
        db.execute_batch(SCHEMA).map_err(|err| err.to_string())?;
        let has_recent_col: bool = db
            .query_row("SELECT COUNT(*) FROM pragma_table_info('server_tasks') WHERE name='recent_files'", [], |row| row.get::<_, i64>(0))
            .map_err(|err| err.to_string())?
            > 0;
        if !has_recent_col {
            db.execute("ALTER TABLE server_tasks ADD COLUMN recent_files TEXT NOT NULL DEFAULT '[]'", [])
                .map_err(|err| err.to_string())?;
        }
        let has_dl_limit_col: bool = db
            .query_row("SELECT COUNT(*) FROM pragma_table_info('server_tasks') WHERE name='download_limit_kbps'", [], |row| row.get::<_, i64>(0))
            .map_err(|err| err.to_string())?
            > 0;
        if !has_dl_limit_col {
            db.execute("ALTER TABLE server_tasks ADD COLUMN download_limit_kbps INTEGER NOT NULL DEFAULT 0", [])
                .map_err(|err| err.to_string())?;
        }
        let (tx, rx) = mpsc::channel();
        let mut mgr = Self {
            data,
            db,
            items: BTreeMap::new(),
            tx,
            rx,
            last_error: BTreeMap::new(),
            last_progress_at: BTreeMap::new(),
            quitting: false,
        };
        mgr.load_rows()?;
        let enabled_ids: Vec<i64> = mgr.items.values().filter(|e| e.status.enabled).map(|e| e.status.id).collect();
        for id in enabled_ids {
            if let Err(err) = mgr.spawn_worker(id, true) {
                mgr.fail_start(id, err);
            }
        }
        Ok(mgr)
    }

    fn load_rows(&mut self) -> Result<(), String> {
        let mut stmt = self.db.prepare("SELECT * FROM server_tasks ORDER BY id").map_err(|err| err.to_string())?;
        let rows = stmt.query_map([], |row| {
            Ok(RemoteTaskStatus {
                id: row.get("id")?,
                job: RemoteJobInput {
                    name: row.get("name")?,
                    bundle_path: row.get("bundle_path")?,
                    local_root: row.get("local_root")?,
                    auto: row.get::<_, i64>("auto")? != 0,
                    poll_ms: row.get::<_, i64>("poll_ms")? as u64,
                    download_limit_kbps: row.get::<_, i64>("download_limit_kbps")? as u64,
                },
                enabled: row.get::<_, i64>("enabled")? != 0,
                initialized: row.get::<_, i64>("initialized")? != 0,
                busy: false,
                auto_running: false,
                previewed: false,
                message: row.get("message")?,
                summary: row.get("summary")?,
                server_addr: row.get("server_addr")?,
                space_name: row.get("space_name")?,
                updated: row.get("updated")?,
                preview: None,
                recent_files: serde_json::from_str::<Vec<RecentSyncItem>>(&row.get::<_, String>("recent_files")?).unwrap_or_default(),
            })
        }).map_err(|err| err.to_string())?;
        for row in rows {
            let status = row.map_err(|err| err.to_string())?;
            self.items.insert(status.id, Entry::new(status));
        }
        Ok(())
    }

    /// Records a failed start WITHOUT clearing the enabled flag. A task that
    /// could not start (e.g. the server was unreachable at that moment) must
    /// still be picked up on the next start; clearing `enabled` here would
    /// permanently stop the automatic sync and the task would never run again.
    fn fail_start(&mut self, id: i64, err: String) {
        if let Some(entry) = self.items.get_mut(&id) {
            entry.status.busy = false;
            entry.status.message = err;
        }
        let _ = self.persist_row(id);
    }

    fn persist_row(&mut self, id: i64) -> Result<(), String> {
        let entry = self.items.get_mut(&id).ok_or("未找到双向任务")?;
        let status = &mut entry.status;
        let updated = now();
        let recent_json = serde_json::to_string(&status.recent_files).map_err(|err| err.to_string())?;
        self.db.execute(
            "UPDATE server_tasks SET name=?2,bundle_path=?3,local_root=?4,auto=?5,poll_ms=?6,enabled=?7,initialized=?8,message=?9,summary=?10,server_addr=?11,space_name=?12,updated=?13,recent_files=?14,download_limit_kbps=?15 WHERE id=?1",
            params![status.id, status.job.name, status.job.bundle_path, status.job.local_root, status.job.auto,
                status.job.poll_ms as i64, status.enabled, status.initialized, status.message, status.summary,
                status.server_addr, status.space_name, updated, recent_json, status.job.download_limit_kbps as i64],
        ).map_err(|err| err.to_string())?;
        status.updated = updated;
        entry.persisted = PersistedStatus::from_status(status);
        Ok(())
    }

    fn insert_log(&self, name: &str, result: &Result<SyncReport, String>, summary: &str) {
        let (failed, message) = match result {
            Ok(report) if !report.messages.is_empty() => (false, format!("{summary}\n{}", report.messages.join("\n"))),
            Ok(_) => (false, summary.to_string()),
            Err(err) => (true, err.clone()),
        };
        let label = format!("双向同步 · {name}");
        let msg = &message[..message.floor_char_boundary(1024)];
        let _ = result;
        let _ = self.db.execute(
            "INSERT INTO sync_log(time,label,failed,message) VALUES(?1,?2,?3,?4)",
            params![now(), label, failed, msg],
        );
    }

    fn engine_config(&self, id: i64, long_poll_ms: u64) -> Result<ClientEngineConfig, String> {
        let entry = self.items.get(&id).ok_or("未找到双向任务")?;
        let bundle = load_bundle(&entry.status.job.bundle_path)?;
        Ok(ClientEngineConfig {
            data_dir: self.data.join("server_tasks").join(id.to_string()),
            local_root: PathBuf::from(&entry.status.job.local_root),
            server_addr: bundle.server_addr,
            server_addrs: bundle.server_addrs,
            bundle_path: Some(PathBuf::from(&entry.status.job.bundle_path)),
            server_ca_pem: bundle.ca_pem,
            auth_token: bundle.auth_token,
            space_name: bundle.space_name,
            device_name: if bundle.device_name.is_empty() { entry.status.job.name.clone() } else { bundle.device_name },
            poll_interval_ms: entry.status.job.poll_ms,
            transfer_streams: 4,
            download_limit_kbps: entry.status.job.download_limit_kbps,
            long_poll_ms,
        })
    }

    fn runtime_for_worker(id: i64) -> Result<tokio::runtime::Runtime, String> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name(format!("hs-task-{id}-{}", process_id()))
            .enable_all()
            .build()
            .map_err(|err| err.to_string())
    }

    fn spawn_worker(&mut self, id: i64, continuous: bool) -> Result<(), String> {
        if self.quitting {
            return Err("应用正在退出".into());
        }
        let cfg = self.engine_config(id, if continuous { self.items[&id].status.job.poll_ms } else { 0 })?;
        let entry = self.items.get_mut(&id).ok_or("未找到双向任务")?;
        if entry.handle.as_ref().is_some_and(|h| !h.join.is_finished()) {
            return Err("任务后台进程仍在运行，请稍候".into());
        }
        entry.generation += 1;
        let gen = entry.generation;
        let (stop_tx, stop_rx) = watch::channel(false);
        let sender = self.tx.clone();
        let join = std::thread::spawn(move || {
            let Ok(rt) = Self::runtime_for_worker(id) else { return };
            rt.block_on(async move {
                let mut engine = match ClientEngine::new(cfg) {
                    Ok(mut e) => {
                        let progress_sender = sender.clone();
                        e.set_progress_callback(Some(Arc::new(move |progress| {
                            let _ = progress_sender.send(WorkerEvent::Progress { id, gen, progress });
                        })));
                        e
                    }
                    Err(err) => {
                        let _ = sender.send(WorkerEvent::Round { id, gen, result: Err(err) });
                        return;
                    }
                };
                if continuous {
                    let _ = engine.run_loop_with(stop_rx, |res| {
                        let _ = sender.send(WorkerEvent::Round { id, gen, result: res.clone() });
                    }).await;
                } else {
                    let result = engine.sync_once().await;
                    let _ = sender.send(WorkerEvent::Round { id, gen, result });
                }
            });
        });
        entry.handle = Some(WorkerHandle { stop: if continuous { Some(stop_tx) } else { drop(stop_tx); None }, join, continuous });
        entry.status.busy = true;
        Ok(())
    }

    fn spawn_preview(&mut self, id: i64) -> Result<(), String> {
        let cfg = self.engine_config(id, 0)?;
        let entry = self.items.get_mut(&id).ok_or("未找到双向任务")?;
        if entry.handle.as_ref().is_some_and(|h| !h.join.is_finished()) {
            return Err("任务正在运行，请先暂停".into());
        }
        entry.generation += 1;
        let gen = entry.generation;
        let sender = self.tx.clone();
        let join = std::thread::spawn(move || {
            let Ok(rt) = Self::runtime_for_worker(id) else { return };
            rt.block_on(async move {
                let result = match ClientEngine::new(cfg) {
                    Ok(engine) => engine.preview_migration().await,
                    Err(err) => Err(err),
                };
                let _ = sender.send(WorkerEvent::Preview { id, gen, result });
            });
        });
        entry.handle = Some(WorkerHandle { stop: None, join, continuous: false });
        entry.status.busy = true;
        entry.status.previewed = false;
        entry.status.preview = None;
        entry.status.message = "只读预览对齐差异中，不修改两端文件…".into();
        Ok(())
    }

    pub fn drain(&mut self) -> Result<(), String> {
        let mut events = Vec::new();
        while let Ok(ev) = self.rx.try_recv() {
            events.push(ev);
        }
        let mut persist_ids = BTreeSet::new();
        let mut force = BTreeSet::new();
        for event in events {
            match event {
                WorkerEvent::Preview { id, gen, result } => {
                    if let Some(entry) = self.items.get_mut(&id) {
                        if entry.generation != gen {
                            continue;
                        }
                        entry.status.busy = false;
                        match result {
                            Ok(preview) => {
                                entry.status.previewed = true;
                                entry.status.message = format!(
                                    "预览完成：待上传 {} · 待下载 {} · 冲突保留两份 {} · 已一致 {}",
                                    preview.upload_files, preview.download_files, preview.conflict_files, preview.unchanged_files
                                );
                                entry.status.preview = Some(preview);
                            }
                            Err(err) => {
                                entry.status.previewed = false;
                                entry.status.message = format!("预览失败：{err}");
                            }
                        }
                        force.insert(id);
                        persist_ids.insert(id);
                    }
                }
                WorkerEvent::Round { id, gen, result } => {
                    let mut log_payload: Option<(String, Result<SyncReport, String>, String)> = None;
                    let mut log_error: Option<String> = None;
                    if let Some(entry) = self.items.get_mut(&id) {
                        if entry.generation != gen {
                            continue;
                        }
                        entry.progress = None;
                        match result {
                            Ok(report) => {
                                let non_idle = report.uploaded_files + report.downloaded_files + report.deleted_files + report.conflicts > 0
                                    || report.bytes_uploaded > 0 || report.bytes_downloaded > 0;
                                entry.status.initialized = true;
                                if non_idle || entry.status.summary.is_empty() {
                                    entry.status.summary = summarize(&report);
                                }
                                merge_recent_files(&mut entry.status.recent_files, &report);
                                self.last_error.remove(&id);
                                entry.status.message = if entry.auto_running() { "自动同步中 · 长轮询实时推送".into() } else { "同步完成".into() };
                                entry.status.previewed = false;
                                entry.status.preview = None;
                                if non_idle {
                                    force.insert(id);
                                    log_payload = Some((entry.status.job.name.clone(), Ok(report), entry.status.summary.clone()));
                                }
                            }
                            Err(err) => {
                                let should_log = self.last_error.get(&id) != Some(&err);
                                entry.status.message = if entry.auto_running() { format!("连接/同步重试中：{err}") } else { format!("同步失败：{err}") };
                                if should_log {
                                    self.last_error.insert(id, err.clone());
                                    log_error = Some(err);
                                }
                            }
                        }
                        if entry.stopping() {
                            entry.status.message = "正在停止…".into();
                        }
                        persist_ids.insert(id);
                    }
                    if let Some((name, result, summary)) = log_payload {
                        self.insert_log(&name, &result, &summary);
                    }
                    if let Some(err) = log_error {
                        self.insert_log(&self.items[&id].status.job.name, &Err(err.clone()), &err);
                    }
                }
                WorkerEvent::Progress { id, gen, progress } => {
                    if let Some(entry) = self.items.get_mut(&id) {
                        if entry.generation != gen || entry.stopping() {
                            continue;
                        }
                        let now_instant = Instant::now();
                        let allowed = match self.last_progress_at.get(&id) {
                            Some((prev_stage, at)) => prev_stage != &progress.stage || now_instant.duration_since(*at) >= Duration::from_millis(300),
                            None => true,
                        };
                        if allowed {
                            entry.progress = Some(progress.message());
                            self.last_progress_at.insert(id, (progress.stage, now_instant));
                        }
                    }
                }
            }
        }
        self.reap_finished(&mut persist_ids);
        for id in persist_ids {
            let entry = &self.items[&id];
            if force.contains(&id) || !entry.persisted.matches(&entry.status) {
                self.persist_row(id)?;
            }
        }
        Ok(())
    }

    fn reap_finished(&mut self, persist_ids: &mut BTreeSet<i64>) {
        let finished: Vec<i64> = self.items.iter()
            .filter(|(_, e)| e.handle.as_ref().is_some_and(|h| h.join.is_finished()))
            .map(|(id, _)| *id)
            .collect();
        for id in finished {
            let entry = self.items.get_mut(&id).unwrap();
            let was_enabled = entry.status.enabled;
            let stopping_msg = entry.status.message == "正在停止…";
            if let Some(handle) = entry.handle.take() {
                let _ = handle.join.join();
            }
            entry.status.busy = false;
            if was_enabled || stopping_msg {
                entry.status.enabled = false;
                entry.status.message = "已暂停".into();
            }
            entry.progress = None;
            persist_ids.insert(id);
        }
    }

    pub fn list(&mut self) -> Result<Vec<RemoteTaskStatus>, String> {
        self.drain()?;
        Ok(self.items.values().map(|e| {
            let mut s = e.status.clone();
            if let Some(message) = &e.progress {
                s.message.clone_from(message);
            }
            s.auto_running = e.auto_running();
            if s.auto_running {
                s.busy = true;
            }
            s
        }).collect())
    }

    pub fn save(
        &mut self,
        id: Option<i64>,
        mut input: RemoteJobInput,
    ) -> Result<i64, String> {
        self.drain()?;
        if self.quitting {
            return Err("应用正在退出".into());
        }
        if input.name.trim().is_empty() || input.name.trim().len() > 64 {
            return Err("请输入 1–64 字符的任务名".into());
        }
        input.name = input.name.trim().to_string();
        if !(100..=15_000).contains(&input.poll_ms) {
            return Err("长轮询挂起上限须为 100–15000 毫秒".into());
        }
        if input.download_limit_kbps > 100_000 {
            return Err("下载限速不能超过 100 Mbps（0 表示不限速）".into());
        }
        let info = bundle_info(&input.bundle_path)?;
        let local = Path::new(&input.local_root);
        if !local.is_dir() {
            return Err("本机目录不存在，请选择已存在目录".into());
        }
        let canonical = local.canonicalize().map_err(|err| err.to_string())?;
        if canonical.parent().is_none() {
            return Err("不能以文件系统根目录作为本机目录".into());
        }
        input.local_root = canonical.to_string_lossy().into_owned();

        for (other_id, entry) in &self.items {
            if Some(*other_id) != id && overlaps(&input.local_root, &entry.status.job.local_root) {
                return Err(format!("本机目录与双向任务「{}」重叠", entry.status.job.name));
            }
        }

        if let Some(edit_id) = id {
            let entry = self.items.get(&edit_id).ok_or("未找到双向任务")?;
            if entry.status.busy || entry.handle.is_some() {
                return Err("任务正在运行，请先暂停并等待停止后修改".into());
            }
            if let Some(entry) = self.items.get_mut(&edit_id) {
                if entry.status.job.local_root != input.local_root {
                    entry.status.initialized = false;
                }
                entry.status.server_addr = info.server_addr;
                entry.status.space_name = info.space_name;
                entry.status.job = input;
                entry.status.previewed = false;
                entry.status.preview = None;
                entry.status.message = "配置已更新，请重新预览对齐差异".into();
            }
            self.persist_row(edit_id)?;
            return Ok(edit_id);
        }

        self.db.execute(
            "INSERT INTO server_tasks(name,bundle_path,local_root,auto,poll_ms,enabled,initialized,message,server_addr,space_name,updated,download_limit_kbps)
             VALUES(?1,?2,?3,?4,?5,0,0,'已保存，请只读预览对齐差异后确认同步',?6,?7,?8,?9)",
            params![input.name, input.bundle_path, input.local_root, input.auto, input.poll_ms as i64, info.server_addr, info.space_name, now(), input.download_limit_kbps as i64],
        ).map_err(|err| err.to_string())?;
        let new_id = self.db.last_insert_rowid();
        let status = RemoteTaskStatus {
            id: new_id, job: input, enabled: false, initialized: false, busy: false, auto_running: false,
            previewed: false, message: "已保存，请只读预览对齐差异后确认同步".into(), summary: String::new(),
            server_addr: info.server_addr, space_name: info.space_name,
            updated: now(), preview: None, recent_files: Vec::new(),
        };
        self.items.insert(new_id, Entry::new(status));
        Ok(new_id)
    }

    pub fn action(&mut self, id: i64, action: &str) -> Result<(), String> {
        self.drain()?;
        if self.quitting {
            return Err("应用正在退出".into());
        }
        let entry = self.items.get(&id).ok_or("未找到双向任务")?;
        match action {
            "preview" => {
                if entry.status.busy || entry.handle.is_some() {
                    return Err("任务正在运行，请先暂停".into());
                }
                self.spawn_preview(id)?;
                self.persist_row(id)?;
            }
            "cancel_preview" => {
                if entry.status.busy {
                    return Err("任务正在运行".into());
                }
                if let Some(e) = self.items.get_mut(&id) {
                    e.status.previewed = false;
                    e.status.preview = None;
                    e.status.message = "已取消预览".into();
                }
                self.persist_row(id)?;
            }
            "confirm" => {
                if !entry.status.previewed || entry.status.preview.is_none() {
                    return Err("请先完成只读预览".into());
                }
                if entry.status.busy || entry.handle.is_some() {
                    return Err("任务正在运行".into());
                }
                let auto = entry.status.job.auto;
                if let Some(e) = self.items.get_mut(&id) {
                    e.status.preview = None;
                    e.status.previewed = false;
                    e.status.enabled = auto;
                    e.status.message = if auto { "已确认，启动自动同步…".into() } else { "已确认，开始手动同步…".into() };
                }
                self.persist_row(id)?;
                self.spawn_worker(id, auto)?;
            }
            "start" => {
                if !entry.status.initialized {
                    return Err("首次同步需先预览并确认".into());
                }
                if entry.status.busy || entry.handle.is_some() {
                    return Err("任务已在运行".into());
                }
                if let Some(e) = self.items.get_mut(&id) {
                    e.status.job.auto = true;
                    e.status.enabled = true;
                    e.status.message = "正在启动自动同步…".into();
                }
                self.persist_row(id)?;
                self.spawn_worker(id, true)?;
            }
            "once" => {
                if !entry.status.initialized {
                    return Err("首次同步需先预览并确认".into());
                }
                if entry.status.busy || entry.handle.is_some() {
                    return Err("任务正在运行".into());
                }
                self.spawn_worker(id, false)?;
            }
            "pause" => {
                if let Some(handle) = self.items.get_mut(&id).and_then(|e| e.handle.as_ref()) {
                    if let Some(stop) = &handle.stop {
                        let _ = stop.send(true);
                    }
                }
                if let Some(e) = self.items.get_mut(&id) {
                    e.status.enabled = false;
                    e.progress = None;
                    e.status.message = if e.status.busy { "正在停止…".into() } else { "已暂停".into() };
                }
                self.persist_row(id)?;
            }
            "remove" => {
                if entry.status.busy || entry.handle.is_some() {
                    return Err("请先暂停任务并等待停止后再移除".into());
                }
                self.db.execute("DELETE FROM server_tasks WHERE id=?1", params![id]).map_err(|err| err.to_string())?;
                self.items.remove(&id);
                self.last_error.remove(&id);
                let cache_dir = self.data.join("server_tasks").join(id.to_string());
                remove_safe_cache_dir(&self.data, &cache_dir);
            }
            _ => return Err("未知操作".into()),
        }
        Ok(())
    }

    pub fn all(&mut self, action: &str) {
        let ids: Vec<i64> = self.items.keys().copied().collect();
        for id in ids {
            let Some(entry) = self.items.get(&id) else { continue };
            let enabled = entry.status.enabled;
            let running = entry.handle.is_some();
            let initialized = entry.status.initialized;
            let auto = entry.status.job.auto;
            let next = match action {
                "pause" if enabled || running => Some("pause"),
                "now" if initialized && !running => Some(if auto { "start" } else { "once" }),
                _ => None,
            };
            if let Some(next) = next {
                if let Err(err) = self.action(id, next) {
                    eprintln!("托盘批量操作失败（任务 #{id}）：{err}");
                }
            }
        }
    }

    pub fn stop_all(&mut self) -> Vec<JoinHandle<()>> {
        self.quitting = true;
        let mut handles = Vec::new();
        for entry in self.items.values_mut() {
            if let Some(handle) = entry.handle.take() {
                if let Some(stop) = handle.stop {
                    let _ = stop.send(true);
                }
                entry.generation += 1;
                entry.status.busy = true;
                entry.progress = Some("正在停止…".into());
                handles.push(handle.join);
            }
        }
        handles
    }

    pub fn finish_stop(&mut self) {
        let mut paused = Vec::new();
        for entry in self.items.values_mut() {
            entry.status.busy = false;
            entry.progress = None;
            if !entry.status.enabled && entry.status.message == "正在停止…" {
                entry.status.message = "已暂停".into();
                paused.push(entry.status.id);
            }
        }
        for id in paused {
            let _ = self.persist_row(id);
        }
    }

    #[cfg(test)]
    pub fn shutdown(&mut self) {
        for handle in self.stop_all() {
            let _ = handle.join();
        }
        self.finish_stop();
    }
}

fn remove_safe_cache_dir(data_root: &Path, target: &Path) {
    let expected_parent = data_root.join("server_tasks");
    if target.parent() != Some(expected_parent.as_path()) || !target.exists() || target.is_symlink() {
        return;
    }
    if fs::symlink_metadata(target).is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink()) {
        let _ = fs::remove_dir_all(target);
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use hoping_sync_core::rules::FilterRules;
    use hoping_sync_server::engine::{serve_tcp, ServerRuntime};
    use hoping_sync_server::{init_data_dir, inspect_root, open_store};
    use std::sync::Arc;
    use tokio::sync::watch as tokio_watch;

    struct TestServerHandle {
        addr: String,
        ca_pem: String,
        token: String,
        root: PathBuf,
        runtime: Arc<ServerRuntime>,
        stop: tokio_watch::Sender<bool>,
        join: Option<JoinHandle<()>>,
    }

    impl Drop for TestServerHandle {
        fn drop(&mut self) {
            let _ = self.stop.send(true);
            if let Some(join) = self.join.take() {
                let _ = join.join();
            }
        }
    }

    fn start_server(base: &Path) -> TestServerHandle {
        let data = base.join("server-data");
        let root = base.join("server-root");
        fs::create_dir_all(&root).unwrap();
        init_data_dir(&data, Some("127.0.0.1:0")).unwrap();
        let (_, mut store) = open_store(&data).unwrap();
        let (canonical, dev, ino) = inspect_root(&root).unwrap();
        let filters = serde_json::to_string(&FilterRules::default()).unwrap();
        store.create_space("docs", &canonical.to_string_lossy(), dev, ino, &filters, true).unwrap();
        drop(store);

        let runtime = ServerRuntime::open(&data).unwrap();
        let token = runtime.issue_token("docs", "gui-test").unwrap();
        let (addr_tx, addr_rx) = mpsc::channel();
        let (stop, rx) = tokio_watch::channel(false);
        let rt_runtime = runtime.clone();
        let join = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                serve_tcp(rt_runtime, listener, rx).await.unwrap();
            });
        });
        let addr = addr_rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap().to_string();
        let ca_pem = fs::read_to_string(data.join("ca.pem")).unwrap();
        TestServerHandle { addr, ca_pem, token, root: canonical, runtime, stop, join: Some(join) }
    }

    impl TestServerHandle {
        fn write_bundle(&self, dir: &Path) -> String {
            let bundle = serde_json::json!({
                "server_addr": self.addr,
                "space_name": "docs",
                "device_name": "gui-test",
                "auth_token": self.token,
                "ca_pem": self.ca_pem,
            });
            let path = dir.join("bundle.json");
            fs::write(&path, serde_json::to_string_pretty(&bundle).unwrap()).unwrap();
            path.to_string_lossy().into_owned()
        }
    }

    fn input(name: &str, bundle: &str, local: &Path) -> RemoteJobInput {
        RemoteJobInput { name: name.into(), bundle_path: bundle.into(), local_root: local.to_string_lossy().into_owned(), auto: true, poll_ms: 300, download_limit_kbps: 0 }
    }

    fn wait_until(label: &str, mut condition: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !condition() {
            assert!(std::time::Instant::now() < deadline, "条件在 15 秒内未满足：{label}");
            std::thread::sleep(std::time::Duration::from_millis(60));
        }
    }

    #[test]
    fn token_is_never_persisted_in_sqlite_or_exposed_in_status() {
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("app-data");
        let mut mgr = RemoteTasks::open(data.clone()).unwrap();
        let bundle_dir = temp.path().join("bundle-dir");
        fs::create_dir_all(&bundle_dir).unwrap();
        let secret = "hs1_this_is_a_secret_token_never_stored";
        let bundle_path = bundle_dir.join("b.json");
        fs::write(&bundle_path, serde_json::json!({
            "server_addr": "127.0.0.1:19999",
            "space_name": "docs",
            "device_name": "pc",
            "auth_token": secret,
            "ca_pem": "fake-pem"
        }).to_string()).unwrap();
        let local = temp.path().join("local");
        fs::create_dir(&local).unwrap();
        mgr.save(None, input("服务器文档", &bundle_path.to_string_lossy(), &local)).unwrap();
        let raw: String = mgr.db.query_row("SELECT group_concat(name || bundle_path || local_root || message, '|') FROM server_tasks", [], |r| r.get(0)).unwrap();
        assert!(!raw.contains(secret));
        let statuses = serde_json::to_string(&mgr.list().unwrap()).unwrap();
        assert!(!statuses.contains(secret));
        mgr.shutdown();
    }

    #[test]
    fn desktop_save_preview_confirm_and_remove_against_real_server() {
        let temp = tempfile::tempdir().unwrap();
        let server = start_server(temp.path());
        fs::write(server.root.join("server-seed.txt"), b"from-server").unwrap();
        wait_until("server-seed ingested", || {
            server.runtime.store().entries_for_space(1, false).unwrap().iter().any(|e| e.path == "server-seed.txt")
        });
        let bundle = server.write_bundle(temp.path());

        let data = temp.path().join("app-data");
        let mut mgr = RemoteTasks::open(data.clone()).unwrap();

        let local_a = temp.path().join("local-a");
        fs::create_dir(&local_a).unwrap();
        fs::write(local_a.join("from-local.txt"), b"from-local").unwrap();
        let id = mgr.save(None, input("高速文档", &bundle, &local_a)).unwrap();
        mgr.action(id, "preview").unwrap();
        wait_until("previewed", || mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.previewed));
        let preview = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap().preview.unwrap();
        assert_eq!((preview.upload_files, preview.download_files), (1, 1), "{preview:?}");
        assert!(!local_a.join("server-seed.txt").exists(), "preview must not download files");
        assert!(!server.root.join("from-local.txt").exists(), "preview must not upload files");

        mgr.action(id, "confirm").unwrap();
        wait_until("first sync files present", || local_a.join("server-seed.txt").is_file() && server.root.join("from-local.txt").is_file());
        let st = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
        assert!(st.initialized && st.auto_running);
        mgr.all("pause");
        wait_until("paused idle", || !mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.busy));
        mgr.all("now");
        wait_until("auto running after tray now", || mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.auto_running));
        mgr.action(id, "pause").unwrap();
        wait_until("paused idle 2", || !mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.busy));
        mgr.action(id, "remove").unwrap();
        assert!(mgr.list().unwrap().is_empty());

        mgr.shutdown();
        drop(mgr);
        drop(server);
    }

    #[test]
    fn merge_recent_files_keeps_limit_and_skips_idle_rounds() {
        let legacy: Vec<RecentSyncItem> = serde_json::from_str(r#"[{"name":"old.txt","size":10,"direction":"up"}]"#).unwrap();
        assert_eq!(legacy[0].time, 0);
        assert_eq!(legacy[0].rev, 0);
        assert_eq!(legacy[0].source, "");

        let mut existing = vec![RecentSyncItem { name: "旧文件.txt".into(), size: 10, direction: "up".into(), time: 1, rev: 1, source: "本机".into() }];
        merge_recent_files(&mut existing, &SyncReport::default());
        assert_eq!(existing.len(), 1);

        let report = SyncReport {
            items: vec![
                hoping_sync_client_engine::SyncFileItem { path: "sub/a.bin".into(), size: 100, direction: "up".into(), rev: 11, source: "pc".into() },
                hoping_sync_client_engine::SyncFileItem { path: "b/c.bin".into(), size: 200, direction: "down".into(), rev: 12, source: "其他设备".into() },
                hoping_sync_client_engine::SyncFileItem { path: "d.txt".into(), size: 300, direction: "up".into(), rev: 13, source: "pc".into() },
            ],
            ..SyncReport::default()
        };
        merge_recent_files(&mut existing, &report);
        assert_eq!(existing.len(), 4);
        assert_eq!(existing[0].name, "d.txt");
        assert_eq!(existing[0].rev, 13);
        assert_eq!(existing[0].source, "pc");
        assert!(existing[0].time > 0);
        assert_eq!(existing[3].name, "旧文件.txt");

        for i in 0..(RECENT_FILES_LIMIT + 2) {
            merge_recent_files(&mut existing, &SyncReport {
                items: vec![hoping_sync_client_engine::SyncFileItem { path: format!("f{i}.dat"), size: i as u64, direction: "down".into(), rev: i as i64, source: "服务端".into() }],
                ..SyncReport::default()
            });
        }
        assert_eq!(existing.len(), RECENT_FILES_LIMIT);
        assert_eq!(existing[0].name, format!("f{}.dat", RECENT_FILES_LIMIT + 1));
        assert_eq!(existing[RECENT_FILES_LIMIT - 1].name, "f2.dat");
    }

    #[test]
    fn auto_enabled_and_paused_states_restore_across_restart() {
        let temp = tempfile::tempdir().unwrap();
        let server = start_server(temp.path());
        let bundle = server.write_bundle(temp.path());
        let local = temp.path().join("local-restore");
        fs::create_dir_all(&local).unwrap();
        let data = temp.path().join("app-data-restore");
        let id;

        {
            let mut mgr = RemoteTasks::open(data.clone()).unwrap();
            id = mgr.save(None, input("自动恢复", &bundle, &local)).unwrap();
            mgr.action(id, "preview").unwrap();
            wait_until("restore previewed", || mgr.list().unwrap().iter().any(|s| s.id == id && s.previewed));
            mgr.action(id, "confirm").unwrap();
            wait_until("auto running before quit", || {
                mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.initialized && s.auto_running)
            });
            mgr.shutdown();
            let enabled: i64 = mgr.db.query_row("SELECT enabled FROM server_tasks WHERE id=?1", [id], |r| r.get(0)).unwrap();
            assert_eq!(enabled, 1, "app shutdown must not persist enabled=false for auto tasks");
        }

        {
            let mut mgr = RemoteTasks::open(data.clone()).unwrap();
            let st = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
            assert!(st.enabled && st.auto_running, "auto-enabled task must resume after app restart: {st:?}");
            mgr.action(id, "pause").unwrap();
            wait_until("paused by user before quit", || {
                mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| !s.enabled && !s.auto_running && !s.busy)
            });
            mgr.shutdown();
        }

        {
            let mut mgr = RemoteTasks::open(data.clone()).unwrap();
            let st = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
            assert!(!st.enabled && !st.auto_running, "user-paused task must stay paused after restart: {st:?}");
            mgr.shutdown();
        }
        drop(server);
    }

    #[test]
    fn recent_sync_files_are_reported_and_persisted_across_restart() {
        let temp = tempfile::tempdir().unwrap();
        let server = start_server(temp.path());
        let data = temp.path().join("app-data-recent");
        let local = temp.path().join("local-recent");
        fs::create_dir_all(&local).unwrap();
        let bundle = server.write_bundle(temp.path());

        {
            let mut mgr = RemoteTasks::open(data.clone()).unwrap();
            let id = mgr.save(None, input("最近记录测试", &bundle, &local)).unwrap();
            mgr.action(id, "preview").unwrap();
            wait_until("recent previewed", || mgr.list().unwrap().iter().any(|s| s.id == id && s.previewed));
            mgr.action(id, "confirm").unwrap();

            fs::write(server.root.join("下载文件.txt"), b"hello download").unwrap();
            fs::create_dir_all(local.join("子目录")).unwrap();
            fs::write(local.join("子目录/上传文件.bin"), b"hello upload").unwrap();

            wait_until("up and down in recent", || {
                let list = mgr.list().unwrap();
                list.iter().any(|s| s.id == id && s.recent_files.iter().any(|f| f.name == "下载文件.txt") && s.recent_files.iter().any(|f| f.name == "子目录/上传文件.bin"))
            });
            let item = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
            let down = item.recent_files.iter().find(|f| f.name == "下载文件.txt").unwrap();
            assert_eq!(down.direction, "down");
            assert_eq!(down.size, 14);
            assert!(down.rev > 0 && down.time > 0 && !down.source.is_empty());
            let up = item.recent_files.iter().find(|f| f.name == "子目录/上传文件.bin").unwrap();
            assert_eq!(up.direction, "up");
            assert_eq!(up.size, 12);
            assert!(up.rev > 0 && up.source == "gui-test");

            fs::remove_file(local.join("子目录/上传文件.bin")).unwrap();
            let mut got_del_up = false;
            for _ in 0..250 {
                let ok = mgr.list().unwrap().into_iter().find(|s| s.id == id)
                    .is_some_and(|s| s.recent_files.first().is_some_and(|f| f.name == "子目录/上传文件.bin" && f.direction == "del_up"));
                if ok { got_del_up = true; break; }
                std::thread::sleep(std::time::Duration::from_millis(60));
            }
            assert!(got_del_up, "del_up timeout: {:#?} server={:?}", mgr.list().unwrap(), server.runtime.store().entries_for_space(1, true));

            let peer_local = temp.path().join("peer-local");
            let peer_data = temp.path().join("peer-data");
            fs::create_dir_all(&peer_local).unwrap();
            let peer_cfg = ClientEngineConfig {
                data_dir: peer_data,
                local_root: peer_local.clone(),
                server_addr: server.addr.clone(),
                server_addrs: Vec::new(),
                bundle_path: None,
                server_ca_pem: server.ca_pem.clone().into_bytes(),
                auth_token: server.runtime.issue_token("docs", "peer-device").unwrap(),
                space_name: "docs".into(),
                device_name: "peer-device".into(),
                poll_interval_ms: 1000,
                long_poll_ms: 0,
                transfer_streams: 2,
                download_limit_kbps: 0,
            };
            let peer_rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            let mut peer = ClientEngine::new(peer_cfg).unwrap();
            peer_rt.block_on(peer.sync_once()).unwrap();
            fs::remove_file(peer_local.join("下载文件.txt")).unwrap();
            let peer_del = peer_rt.block_on(peer.sync_once()).unwrap();
            assert_eq!(peer_del.deleted_files, 1, "{peer_del:?}");

            wait_until("del_down at first", || {
                mgr.list().unwrap().into_iter().find(|s| s.id == id)
                    .is_some_and(|s| s.recent_files.first().is_some_and(|f| f.name == "下载文件.txt" && f.direction == "del_down"))
            });
            let logs: Vec<String> = {
                let mut stmt = mgr.db.prepare("SELECT message FROM sync_log ORDER BY id").unwrap();
                stmt.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
            };
            {
                let item = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
                let del_down = item.recent_files.iter().find(|f| f.name == "下载文件.txt" && f.direction == "del_down").unwrap();
                assert_eq!(del_down.source, "peer-device", "{del_down:?}");
                assert!(del_down.rev > 0 && del_down.time > 0);
            }
            assert!(logs.iter().any(|m| m.contains("本机删除已同步：子目录/上传文件.bin")), "{logs:?}");
            assert!(logs.iter().any(|m| m.contains("远端删除已在本机生效：下载文件.txt")), "{logs:?}");
            assert!(!local.join("下载文件.txt").exists());
            assert!(fs::read_dir(local.join(".hoping-sync-trash")).unwrap().count() >= 1);
            mgr.shutdown();
        }

        let mut mgr2 = RemoteTasks::open(data.clone()).unwrap();
        let canon_local = fs::canonicalize(&local).unwrap().to_string_lossy().into_owned();
        let restored = mgr2.list().unwrap().into_iter().find(|s| s.job.local_root == canon_local).unwrap();
        assert!(restored.recent_files.iter().any(|f| f.name == "下载文件.txt" && f.direction == "del_down"));
        mgr2.shutdown();
        drop(server);
    }
}


#[cfg(test)]
mod startup_recovery_tests {
    use super::*;

    fn test_manager(dir: &Path) -> RemoteTasks {
        let mut manager = RemoteTasks::open(dir.to_path_buf()).unwrap();
        manager.db.execute(
            "INSERT INTO server_tasks(id,name,bundle_path,local_root,initialized,message,summary,updated)
             VALUES(1,'idle','bundle.json','local',1,'同步完成','上一轮',100)", [],
        ).unwrap();
        manager.load_rows().unwrap();
        manager
    }

    #[test]
    fn idle_round_does_not_persist_or_touch_updated() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = test_manager(dir.path());
        let before = manager.db.total_changes();
        let idle = || WorkerEvent::Round { id: 1, gen: 0, result: Ok(SyncReport::default()) };
        for _ in 0..10 {
            manager.tx.send(WorkerEvent::Progress { id: 1, gen: 0, progress: SyncProgress {
                stage: "扫描".into(), detail: String::new(), done_items: 0, total_items: 1, done_bytes: 0, total_bytes: 0,
            } }).unwrap();
            manager.tx.send(idle()).unwrap();
            assert_eq!(manager.list().unwrap()[0].updated, 100);
        }
        assert_eq!(manager.db.total_changes(), before);
        for _ in 0..2 {
            manager.tx.send(WorkerEvent::Round { id: 1, gen: 0, result: Ok(SyncReport {
                uploaded_files: 1, ..SyncReport::default()
            }) }).unwrap();
        }
        manager.tx.send(idle()).unwrap();
        assert!(manager.list().unwrap()[0].updated > 100);
        assert_eq!(manager.db.total_changes() - before, 3, "两条日志和一次状态写入");
        manager.tx.send(idle()).unwrap();
        manager.drain().unwrap();
        assert_eq!(manager.db.total_changes() - before, 3);
    }

    #[test]
    fn pause_keeps_stop_message_but_records_completed_work() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = test_manager(dir.path());
        let (stop, stopped) = watch::channel(false);
        let (release, wait) = mpsc::channel();
        let join = std::thread::spawn(move || {
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(*stopped.borrow());
        });
        let entry = manager.items.get_mut(&1).unwrap();
        entry.status.enabled = true;
        entry.status.busy = true;
        entry.handle = Some(WorkerHandle { stop: Some(stop), join, continuous: true });
        manager.action(1, "pause").unwrap();
        manager.tx.send(WorkerEvent::Round { id: 1, gen: 0, result: Ok(SyncReport {
            uploaded_files: 1, ..SyncReport::default()
        }) }).unwrap();
        manager.tx.send(WorkerEvent::Progress { id: 1, gen: 0, progress: SyncProgress {
            stage: "扫描".into(), detail: String::new(), done_items: 1, total_items: 1, done_bytes: 0, total_bytes: 0,
        } }).unwrap();
        let status = manager.list().unwrap().remove(0);
        assert_eq!(status.message, "正在停止…");
        assert_ne!(status.summary, "上一轮");
        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while manager.list().unwrap()[0].busy {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(manager.list().unwrap()[0].message, "已暂停");
    }

    #[test]
    fn stopping_workers_does_not_hold_the_manager_lock() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = test_manager(dir.path());
        let (stop, stopped) = watch::channel(false);
        let (release, wait) = mpsc::channel();
        let join = std::thread::spawn(move || {
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(*stopped.borrow());
        });
        manager.items.get_mut(&1).unwrap().handle = Some(WorkerHandle { stop: Some(stop), join, continuous: true });
        let manager = Arc::new(std::sync::Mutex::new(manager));
        let started = Instant::now();
        let handles = manager.lock().unwrap().stop_all();
        assert!(started.elapsed() < Duration::from_millis(100));
        assert_eq!(handles.len(), 1);
        let joining = std::thread::spawn(move || {
            for handle in handles {
                handle.join().unwrap();
            }
        });
        {
            let mut tasks = manager.try_lock().unwrap();
            tasks.tx.send(WorkerEvent::Round { id: 1, gen: 0, result: Err("过期".into()) }).unwrap();
            let status = tasks.list().unwrap().remove(0);
            assert_eq!(status.message, "正在停止…");
            assert!(status.busy);
            assert!(tasks.action(1, "remove").is_err());
        }
        release.send(()).unwrap();
        joining.join().unwrap();
        manager.lock().unwrap().finish_stop();
        assert!(!manager.lock().unwrap().list().unwrap()[0].busy);
    }

    /// A task that failed to start (server unreachable, for example) must stay
    /// enabled, otherwise the automatic sync never comes back after a restart.
    #[test]
    fn progress_events_update_memory_without_persisting_or_crossing_generations() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("app-data");
        let bundle = dir.path().join("bundle.json");
        fs::write(&bundle, "{\"server_addr\":\"127.0.0.1:19999\",\"space_name\":\"docs\",\"device_name\":\"pc\",\"auth_token\":\"tok\",\"ca_pem\":\"pem\"}").unwrap();
        let local = dir.path().join("local");
        fs::create_dir(&local).unwrap();
        let mut mgr = RemoteTasks::open(data).unwrap();
        let id = mgr.save(None, RemoteJobInput {
            name: "进度测试".into(), bundle_path: bundle.to_string_lossy().into_owned(),
            local_root: local.to_string_lossy().into_owned(), auto: false, poll_ms: 1000, download_limit_kbps: 0,
        }).unwrap();
        let db_before: String = mgr.db.query_row("SELECT message FROM server_tasks WHERE id=?1", rusqlite::params![id], |r| r.get(0)).unwrap();
        mgr.items.get_mut(&id).unwrap().generation = 7;
        mgr.tx.send(WorkerEvent::Progress { id, gen: 6, progress: SyncProgress {
            stage: "过期阶段".into(), detail: String::new(), done_items: 1, total_items: 10, done_bytes: 0, total_bytes: 0,
        } }).unwrap();
        mgr.drain().unwrap();
        assert_ne!(mgr.list().unwrap()[0].message, "过期阶段 1/10 项");

        let progress = SyncProgress {
            stage: "服务端正在核验上传批次".into(), detail: "本组 500 个文件".into(),
            done_items: 500, total_items: 500, done_bytes: 32 * 1024 * 1024, total_bytes: 32 * 1024 * 1024,
        };
        let expected = progress.message();
        mgr.tx.send(WorkerEvent::Progress { id, gen: 7, progress }).unwrap();
        mgr.drain().unwrap();
        assert_eq!(mgr.list().unwrap()[0].message, expected);
        let db_after: String = mgr.db.query_row("SELECT message FROM server_tasks WHERE id=?1", rusqlite::params![id], |r| r.get(0)).unwrap();
        assert_eq!(db_after, db_before);
    }

    #[test]
    fn a_failed_start_keeps_the_task_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().to_path_buf();
        {
            let conn = Connection::open(data.join("tasks.sqlite3")).unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            conn.execute(
                "INSERT INTO server_tasks(id,name,bundle_path,local_root,auto,poll_ms,enabled,initialized,message,summary,server_addr,space_name,updated,recent_files)
                 VALUES(1,'t','/nonexistent/bundle.json','/tmp',1,2000,1,1,'已确认，启动自动同步…','','','',0,'[]')",
                [],
            )
            .unwrap();
        }

        // Opening the manager starts the enabled tasks; the start fails because
        // the bundle file does not exist, but the task must stay enabled so the
        // next start tries again.
        let mgr = RemoteTasks::open(data).unwrap();
        let entry = mgr.items.get(&1).unwrap();
        assert!(
            entry.status.enabled,
            "a task whose start failed must stay enabled so it resumes on the next start"
        );
        assert!(!entry.status.auto_running, "the worker cannot be running after a failed start");
    }

    #[test]
    fn download_limit_kbps_migrates_from_old_schema_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("legacy-data");
        fs::create_dir_all(&data).unwrap();
        let local = dir.path().join("local");
        fs::create_dir(&local).unwrap();
        let bundle = dir.path().join("bundle.json");
        fs::write(&bundle, "{\"server_addr\":\"127.0.0.1:19999\",\"space_name\":\"docs\",\"device_name\":\"pc\",\"auth_token\":\"tok\",\"ca_pem\":\"pem\"}").unwrap();
        {
            let conn = Connection::open(data.join("tasks.sqlite3")).unwrap();
            conn.execute_batch(
                "CREATE TABLE server_tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, bundle_path TEXT NOT NULL,
                    local_root TEXT NOT NULL, auto INTEGER NOT NULL DEFAULT 1, poll_ms INTEGER NOT NULL DEFAULT 2000,
                    enabled INTEGER NOT NULL DEFAULT 0, initialized INTEGER NOT NULL DEFAULT 1, message TEXT NOT NULL DEFAULT '',
                    summary TEXT NOT NULL DEFAULT '', server_addr TEXT NOT NULL DEFAULT '', space_name TEXT NOT NULL DEFAULT '',
                    updated INTEGER NOT NULL, recent_files TEXT NOT NULL DEFAULT '[]');
                 CREATE TABLE sync_log(id INTEGER PRIMARY KEY, time INTEGER NOT NULL, label TEXT NOT NULL, failed INTEGER NOT NULL, message TEXT NOT NULL);",
            ).unwrap();
            conn.execute(
                "INSERT INTO server_tasks(id,name,bundle_path,local_root,auto,poll_ms,enabled,initialized,message,summary,server_addr,space_name,updated,recent_files)
                 VALUES(1,'legacy',?1,?2,0,2000,0,1,'saved','','127.0.0.1:19999','docs',1,'[]')",
                params![bundle.to_string_lossy().as_ref(), local.to_string_lossy().as_ref()],
            ).unwrap();
        }

        let mut mgr = RemoteTasks::open(data.clone()).unwrap();
        assert_eq!(mgr.items[&1].status.job.download_limit_kbps, 0, "legacy rows default to unlimited");
        let mut edited = mgr.items[&1].status.job.clone();
        edited.download_limit_kbps = 1500;
        mgr.save(Some(1), edited).unwrap();
        assert_eq!(mgr.engine_config(1, 0).unwrap().download_limit_kbps, 1500);

        let mut too_high = mgr.items[&1].status.job.clone();
        too_high.download_limit_kbps = 100_001;
        assert!(mgr.save(Some(1), too_high).is_err());
        mgr.shutdown();
        drop(mgr);

        let mut reopened = RemoteTasks::open(data).unwrap();
        assert_eq!(reopened.list().unwrap()[0].job.download_limit_kbps, 1500);
        reopened.shutdown();
    }
}
