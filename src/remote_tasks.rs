use crate::tasks::Tasks;
use hoping_sync_client_engine::{ClientEngine, ClientEngineConfig, MigrationPreview, SyncReport};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::id as process_id;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};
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
    /// "up" = upload, "down" = download.
    pub direction: String,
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
    pub migrated_from: Option<i64>,
    pub recent_files: Vec<RecentSyncItem>,
}

#[derive(serde::Deserialize)]
struct BundleFile {
    server_addr: String,
    space_name: String,
    device_name: String,
    auth_token: String,
    ca_pem: String,
}

struct LoadedBundle {
    server_addr: String,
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
        "上传 {} · 下载 {} · 删除保护/回收 {} · 冲突 {} · 实际上传 {} · 下载字节 {} · 版本 {}",
        r.uploaded_files, r.downloaded_files, r.deleted_files, r.conflicts, r.bytes_uploaded, r.bytes_downloaded, r.last_server_rev
    );
    if r.reused_bytes > 0 {
        text.push_str(&format!(" · 本地复用省传 {} 字节", r.reused_bytes));
    }
    text
}

const RECENT_FILES_LIMIT: usize = 5;

fn merge_recent_files(existing: &mut Vec<RecentSyncItem>, report: &SyncReport) {
    if report.items.is_empty() {
        return;
    }
    let mut incoming: Vec<RecentSyncItem> = report
        .items
        .iter()
        .rev()
        .map(|it| RecentSyncItem { name: it.path.clone(), size: it.size, direction: it.direction.clone() })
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

struct Entry {
    status: RemoteTaskStatus,
    generation: u64,
    handle: Option<WorkerHandle>,
}

impl Entry {
    fn auto_running(&self) -> bool {
        self.handle.as_ref().is_some_and(|h| h.continuous && !h.join.is_finished())
    }
}

enum WorkerEvent {
    Preview { id: i64, gen: u64, result: Result<MigrationPreview, String> },
    Round { id: i64, gen: u64, result: Result<SyncReport, String> },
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
    migrated_from INTEGER,
    recent_files TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS server_migrations (
    legacy_id INTEGER PRIMARY KEY,
    server_task_id INTEGER NOT NULL,
    prev_message TEXT NOT NULL,
    created_at INTEGER NOT NULL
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
        let (tx, rx) = mpsc::channel();
        let mut mgr = Self {
            data,
            db,
            items: BTreeMap::new(),
            tx,
            rx,
            last_error: BTreeMap::new(),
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
                migrated_from: row.get("migrated_from")?,
                recent_files: serde_json::from_str::<Vec<RecentSyncItem>>(&row.get::<_, String>("recent_files")?).unwrap_or_default(),
            })
        }).map_err(|err| err.to_string())?;
        for row in rows {
            let status = row.map_err(|err| err.to_string())?;
            self.items.insert(status.id, Entry { status, generation: 0, handle: None });
        }
        Ok(())
    }

    fn fail_start(&mut self, id: i64, err: String) {
        if let Some(entry) = self.items.get_mut(&id) {
            entry.status.enabled = false;
            entry.status.busy = false;
            entry.status.message = err;
        }
        let _ = self.persist_row(id);
    }

    fn persist_row(&self, id: i64) -> Result<(), String> {
        let s = &self.items[&id].status;
        let recent_json = serde_json::to_string(&s.recent_files).unwrap_or_else(|_| "[]".into());
        self.db.execute(
            "UPDATE server_tasks SET name=?2,bundle_path=?3,local_root=?4,auto=?5,poll_ms=?6,enabled=?7,initialized=?8,message=?9,summary=?10,server_addr=?11,space_name=?12,updated=?13,recent_files=?14 WHERE id=?1",
            params![s.id, s.job.name, s.job.bundle_path, s.job.local_root, s.job.auto, s.job.poll_ms as i64, s.enabled, s.initialized, s.message, s.summary, s.server_addr, s.space_name, s.updated, recent_json],
        ).map_err(|err| err.to_string())?;
        Ok(())
    }

    fn insert_log(&self, name: &str, result: &Result<SyncReport, String>, summary: &str) {
        let (failed, message) = match result {
            Ok(_r) => (false, summary.to_string()),
            Err(err) => (true, err.clone()),
        };
        let label = format!("服务器同步 · {name}");
        let msg: String = message.chars().take(400).collect();
        let _ = result;
        let _ = self.db.execute(
            "INSERT INTO sync_log(time,label,failed,message) VALUES(?1,?2,?3,?4)",
            params![now(), label, failed, msg],
        );
    }

    fn engine_config(&self, id: i64, long_poll_ms: u64) -> Result<ClientEngineConfig, String> {
        let entry = self.items.get(&id).ok_or("未找到服务器任务")?;
        let bundle = load_bundle(&entry.status.job.bundle_path)?;
        Ok(ClientEngineConfig {
            data_dir: self.data.join("server_tasks").join(id.to_string()),
            local_root: PathBuf::from(&entry.status.job.local_root),
            server_addr: bundle.server_addr,
            server_ca_pem: bundle.ca_pem,
            auth_token: bundle.auth_token,
            space_name: bundle.space_name,
            device_name: if bundle.device_name.is_empty() { entry.status.job.name.clone() } else { bundle.device_name },
            poll_interval_ms: entry.status.job.poll_ms,
            transfer_streams: 4,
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
        let entry = self.items.get_mut(&id).ok_or("未找到服务器任务")?;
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
                    Ok(e) => e,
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
        entry.status.updated = now();
        Ok(())
    }

    fn spawn_preview(&mut self, id: i64) -> Result<(), String> {
        let cfg = self.engine_config(id, 0)?;
        let entry = self.items.get_mut(&id).ok_or("未找到服务器任务")?;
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
        entry.status.updated = now();
        Ok(())
    }

    pub fn drain(&mut self) -> Result<(), String> {
        let mut events = Vec::new();
        while let Ok(ev) = self.rx.try_recv() {
            events.push(ev);
        }
        let mut persist_ids: Vec<i64> = Vec::new();
        for event in events {
            match event {
                WorkerEvent::Preview { id, gen, result } => {
                    if let Some(entry) = self.items.get_mut(&id) {
                        if entry.generation != gen {
                            continue;
                        }
                        entry.status.busy = false;
                        entry.status.updated = now();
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
                        persist_ids.push(id);
                    }
                }
                WorkerEvent::Round { id, gen, result } => {
                    let mut log_payload: Option<(String, Result<SyncReport, String>, String)> = None;
                    let mut log_error: Option<String> = None;
                    if let Some(entry) = self.items.get_mut(&id) {
                        if entry.generation != gen {
                            continue;
                        }
                        entry.status.updated = now();
                        match result {
                            Ok(report) => {
                                let non_idle = report.uploaded_files + report.downloaded_files + report.deleted_files + report.conflicts > 0
                                    || report.bytes_uploaded > 0 || report.bytes_downloaded > 0;
                                let summary = summarize(&report);
                                entry.status.initialized = true;
                                if non_idle || entry.status.summary.is_empty() {
                                    entry.status.summary = summary.clone();
                                }
                                merge_recent_files(&mut entry.status.recent_files, &report);
                                self.last_error.remove(&id);
                                entry.status.message = if entry.auto_running() { "自动同步中 · 长轮询实时推送".into() } else { "同步完成".into() };
                                entry.status.previewed = false;
                                entry.status.preview = None;
                                if non_idle {
                                    log_payload = Some((entry.status.job.name.clone(), Ok(report), summary));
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
                        persist_ids.push(id);
                    }
                    if let Some((name, result, summary)) = log_payload {
                        self.insert_log(&name, &result, &summary);
                    }
                    if let Some(err) = log_error {
                        self.insert_log(&self.items[&id].status.job.name, &Err(err.clone()), &err);
                    }
                }
            }
        }
        self.reap_finished()?;
        for id in persist_ids {
            self.persist_row(id)?;
        }
        Ok(())
    }

    fn reap_finished(&mut self) -> Result<(), String> {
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
            self.persist_row(id)?;
        }
        Ok(())
    }

    pub fn list(&mut self) -> Result<Vec<RemoteTaskStatus>, String> {
        self.drain()?;
        Ok(self.items.values().map(|e| {
            let mut s = e.status.clone();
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
        migrate_from: Option<i64>,
        legacy: &mut Tasks,
    ) -> Result<i64, String> {
        self.drain()?;
        if input.name.trim().is_empty() || input.name.trim().len() > 64 {
            return Err("请输入 1–64 字符的任务名".into());
        }
        input.name = input.name.trim().to_string();
        if !(100..=15_000).contains(&input.poll_ms) {
            return Err("长轮询挂起上限须为 100–15000 毫秒".into());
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

        for (other_id, root) in legacy.local_root_pairs() {
            if Some(other_id) == migrate_from {
                continue;
            }
            if overlaps(&input.local_root, &root) {
                return Err(format!("本机目录与已有旧任务 #{other_id} 重叠，请先检查目录隔离"));
            }
        }
        for (other_id, entry) in &self.items {
            if Some(*other_id) != id && overlaps(&input.local_root, &entry.status.job.local_root) {
                return Err(format!("本机目录与服务器任务「{}」重叠", entry.status.job.name));
            }
        }

        if let Some(legacy_id) = migrate_from {
            if id.is_some() {
                return Err("迁移创建任务时不应修改现有 ID".into());
            }
            let (old_job, old_busy) = legacy.migration_info(legacy_id)?;
            if old_busy {
                return Err("旧任务正在运行，请先暂停并等待当前轮结束".into());
            }
            let old_root = Path::new(&old_job.local).canonicalize().map_err(|err| err.to_string())?;
            if old_root != canonical {
                return Err("迁移任务的本机目录必须与旧任务本机目录一致".into());
            }
            let already: bool = self.db.query_row("SELECT 1 FROM server_migrations WHERE legacy_id=?1", params![legacy_id], |_| Ok(()))
                .is_ok();
            if already {
                return Err("该旧任务已有关联的高速任务，请先回退或移除后再迁移".into());
            }
            let tx = self.db.transaction().map_err(|err| err.to_string())?;
            let (raw_job, prev_message): (String, String) = tx.query_row("SELECT job,message FROM tasks WHERE id=?1", params![legacy_id], |row| Ok((row.get(0)?, row.get(1)?))).map_err(|err| err.to_string())?;
            let mut job_value: serde_json::Value = serde_json::from_str(&raw_job).map_err(|err| err.to_string())?;
            job_value["sync_mode"] = serde_json::Value::String("paused".into());
            let encoded_job = serde_json::to_string(&job_value).map_err(|err| err.to_string())?;
            let note = "已迁移到服务器高速任务（旧任务保持暂停，原基线已保留）";
            tx.execute(
                "UPDATE tasks SET job=?2, enabled=0, message=?3, updated=?4 WHERE id=?1",
                params![legacy_id, encoded_job, note, now()],
            ).map_err(|err| err.to_string())?;
            tx.execute(
                "INSERT INTO server_tasks(name,bundle_path,local_root,auto,poll_ms,enabled,initialized,message,summary,server_addr,space_name,updated,migrated_from)
                 VALUES(?1,?2,?3,?4,?5,0,0,'迁移已创建，请先只读预览差异后确认', '', ?6,?7,?8,?9)",
                params![input.name, input.bundle_path, input.local_root, input.auto, input.poll_ms as i64, info.server_addr, info.space_name, now(), legacy_id],
            ).map_err(|err| err.to_string())?;
            let new_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO server_migrations(legacy_id,server_task_id,prev_message,created_at) VALUES(?1,?2,?3,?4)",
                params![legacy_id, new_id, prev_message, now()],
            ).map_err(|err| err.to_string())?;
            tx.commit().map_err(|err| err.to_string())?;
            legacy.refresh_from_db(legacy_id)?;
            let status = RemoteTaskStatus {
                id: new_id, job: input, enabled: false, initialized: false, busy: false, auto_running: false,
                previewed: false, message: "迁移已创建，请先只读预览差异后确认".into(), summary: String::new(),
                server_addr: info.server_addr, space_name: info.space_name,
                updated: now(), preview: None, migrated_from: Some(legacy_id), recent_files: Vec::new(),
            };
            self.items.insert(new_id, Entry { status, generation: 0, handle: None });
            return Ok(new_id);
        }

        if let Some(edit_id) = id {
            let entry = self.items.get(&edit_id).ok_or("未找到服务器任务")?;
            if entry.status.busy || entry.handle.is_some() {
                return Err("任务正在运行，请先暂停并等待停止后修改".into());
            }
            self.db.execute(
                "UPDATE server_tasks SET name=?2,bundle_path=?3,local_root=?4,auto=?5,poll_ms=?6,server_addr=?7,space_name=?8,initialized=CASE WHEN local_root=?4 THEN initialized ELSE 0 END WHERE id=?1",
                params![edit_id, input.name, input.bundle_path, input.local_root, input.auto, input.poll_ms as i64, info.server_addr, info.space_name],
            ).map_err(|err| err.to_string())?;
            if let Some(entry) = self.items.get_mut(&edit_id) {
                entry.status.server_addr = info.server_addr;
                entry.status.space_name = info.space_name;
                entry.status.job = input;
                entry.status.previewed = false;
                entry.status.preview = None;
                entry.status.message = "配置已更新，请重新预览对齐差异".into();
                entry.status.updated = now();
            }
            self.persist_row(edit_id)?;
            return Ok(edit_id);
        }

        self.db.execute(
            "INSERT INTO server_tasks(name,bundle_path,local_root,auto,poll_ms,enabled,initialized,message,server_addr,space_name,updated)
             VALUES(?1,?2,?3,?4,?5,0,0,'已保存，请只读预览对齐差异后确认同步',?6,?7,?8)",
            params![input.name, input.bundle_path, input.local_root, input.auto, input.poll_ms as i64, info.server_addr, info.space_name, now()],
        ).map_err(|err| err.to_string())?;
        let new_id = self.db.last_insert_rowid();
        let status = RemoteTaskStatus {
            id: new_id, job: input, enabled: false, initialized: false, busy: false, auto_running: false,
            previewed: false, message: "已保存，请只读预览对齐差异后确认同步".into(), summary: String::new(),
            server_addr: info.server_addr, space_name: info.space_name,
            updated: now(), preview: None, migrated_from: None, recent_files: Vec::new(),
        };
        self.items.insert(new_id, Entry { status, generation: 0, handle: None });
        Ok(new_id)
    }

    pub fn action(&mut self, id: i64, action: &str, legacy: &mut Tasks) -> Result<(), String> {
        self.drain()?;
        if self.quitting && action != "shutdown" {
            return Err("应用正在退出".into());
        }
        let entry = self.items.get(&id).ok_or("未找到服务器任务")?;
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
                    e.status.message = if e.status.busy { "正在停止…".into() } else { "已暂停".into() };
                    e.status.updated = now();
                }
                self.persist_row(id)?;
            }
            "remove" => {
                if entry.status.busy || entry.handle.is_some() {
                    return Err("请先暂停任务并等待停止后再移除".into());
                }
                self.db.execute("DELETE FROM server_tasks WHERE id=?1", params![id]).map_err(|err| err.to_string())?;
                if let Some(legacy_id) = entry.status.migrated_from {
                    self.db.execute("DELETE FROM server_migrations WHERE legacy_id=?1", params![legacy_id]).map_err(|err| err.to_string())?;
                    let msg = "关联的高速任务已移除；旧任务仍保持暂停，可预览核对后启动";
                    self.db.execute("UPDATE tasks SET message=?2 WHERE id=?1", params![legacy_id, msg]).map_err(|err| err.to_string())?;
                    legacy.refresh_from_db(legacy_id)?;
                }
                self.items.remove(&id);
                let cache_dir = self.data.join("server_tasks").join(id.to_string());
                remove_safe_cache_dir(&self.data, &cache_dir);
            }
            "rollback" => {
                let legacy_id = entry.status.migrated_from.ok_or("该任务不是迁移任务")?;
                if let Some(handle) = self.items.get_mut(&id).and_then(|e| e.handle.as_mut()) {
                    if let Some(stop) = handle.stop.take() {
                        let _ = stop.send(true);
                    }
                }
                if let Some(handle) = self.items.get_mut(&id).and_then(|e| e.handle.take()) {
                    std::thread::spawn(move || {
                        let _ = handle.join.join();
                    });
                }
                let prev_message: Option<String> = self.db.query_row("SELECT prev_message FROM server_migrations WHERE legacy_id=?1", params![legacy_id], |row| row.get(0)).ok();
                self.db.execute("DELETE FROM server_tasks WHERE id=?1", params![id]).map_err(|err| err.to_string())?;
                self.db.execute("DELETE FROM server_migrations WHERE legacy_id=?1", params![legacy_id]).map_err(|err| err.to_string())?;
                let msg = prev_message.unwrap_or_else(|| "迁移已回退；旧任务保持暂停，预览核对后可启动".into());
                let restored_msg = format!("{msg}（已回退，保持暂停）");
                self.db.execute("UPDATE tasks SET enabled=0, message=?2, updated=?3 WHERE id=?1", params![legacy_id, restored_msg, now()]).map_err(|err| err.to_string())?;
                legacy.refresh_from_db(legacy_id)?;
                self.items.remove(&id);
                self.last_error.remove(&id);
                let cache_dir = self.data.join("server_tasks").join(id.to_string());
                remove_safe_cache_dir(&self.data, &cache_dir);
            }
            _ => return Err("未知操作".into()),
        }
        Ok(())
    }

    pub fn shutdown(&mut self) {
        self.quitting = true;
        for entry in self.items.values_mut() {
            if let Some(handle) = entry.handle.as_ref() {
                if let Some(stop) = &handle.stop {
                    let _ = stop.send(true);
                }
            }
            entry.status.enabled = false;
        }
        let ids: Vec<i64> = self.items.keys().copied().collect();
        for id in ids {
            let _ = self.persist_row(id);
        }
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
    use crate::bidirectional::{SyncJob, SyncMode};
    use hoping_sync_agent::Filters;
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
        RemoteJobInput { name: name.into(), bundle_path: bundle.into(), local_root: local.to_string_lossy().into_owned(), auto: true, poll_ms: 300 }
    }

    fn wait_until(mut condition: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !condition() {
            assert!(std::time::Instant::now() < deadline, "条件在 15 秒内未满足");
            std::thread::sleep(std::time::Duration::from_millis(60));
        }
    }

    #[test]
    fn token_is_never_persisted_in_sqlite_or_exposed_in_status() {
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("app-data");
        let mut legacy = Tasks::open(data.clone()).unwrap();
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
        mgr.save(None, input("服务器文档", &bundle_path.to_string_lossy(), &local), None, &mut legacy).unwrap();
        let raw: String = mgr.db.query_row("SELECT group_concat(name || bundle_path || local_root || message, '|') FROM server_tasks", [], |r| r.get(0)).unwrap();
        assert!(!raw.contains(secret));
        let statuses = serde_json::to_string(&mgr.list().unwrap()).unwrap();
        assert!(!statuses.contains(secret));
        assert!(mgr.db.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0)).unwrap() == 0);
        mgr.shutdown();
    }

    #[test]
    fn desktop_save_preview_confirm_and_migration_rollback_against_real_server() {
        let temp = tempfile::tempdir().unwrap();
        let server = start_server(temp.path());
        fs::write(server.root.join("server-seed.txt"), b"from-server").unwrap();
        wait_until(|| {
            server.runtime.store().entries_for_space(1, false).unwrap().iter().any(|e| e.path == "server-seed.txt")
        });
        let bundle = server.write_bundle(temp.path());

        let data = temp.path().join("app-data");
        let mut legacy = Tasks::open(data.clone()).unwrap();
        let mut mgr = RemoteTasks::open(data.clone()).unwrap();

        // Plain server task: preview is strictly read-only, confirm syncs both ways.
        let local_a = temp.path().join("local-a");
        fs::create_dir(&local_a).unwrap();
        fs::write(local_a.join("from-local.txt"), b"from-local").unwrap();
        let id = mgr.save(None, input("高速文档", &bundle, &local_a), None, &mut legacy).unwrap();
        mgr.action(id, "preview", &mut legacy).unwrap();
        wait_until(|| mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.previewed));
        let preview = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap().preview.unwrap();
        assert_eq!((preview.upload_files, preview.download_files), (1, 1), "{preview:?}");
        assert!(!local_a.join("server-seed.txt").exists(), "preview must not download files");
        assert!(!server.root.join("from-local.txt").exists(), "preview must not upload files");

        mgr.action(id, "confirm", &mut legacy).unwrap();
        wait_until(|| local_a.join("server-seed.txt").is_file() && server.root.join("from-local.txt").is_file());
        let st = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
        assert!(st.initialized && st.auto_running);
        mgr.action(id, "pause", &mut legacy).unwrap();
        wait_until(|| !mgr.list().unwrap().into_iter().find(|s| s.id == id).is_some_and(|s| s.busy));
        mgr.action(id, "remove", &mut legacy).unwrap();

        // Migration of legacy NAS task keeps old task paused and baseline untouched.
        let legacy_local = temp.path().join("legacy-local");
        fs::create_dir(&legacy_local).unwrap();
        fs::write(legacy_local.join("local-mig.txt"), b"legacy-file").unwrap();
        fs::write(server.root.join("srv-mig.txt"), b"server-mig-file").unwrap();
        let job = SyncJob {
            name: "旧 NAS 任务".into(), filters: Filters::default(), sync_mode: SyncMode::Manual,
            device: "old-pc".into(), local: legacy_local.to_string_lossy().into_owned(),
            other: server.root.to_string_lossy().into_owned(), nas: true, user: "u".into(),
            host: "192.0.2.1".into(), port: 22, delete_propagation: false, watch: false,
            pack_small_files: false, chunk_large_files: false, minutes: 10, audit_hours: 24,
        };
        let legacy_id = legacy.save(None, job, None).unwrap();
        let raw_db = Connection::open(data.join("tasks.sqlite3")).unwrap();
        raw_db.execute("UPDATE tasks SET baseline='[1]' WHERE id=?1", params![legacy_id]).unwrap();
        legacy.refresh_from_db(legacy_id).unwrap();
        drop(raw_db);

        let server_task_id = mgr.save(None, input("迁移后任务", &bundle, &legacy_local), Some(legacy_id), &mut legacy).unwrap();
        assert_eq!(mgr.list().unwrap()[0].migrated_from, Some(legacy_id));
        let (legacy_job, _) = legacy.migration_info(legacy_id).unwrap();
        assert_eq!(legacy_job.sync_mode, SyncMode::Paused);
        assert_eq!(Connection::open(data.join("tasks.sqlite3")).unwrap().query_row("SELECT baseline FROM tasks WHERE id=?1", params![legacy_id], |r| r.get::<_, String>(0)).unwrap(), "[1]");

        mgr.action(server_task_id, "preview", &mut legacy).unwrap();
        wait_until(|| mgr.list().unwrap().iter().any(|s| s.id == server_task_id && s.previewed));
        mgr.action(server_task_id, "confirm", &mut legacy).unwrap();
        wait_until(|| legacy_local.join("srv-mig.txt").is_file() && server.root.join("local-mig.txt").is_file());

        mgr.action(server_task_id, "rollback", &mut legacy).unwrap();
        assert!(mgr.list().unwrap().is_empty());
        let (after_job, _) = legacy.migration_info(legacy_id).unwrap();
        assert_eq!(after_job.sync_mode, SyncMode::Paused);
        assert_eq!(Connection::open(data.join("tasks.sqlite3")).unwrap().query_row("SELECT baseline FROM tasks WHERE id=?1", params![legacy_id], |r| r.get::<_, String>(0)).unwrap(), "[1]");

        mgr.shutdown();
        drop(mgr);
        drop(server);
    }

    #[test]
    fn merge_recent_files_keeps_five_latest_and_skips_idle_rounds() {
        let mut existing = vec![RecentSyncItem { name: "旧文件.txt".into(), size: 10, direction: "up".into() }];
        merge_recent_files(&mut existing, &SyncReport::default());
        assert_eq!(existing.len(), 1);

        let report = SyncReport {
            items: vec![
                hoping_sync_client_engine::SyncFileItem { path: "sub/a.bin".into(), size: 100, direction: "up".into() },
                hoping_sync_client_engine::SyncFileItem { path: "b/c.bin".into(), size: 200, direction: "down".into() },
                hoping_sync_client_engine::SyncFileItem { path: "d.txt".into(), size: 300, direction: "up".into() },
            ],
            ..SyncReport::default()
        };
        merge_recent_files(&mut existing, &report);
        assert_eq!(existing.len(), 4);
        assert_eq!(existing[0].name, "d.txt");
        assert_eq!(existing[1].name, "b/c.bin");
        assert_eq!(existing[2].name, "sub/a.bin");
        assert_eq!(existing[3].name, "旧文件.txt");

        for i in 0..5 {
            merge_recent_files(&mut existing, &SyncReport {
                items: vec![hoping_sync_client_engine::SyncFileItem { path: format!("f{i}.dat"), size: i, direction: "down".into() }],
                ..SyncReport::default()
            });
        }
        assert_eq!(existing.len(), RECENT_FILES_LIMIT);
        assert_eq!(existing[0].name, "f4.dat");
        assert_eq!(existing[4].name, "f0.dat");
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
            let mut legacy = Tasks::open(data.clone()).unwrap();
            let mut mgr = RemoteTasks::open(data.clone()).unwrap();
            let id = mgr.save(None, input("最近记录测试", &bundle, &local), None, &mut legacy).unwrap();
            mgr.action(id, "preview", &mut legacy).unwrap();
            wait_until(|| mgr.list().unwrap().iter().any(|s| s.id == id && s.previewed));
            mgr.action(id, "confirm", &mut legacy).unwrap();
            wait_until(|| local.join("srv-mig.txt").is_file() || local.exists());

            fs::write(server.root.join("下载文件.txt"), b"hello download").unwrap();
            fs::create_dir_all(local.join("子目录")).unwrap();
            fs::write(local.join("子目录/上传文件.bin"), b"hello upload").unwrap();

            wait_until(|| {
                let list = mgr.list().unwrap();
                list.iter().any(|s| s.id == id && s.recent_files.iter().any(|f| f.name == "下载文件.txt") && s.recent_files.iter().any(|f| f.name == "子目录/上传文件.bin"))
            });
            let item = mgr.list().unwrap().into_iter().find(|s| s.id == id).unwrap();
            let down = item.recent_files.iter().find(|f| f.name == "下载文件.txt").unwrap();
            assert_eq!(down.direction, "down");
            assert_eq!(down.size, 14);
            let up = item.recent_files.iter().find(|f| f.name == "子目录/上传文件.bin").unwrap();
            assert_eq!(up.direction, "up");
            assert_eq!(up.size, 12);
            mgr.shutdown();
        }

        // Re-open from the same database: recent list survives restart.
        let legacy2 = Tasks::open(data.clone()).unwrap();
        let mut mgr2 = RemoteTasks::open(data.clone()).unwrap();
        let canon_local = fs::canonicalize(&local).unwrap().to_string_lossy().into_owned();
        let restored = mgr2.list().unwrap().into_iter().find(|s| s.job.local_root == canon_local).unwrap();
        assert!(restored.recent_files.iter().any(|f| f.name == "子目录/上传文件.bin"));
        assert!(restored.recent_files.iter().any(|f| f.name == "下载文件.txt"));
        drop(legacy2);
        mgr2.shutdown();
        drop(server);
    }
}
