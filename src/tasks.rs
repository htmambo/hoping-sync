use crate::bidirectional::{synchronize, Baseline, Checkpoint, Report, Run, SyncJob, SyncMode};
use hoping_sync_agent::Changes;
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use rusqlite::{params, Connection};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, String>;
const TRAY_LIMIT: usize = 5;

fn error(err: impl std::fmt::Display) -> String {
    err.to_string()
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[derive(Clone, Serialize)]
pub struct Status {
    id: i64,
    job: SyncJob,
    enabled: bool,
    initialized: bool,
    busy: bool,
    previewed: bool,
    message: String,
    updated: i64,
    report: Option<Report>,
}

#[derive(Serialize)]
pub struct LogEntry {
    time: i64,
    label: String,
    failed: bool,
    message: String,
}

#[derive(Clone, Copy, PartialEq)]
enum Action {
    Preview,
    Apply,
    Background,
}

fn record_change(
    changes: &mut Changes,
    local: &Path,
    other: Option<&Path>,
    event: notify::Result<notify::Event>,
) -> bool {
    let root = event.as_ref().ok().and_then(|event| {
        let path = event.paths.first()?;
        if path.starts_with(local) {
            Some(local)
        } else {
            other.filter(|other| path.starts_with(other))
        }
    });
    let Some(root) = root else {
        changes.rescan = true;
        return true;
    };
    if !event
        .as_ref()
        .is_ok_and(|event| event.paths.iter().all(|path| path.starts_with(root)))
    {
        changes.rescan = true;
        return true;
    }
    changes.record(root, event)
}

struct Task {
    status: Status,
    started: Option<Instant>,
    preview: Option<Baseline>,
    queued: Option<Action>,
    cancel: Arc<AtomicBool>,
    due: Instant,
    changed: Arc<Mutex<Option<Instant>>>,
    pending: Arc<Mutex<Changes>>,
    watcher: Option<RecommendedWatcher>,
}

impl Task {
    fn new(status: Status) -> Self {
        Self {
            status,
            started: None,
            preview: None,
            queued: None,
            cancel: Arc::default(),
            due: Instant::now(),
            changed: Arc::default(),
            pending: Arc::default(),
            watcher: None,
        }
    }

    fn schedule(&mut self) {
        self.due = Instant::now() + Duration::from_secs(self.status.job.minutes as u64 * 60);
    }

    fn activate(&mut self) -> Result<()> {
        self.listen().map_err(|err| format!("监听失败：{err}"))?;
        self.status.enabled = true;
        self.schedule();
        if self.status.job.nas {
            self.due = Instant::now();
        }
        Ok(())
    }

    fn set_mode(&mut self, db: &Connection, mode: SyncMode) -> Result<()> {
        let mut job = self.status.job.clone();
        job.sync_mode = mode;
        let encoded = serde_json::to_string(&job).map_err(error)?;
        let enabled = mode == SyncMode::Automatic;
        if enabled {
            self.activate()?;
        }
        if let Err(err) = db.execute(
            "UPDATE tasks SET job=?1, enabled=?2 WHERE id=?3",
            params![encoded, enabled, self.status.id],
        ) {
            if enabled {
                self.status.enabled = false;
                self.watcher = None;
            }
            return Err(error(err));
        }
        self.status.job = job;
        if !enabled {
            self.watcher = None;
            self.status.enabled = false;
        }
        Ok(())
    }

    fn listen(&mut self) -> Result<()> {
        let job = &self.status.job;
        if (!job.nas && !job.watch) || self.watcher.is_some() {
            return Ok(());
        }
        let changed = self.changed.clone();
        let pending = self.pending.clone();
        pending.lock().unwrap().rescan = true;
        let local = PathBuf::from(&job.local);
        let other = PathBuf::from(&job.other);
        let nas = job.nas;
        let mut watcher = RecommendedWatcher::new(
            move |event: notify::Result<notify::Event>| {
                let dirty = record_change(
                    &mut pending.lock().unwrap(),
                    &local,
                    (!nas).then_some(other.as_path()),
                    event,
                );
                if dirty {
                    *changed.lock().unwrap() = Some(Instant::now());
                }
            },
            notify::Config::default().with_follow_symlinks(false),
        )
        .map_err(error)?;
        watcher
            .watch(Path::new(&job.local), RecursiveMode::Recursive)
            .map_err(error)?;
        if !job.nas {
            watcher
                .watch(Path::new(&job.other), RecursiveMode::Recursive)
                .map_err(error)?;
        }
        self.watcher = Some(watcher);
        Ok(())
    }

    fn ready(&self) -> bool {
        self.status.enabled
            && !self.status.busy
            && !self.status.previewed
            && (Instant::now() >= self.due
                || self
                    .changed
                    .lock()
                    .unwrap()
                    .is_some_and(|time| time.elapsed() >= Duration::from_secs(3)))
    }

    fn enqueue(&mut self, action: Action) {
        self.cancel.store(false, Ordering::Relaxed);
        self.queued = Some(action);
        self.status.busy = true;
        self.status.message = "排队中".into();
    }

    fn clear_preview(&mut self) {
        self.preview = None;
        self.status.previewed = false;
    }
}

pub struct Tasks {
    data: PathBuf,
    db: Connection,
    items: BTreeMap<i64, Task>,
    pub manual: Option<String>,
    pub quitting: bool,
}

struct Work {
    id: i64,
    job: SyncJob,
    cancel: Arc<AtomicBool>,
    action: Action,
    preview: Option<Baseline>,
    data: PathBuf,
    changes: Changes,
    checkpoint: Option<Checkpoint>,
}

const RETRY_DELAYS: [u64; 6] = [5, 10, 20, 40, 60, 60];

fn retryable_network_error(err: &str) -> bool {
    let lower = err.to_lowercase();
    err.trim_end().ends_with("目录状态：")
        || [
            "broken pipe",
            "connection aborted",
            "connection closed",
            "connection refused",
            "connection reset",
            "connection timed out",
            "error in rsync protocol data stream",
            "exit code: 10",
            "exit code: 12",
            "exit code: 30",
            "exit code: 255",
            "exit status 10",
            "exit status 12",
            "exit status 30",
            "exit status 255",
            "exit status: 10",
            "exit status: 12",
            "exit status: 30",
            "exit status: 255",
            "host is down",
            "kex_exchange_identification",
            "network is unreachable",
            "no route to host",
            "operation timed out",
            "resource temporarily unavailable",
            "ssh_exchange_identification",
            "temporary failure",
            "timed out",
            "timeout",
            "unexpectedly closed",
        ]
        .iter()
        .any(|text| lower.contains(text))
}

fn wait_for_retry(cancel: &AtomicBool, seconds: u64) -> Result<()> {
    let until = Instant::now() + Duration::from_secs(seconds);
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err("已停止，已完成的文件保留".into());
        }
        let remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }
        std::thread::sleep(remaining.min(Duration::from_millis(200)));
    }
}

impl Work {
    fn run(self, mut progress: impl FnMut(String)) -> Result<(Option<Baseline>, Report)> {
        self.job.validate(&self.data)?;
        if self.action == Action::Apply && self.preview.is_none() {
            return Err("请先预览".into());
        }
        if !self.job.nas {
            return self.run_once(false, &mut progress);
        }
        let mut attempt = 0;
        loop {
            match self.run_once(attempt > 0, &mut progress) {
                Ok(result) => return Ok(result),
                Err(err) if attempt < RETRY_DELAYS.len() && retryable_network_error(&err) => {
                    if self.cancel.load(Ordering::Relaxed) {
                        return Err("已停止，已完成的文件保留".into());
                    }
                    let seconds = RETRY_DELAYS[attempt];
                    progress(format!(
                        "网络连接失败 · {seconds} 秒后自动重试（第 {}/{} 次）\n{err}",
                        attempt + 1,
                        RETRY_DELAYS.len()
                    ));
                    wait_for_retry(&self.cancel, seconds)?;
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn run_once(
        &self,
        resume: bool,
        progress: &mut dyn FnMut(String),
    ) -> Result<(Option<Baseline>, Report)> {
        let mut poll = None;
        if self.action == Action::Background
            && self.job.nas
            && !self.changes.rescan
            && self.changes.paths.is_empty()
        {
            if let Some(checkpoint) = &self.checkpoint {
                if let Some(mut response) = checkpoint.poll(&self.job, &self.cancel, progress)? {
                    if response.idle(checkpoint)? {
                        return Ok((None, Report::idle(checkpoint.clone())));
                    }
                    poll = Some(Box::new(response));
                }
            }
        }
        let db = Connection::open(self.data.join("tasks.sqlite3")).map_err(error)?;
        let raw: Option<String> = db
            .query_row("SELECT baseline FROM tasks WHERE id=?1", [self.id], |row| {
                row.get(0)
            })
            .map_err(error)?;
        let previous = raw
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(error)?;
        if self.action == Action::Background && previous.is_none() {
            return Err("请先手动同步一次".into());
        }
        // A resumed apply may already contain committed batches from the previous attempt.
        let preview = if resume { None } else { self.preview.as_ref() };
        let (snapshot, report) = synchronize(
            &self.job,
            previous.as_ref(),
            preview,
            match self.action {
                Action::Preview => Run::Preview,
                Action::Apply => Run::Apply,
                Action::Background => Run::Background(&self.changes, poll),
            },
            &self.cancel,
            progress,
        )?;
        if self.action == Action::Preview {
            return Ok((Some(snapshot), report));
        }
        db.execute(
            "UPDATE tasks SET baseline=?1, report=?2, updated=?3, message='同步完成' WHERE id=?4",
            params![
                serde_json::to_string(&snapshot).map_err(error)?,
                serde_json::to_string(&report).map_err(error)?,
                now(),
                self.id
            ],
        )
        .map_err(error)?;
        Ok((None, report))
    }
}

impl Tasks {
    pub fn open(data: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&data).map_err(error)?;
        let data = dunce::canonicalize(data).map_err(error)?;
        let db = Connection::open(data.join("tasks.sqlite3")).map_err(error)?;
        db.execute_batch("PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;").map_err(error)?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS tasks(
            id INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0,
            created INTEGER NOT NULL, updated INTEGER NOT NULL, baseline TEXT, report TEXT,
            message TEXT NOT NULL DEFAULT '请先预览');
            CREATE TABLE IF NOT EXISTS sync_log(
                id INTEGER PRIMARY KEY, time INTEGER NOT NULL, label TEXT NOT NULL,
                failed INTEGER NOT NULL, message TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS trim_sync_log AFTER INSERT ON sync_log BEGIN
                DELETE FROM sync_log WHERE id <= NEW.id - 200;
            END;").map_err(error)?;
        let mut items = BTreeMap::new();
        {
            let mut statement = db
                .prepare(
                    "SELECT id,job,enabled,updated,baseline IS NOT NULL,report,message FROM tasks",
                )
                .map_err(error)?;
            let mut rows = statement.query([]).map_err(error)?;
            while let Some(row) = rows.next().map_err(error)? {
                let status = Status {
                    id: row.get(0).map_err(error)?,
                    job: serde_json::from_str(&row.get::<_, String>(1).map_err(error)?)
                        .map_err(error)?,
                    enabled: row.get(2).map_err(error)?,
                    updated: row.get(3).map_err(error)?,
                    initialized: row.get(4).map_err(error)?,
                    report: row
                        .get::<_, Option<String>>(5)
                        .map_err(error)?
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()
                        .map_err(error)?,
                    message: row.get(6).map_err(error)?,
                    busy: false,
                    previewed: false,
                };
                let mut task = Task::new(status);
                // Older tasks only stored the enabled flag. A baseline is always
                // required, even if an earlier client set that flag prematurely.
                if task.status.enabled && task.status.initialized {
                    task.status.job.sync_mode = SyncMode::Automatic;
                    if let Err(err) = task.activate() {
                        task.status.enabled = false;
                        task.status.job.sync_mode = SyncMode::Paused;
                        task.status.message = format!("已暂停，{err}");
                    }
                } else if !task.status.initialized {
                    task.status.enabled = false;
                } else if task.status.job.sync_mode == SyncMode::Automatic {
                    task.status.job.sync_mode = SyncMode::Paused;
                }
                items.insert(task.status.id, task);
            }
        }
        Ok(Self {
            data,
            db,
            items,
            manual: None,
            quitting: false,
        })
    }

    pub fn record<T>(&self, label: &str, result: &Result<T>, summary: impl FnOnce(&T) -> String) {
        let message = result.as_ref().map(summary).unwrap_or_else(Clone::clone);
        if let Err(err) = self.db.execute(
            "INSERT INTO sync_log(time,label,failed,message) VALUES(?1,?2,?3,?4)",
            params![
                now(),
                &label[..label.floor_char_boundary(320)],
                result.is_err(),
                &message[..message.floor_char_boundary(1024)]
            ],
        ) {
            eprintln!("写入同步日志失败：{err}");
        }
    }

    pub fn logs(&self) -> Result<Vec<LogEntry>> {
        let mut statement = self
            .db
            .prepare("SELECT time,label,failed,message FROM sync_log ORDER BY id DESC LIMIT 200")
            .map_err(error)?;
        let rows = statement
            .query_map([], |row| {
                Ok(LogEntry {
                    time: row.get(0)?,
                    label: row.get(1)?,
                    failed: row.get(2)?,
                    message: row.get(3)?,
                })
            })
            .map_err(error)?;
        rows.collect::<rusqlite::Result<_>>().map_err(error)
    }

    pub fn save(
        &mut self,
        id: Option<i64>,
        job: SyncJob,
        previous_mode: Option<SyncMode>,
    ) -> Result<i64> {
        if self.quitting {
            return Err("正在退出".into());
        }
        let mut initialized = false;
        let mut keep_listener = false;
        if let Some(id) = id {
            let current = &self.items.get(&id).ok_or("未找到任务")?.status;
            if current.busy {
                return Err("任务正在运行，请等待本次同步结束后再保存".into());
            }
            if previous_mode.is_some_and(|mode| mode != current.job.sync_mode) {
                return Err("同步状态已变化，请取消修改后重新编辑".into());
            }
            initialized = current.initialized && current.job.same_endpoints(&job);
            keep_listener = initialized
                && current.enabled
                && current.job.filters == job.filters
                && job.sync_mode == SyncMode::Automatic
                && (job.nas || current.job.watch == job.watch);
        }
        job.validate(&self.data)?;
        for item in self.items.values() {
            if Some(item.status.id) == id {
                continue;
            }
            let other = &item.status.job;
            let overlap = |first: &str, second: &str| {
                Path::new(first).starts_with(second) || Path::new(second).starts_with(first)
            };
            if overlap(&job.local, &other.local)
                || (!job.nas && overlap(&job.other, &other.local))
                || (!other.nas && overlap(&job.local, &other.other))
                || (job.nas == other.nas
                    && (!job.nas || job.host == other.host)
                    && overlap(&job.other, &other.other))
            {
                return Err(format!("目录与已有任务「{}」重叠", other.name));
            }
        }
        let updated = now();
        let message = if initialized {
            "配置已更新"
        } else {
            "请先预览"
        };
        let mut task = Task::new(Status {
            id: id.unwrap_or_default(),
            job,
            updated,
            busy: false,
            previewed: false,
            enabled: false,
            initialized,
            message: message.into(),
            report: None,
        });
        if keep_listener {
            task.status.enabled = true;
        } else if initialized && task.status.job.sync_mode == SyncMode::Automatic {
            task.activate()?;
        }
        let encoded = serde_json::to_string(&task.status.job).map_err(error)?;
        let id = if let Some(id) = id {
            let changed = self
                .db
                .execute(
                    "UPDATE tasks SET job=?1, updated=?2, message=?3, enabled=?4,
                     report=CASE WHEN ?5 THEN report ELSE NULL END,
                     baseline=CASE WHEN ?6 THEN baseline ELSE NULL END WHERE id=?7",
                    params![
                        encoded,
                        updated,
                        message,
                        task.status.enabled,
                        keep_listener,
                        initialized,
                        id
                    ],
                )
                .map_err(error)?;
            if changed == 0 {
                return Err("未找到任务".into());
            }
            id
        } else {
            self.db
                .execute(
                    "INSERT INTO tasks(job,created,updated) VALUES(?1,?2,?2)",
                    params![encoded, updated],
                )
                .map_err(error)?;
            self.db.last_insert_rowid()
        };
        task.status.id = id;
        if keep_listener {
            // Retain changes accumulated while the settings form was open.
            let current = self.items.get_mut(&id).unwrap();
            task.status.report = current.status.report.take();
            let interval_changed = task.status.job.minutes != current.status.job.minutes;
            current.status = task.status;
            if interval_changed {
                current.schedule();
            }
            return Ok(id);
        }
        if !initialized && task.status.job.sync_mode == SyncMode::Automatic {
            task.enqueue(Action::Preview);
        }
        self.items.insert(id, task);
        Ok(id)
    }

    pub fn list(&self) -> Vec<Status> {
        self.items
            .values()
            .map(|task| {
                let mut status = task.status.clone();
                if let Some(started) = task.started {
                    let seconds = started.elapsed().as_secs();
                    status.message = format!(
                        "已用 {:02}:{:02} · {}",
                        seconds / 60,
                        seconds % 60,
                        status.message
                    );
                }
                status
            })
            .collect()
    }

    pub fn action(&mut self, id: i64, action: &str) -> Result<()> {
        if self.quitting {
            return Err("正在退出".into());
        }
        let task = self.items.get_mut(&id).ok_or("未找到任务")?;
        if task.status.busy && action != "pause" {
            return Err("任务正在运行".into());
        }
        match action {
            "preview" if !task.status.enabled => {
                task.clear_preview();
                task.enqueue(Action::Preview);
            }
            "sync" if task.status.previewed && !task.status.enabled => task.enqueue(Action::Apply),
            "start"
                if task.status.initialized && !task.status.previewed && !task.status.enabled =>
            {
                task.set_mode(&self.db, SyncMode::Automatic)?;
                task.status.message = "已启动自动同步".into();
            }
            "now" if task.status.enabled => task.enqueue(Action::Background),
            "cancel_preview" if task.status.previewed => {
                task.clear_preview();
                task.status.report = None;
                task.status.message = "已取消预览".into();
            }
            "pause" => {
                if task.status.job.sync_mode == SyncMode::Automatic {
                    task.set_mode(&self.db, SyncMode::Paused)?;
                }
                task.cancel.store(true, Ordering::Relaxed);
                task.clear_preview();
                if task.queued.take().is_some() {
                    task.status.busy = false;
                }
                task.status.message = if task.status.busy {
                    "正在停止…"
                } else {
                    "已暂停"
                }
                .into();
            }
            "remove" if !task.status.enabled => {
                self.db
                    .execute("DELETE FROM tasks WHERE id=?1", [id])
                    .map_err(error)?;
                self.items.remove(&id);
            }
            _ => return Err("请暂停任务并先完成一次预览和同步".into()),
        }
        Ok(())
    }

    pub fn all(&mut self, action: &str) {
        for id in self.items.keys().copied().collect::<Vec<_>>() {
            if let Err(err) = self.action(id, action) {
                if action == "pause" {
                    eprintln!("{err}");
                }
            }
        }
    }

    pub fn shutdown(&mut self) {
        self.quitting = true;
        for task in self.items.values_mut() {
            task.cancel.store(true, Ordering::Relaxed);
            task.queued = None;
        }
    }

    fn next(&mut self) -> Option<Work> {
        if self.quitting {
            return None;
        }
        for task in self.items.values_mut() {
            if task.ready() {
                task.enqueue(Action::Background);
            }
        }
        let task = self
            .items
            .values_mut()
            .filter(|task| task.queued.is_some())
            .min_by_key(|task| task.due)?;
        let action = task.queued.take()?;
        task.started = Some(Instant::now());
        *task.changed.lock().unwrap() = None;
        task.status.previewed = false;
        task.status.message = if action == Action::Preview {
            "只读扫描中…"
        } else {
            "扫描中…"
        }
        .into();
        Some(Work {
            id: task.status.id,
            job: task.status.job.clone(),
            action,
            cancel: task.cancel.clone(),
            preview: task.preview.take(),
            data: self.data.clone(),
            changes: std::mem::take(&mut *task.pending.lock().unwrap()),
            checkpoint: task
                .status
                .report
                .as_ref()
                .and_then(|r| r.checkpoint.clone()),
        })
    }

    fn finish(&mut self, id: i64, action: Action, result: Result<(Option<Baseline>, Report)>) {
        let operation = match action {
            Action::Preview => "双向预览",
            Action::Apply => "手动同步",
            Action::Background => "自动同步",
        };
        let label = format!("{operation} · {}", self.items[&id].status.job.name);
        self.record(&label, &result, |(_, report)| report.summary());
        let task = self.items.get_mut(&id).unwrap();
        task.started = None;
        task.status.busy = false;
        task.status.updated = now();
        task.schedule();
        match result {
            Ok((preview, report)) => {
                task.status.report = Some(report);
                if let Some(snapshot) = preview {
                    if task.cancel.load(Ordering::Relaxed) {
                        task.status.report = None;
                        task.status.message = "已取消预览".into();
                        return;
                    }
                    task.status.previewed = true;
                    task.preview = Some(snapshot);
                    task.status.message = "预览完成，同步目录内的文件尚未更改".into();
                } else {
                    task.status.initialized = true;
                    task.status.message = "同步完成".into();
                    if action == Action::Apply && task.status.job.sync_mode == SyncMode::Automatic {
                        if let Err(err) = task.set_mode(&self.db, SyncMode::Automatic) {
                            task.status.job.sync_mode = SyncMode::Paused;
                            task.status.message = format!("同步完成，自动同步启动失败：{err}");
                        } else {
                            // The confirmed sync just checked both sides in full.
                            task.schedule();
                        }
                    }
                }
            }
            Err(err) => {
                task.pending.lock().unwrap().rescan = true;
                task.status.message = err;
                task.status.report = None;
                if let Err(err) = self.db.execute(
                    "UPDATE tasks SET message=?1,updated=?2,report=NULL WHERE id=?3",
                    params![task.status.message, task.status.updated, id],
                ) {
                    eprintln!("保存错误日志失败：{err}");
                }
            }
        }
    }

    pub fn local_root_pairs(&self) -> Vec<(i64, String)> {
        self.items.values().map(|item| (item.status.id, item.status.job.local.clone())).collect()
    }

    pub fn migration_info(&self, id: i64) -> Result<(SyncJob, bool)> {
        let task = self.items.get(&id).ok_or("未找到旧任务")?;
        let busy = task.status.busy || task.started.is_some();
        Ok((task.status.job.clone(), busy))
    }

    pub fn refresh_from_db(&mut self, id: i64) -> Result<()> {
        if let Some(task) = self.items.get(&id) {
            if task.status.busy || task.started.is_some() {
                return Err("旧任务正在运行，无法刷新状态".into());
            }
        }
        let status = self.db.query_row(
            "SELECT id,job,enabled,updated,report,message,baseline IS NOT NULL FROM tasks WHERE id=?1",
            [id],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, bool>(6)?,
                ))
            },
        ).map_err(error)?;
        let (id, raw_job, enabled, updated, report, message, initialized) = status;
        let job: SyncJob = serde_json::from_str(&raw_job).map_err(error)?;
        let report = report.as_deref().map(serde_json::from_str).transpose().map_err(error)?;
        let mut task = Task::new(Status {
            id, job, enabled, updated, message, report, busy: false, previewed: false, initialized,
        });
        if task.status.enabled {
            task.listen().map_err(|err| format!("恢复监听失败：{err}"))?;
        }
        self.items.insert(id, task);
        Ok(())
    }

    pub fn counts(&self) -> (usize, usize) {
        (
            self.items
                .values()
                .filter(|item| item.status.enabled)
                .count(),
            self.items.values().filter(|item| item.status.busy).count()
                + usize::from(self.manual.is_some()),
        )
    }

    pub fn tray_rows(&self) -> Vec<String> {
        let mut busy: Vec<_> = self
            .items
            .values()
            .filter(|task| task.status.busy)
            .collect();
        busy.sort_by_key(|task| (task.queued.is_some(), task.due));
        self.manual
            .iter()
            .cloned()
            .chain(busy.into_iter().map(|task| {
                let status = &task.status;
                let phase = status.message.split('\n').next().unwrap_or_default();
                let phase = phase.split(" · 本阶段预计").next().unwrap_or_default();
                format!("{phase} · {}", status.job.name)
            }))
            .take(TRAY_LIMIT)
            .map(|label| {
                let mut chars = label.chars();
                let mut row: String = chars.by_ref().take(44).collect();
                if chars.next().is_some() {
                    row.push('…');
                }
                row.replace(char::is_control, " ").replace('&', "&&")
            })
            .collect()
    }
}

pub fn tick(tasks: &Mutex<Tasks>) {
    let work = tasks.lock().unwrap().next();
    if let Some(work) = work {
        let id = work.id;
        let action = work.action;
        let result = work.run(|message| {
            let mut tasks = tasks.lock().unwrap();
            let task = tasks.items.get_mut(&id).unwrap();
            if !task.cancel.load(Ordering::Relaxed) {
                task.status.message = message;
            }
        });
        tasks.lock().unwrap().finish(id, action, result);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn test_job(root: &Path, name: &str) -> SyncJob {
        let local = root.join(format!("local-{name}"));
        let other = root.join(format!("other-{name}"));
        fs::create_dir(&local).unwrap();
        fs::create_dir(&other).unwrap();
        SyncJob {
            name: name.into(),
            filters: Default::default(),
            sync_mode: SyncMode::Manual,
            device: "test-pc".into(),
            local: local.display().to_string(),
            other: other.display().to_string(),
            nas: false,
            host: String::new(),
            user: String::new(),
            port: 22,
            delete_propagation: false,
            minutes: 10,
            audit_hours: 24,
            watch: true,
            pack_small_files: false,
            chunk_large_files: false,
        }
    }

    #[test]
    fn legacy_enabled_nas_tasks_check_on_startup_and_resume() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let mut job = test_job(root.path(), "启动检查");
        job.nas = true;
        job.watch = false;
        job.user = "sync".into();
        job.host = "192.0.2.1".into();
        let mut tasks = Tasks::open(data.clone()).unwrap();
        let id = tasks.save(None, job.clone(), None).unwrap();
        let mut legacy = serde_json::to_value(job).unwrap();
        legacy.as_object_mut().unwrap().remove("audit_hours");
        legacy.as_object_mut().unwrap().remove("sync_mode");
        legacy.as_object_mut().unwrap().remove("filters");
        tasks
            .db
            .execute(
                "UPDATE tasks SET job=?1,enabled=1,baseline='[]' WHERE id=?2",
                params![legacy.to_string(), id],
            )
            .unwrap();
        drop(tasks);
        let mut tasks = Tasks::open(data).unwrap();
        assert!(tasks.items[&id].watcher.is_some());
        assert_eq!(tasks.list()[0].job.sync_mode, SyncMode::Automatic);
        let work = tasks.next().unwrap();
        assert!(work.changes.rescan);
        assert_eq!(work.job.audit_hours, 24);
        assert_eq!(work.job.filters, hoping_sync_agent::Filters::default());
        tasks.finish(id, work.action, Err("离线".into()));
        tasks.action(id, "pause").unwrap();
        drop(tasks);
        let mut tasks = Tasks::open(root.path().join("data")).unwrap();
        assert!(tasks.next().is_none());
        tasks.action(id, "start").unwrap();
        assert!(tasks.next().unwrap().changes.rescan);
    }

    #[test]
    fn local_events_are_relative_to_the_watched_root() {
        let root = tempfile::tempdir().unwrap();
        let local = root.path().join("local");
        let other = root.path().join("other");
        let event = |path: &Path| {
            Ok(
                notify::Event::new(notify::EventKind::Modify(notify::event::ModifyKind::Data(
                    notify::event::DataChange::Content,
                )))
                .add_path(path.to_owned()),
            )
        };
        let mut changes = Changes::default();
        assert!(record_change(
            &mut changes,
            &local,
            Some(&other),
            event(&local.join("one"))
        ));
        assert!(record_change(
            &mut changes,
            &local,
            Some(&other),
            event(&other.join("two"))
        ));
        assert_eq!(
            changes.paths,
            std::collections::BTreeSet::from(["one".into(), "two".into()])
        );
        assert!(!changes.rescan);
        assert!(record_change(
            &mut changes,
            &local,
            Some(&other),
            event(&root.path().join("outside"))
        ));
        assert!(changes.rescan);
    }

    #[test]
    fn network_retries_only_cover_transient_connection_failures() {
        assert!(retryable_network_error(
            "同步中断，请检查权限、SSH 和目录状态："
        ));
        assert!(retryable_network_error(
            "同步中断，请检查权限、SSH 和目录状态：Connection reset by peer"
        ));
        assert!(retryable_network_error(
            "rsync 暂存失败（exit status: 12）：error in rsync protocol data stream"
        ));
        assert!(retryable_network_error(
            "rsync 暂存失败（exit status 30）：timeout"
        ));
        assert!(!retryable_network_error("Permission denied (publickey)"));
        assert!(!retryable_network_error("Host key verification failed"));
        assert!(!retryable_network_error("文件在扫描后变化"));
        assert!(!retryable_network_error(
            "rsync 暂存失败（exit status 23）：permission denied"
        ));
        assert!(!retryable_network_error("已停止，已完成的文件保留"));

        let cancel = AtomicBool::new(true);
        assert!(wait_for_retry(&cancel, 5).is_err());
    }

    #[test]
    fn tray_prioritizes_running_work_and_removes_finished_rows() {
        let root = tempfile::tempdir().unwrap();
        let mut tasks = Tasks::open(root.path().join("data")).unwrap();
        assert!(tasks.tray_rows().is_empty());
        for index in 1..=6 {
            let id = tasks
                .save(None, test_job(root.path(), &index.to_string()), None)
                .unwrap();
            tasks
                .items
                .get_mut(&id)
                .unwrap()
                .enqueue(Action::Background);
        }
        let active = tasks.items.get_mut(&6).unwrap();
        active.queued = None;
        active.status.message = "↑ 上传 · 3 个文件".into();
        assert_eq!(tasks.tray_rows().len(), 5);
        assert_eq!(tasks.tray_rows()[0], "↑ 上传 · 3 个文件 · 6");
        tasks.items.get_mut(&6).unwrap().status.message =
            "只读扫描中 · NAS · 第 3 项\n子目录/文件".into();
        assert_eq!(tasks.tray_rows()[0], "只读扫描中 · NAS · 第 3 项 · 6");
        assert_eq!(tasks.tray_rows()[4], "排队中 · 4");
        tasks.action(1, "pause").unwrap();
        assert_eq!(tasks.tray_rows()[4], "排队中 · 5");
        tasks.finish(6, Action::Background, Ok((None, Report::default())));
        assert_eq!(tasks.tray_rows().len(), 4);
        tasks.manual = Some("↓ 下载 · A&B\n相册".into());
        assert_eq!(tasks.counts(), (0, 5));
        assert_eq!(tasks.tray_rows()[0], "↓ 下载 · A&&B 相册");
        tasks.manual = None;
        tasks.all("pause");
        assert!(tasks.tray_rows().is_empty());
    }

    #[test]
    fn log_keeps_recent_results_across_restarts_and_bounds_error_size() {
        let root = tempfile::tempdir().unwrap();
        let tasks = Tasks::open(root.path().to_owned()).unwrap();
        assert!(tasks.logs().unwrap().is_empty());
        for i in 1..=201 {
            tasks.record("预览", &Ok(i), i32::to_string);
        }
        tasks.record("手动同步", &Err("失败".repeat(1024)), i32::to_string);
        drop(tasks);
        let tasks = Tasks::open(root.path().to_owned()).unwrap();
        let logs = tasks.logs().unwrap();
        assert_eq!(logs.len(), 200);
        assert!(logs[0].failed);
        assert!(logs[0].message.len() <= 1024);
        assert_eq!(logs[0].label, "手动同步");
        assert!(!logs[1].failed);
        assert_eq!(logs[1].message, "201");
        assert_eq!(logs.last().unwrap().message, "3");
    }

    #[test]
    fn edit_preserves_baseline_only_for_the_same_endpoints() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let mut tasks = Tasks::open(data.clone()).unwrap();
        let mut job = test_job(root.path(), "original");
        let id = tasks.save(None, job.clone(), None).unwrap();
        let tasks = Mutex::new(tasks);
        for action in ["preview", "sync", "preview"] {
            tasks.lock().unwrap().action(id, action).unwrap();
            tick(&tasks);
        }
        let mut tasks = tasks.into_inner().unwrap();
        assert!(tasks.items[&id].status.previewed);
        job.device = "办公电脑".into();
        job.minutes = 30;
        job.watch = false;
        assert_eq!(
            tasks
                .save(Some(id), job.clone(), Some(SyncMode::Manual))
                .unwrap(),
            id
        );
        assert!(tasks.action(id, "sync").is_err());
        assert!(tasks.items[&id].status.report.is_none());
        drop(tasks);

        let mut tasks = Tasks::open(data.clone()).unwrap();
        assert_eq!(tasks.list().len(), 1);
        assert_eq!(tasks.items[&id].status.job.device, job.device);
        assert_eq!(tasks.items[&id].status.job.minutes, 30);
        tasks.action(id, "start").unwrap();
        assert!(tasks
            .save(Some(id), job.clone(), Some(SyncMode::Manual))
            .is_err());
        tasks.action(id, "pause").unwrap();
        job.other = test_job(root.path(), "new").other;
        tasks.save(Some(id), job, Some(SyncMode::Paused)).unwrap();
        assert!(tasks.action(id, "start").is_err());
        drop(tasks);
        let tasks = Tasks::open(data).unwrap();
        assert!(!tasks.items[&id].status.initialized);
    }

    #[test]
    fn rejected_edits_leave_the_saved_task_and_preview_intact() {
        let root = tempfile::tempdir().unwrap();
        let mut tasks = Tasks::open(root.path().join("data")).unwrap();
        let job = test_job(root.path(), "first");
        let other = test_job(root.path(), "second");
        let id = tasks.save(None, job.clone(), None).unwrap();
        tasks.save(None, other.clone(), None).unwrap();
        tasks.action(id, "preview").unwrap();
        assert!(tasks
            .save(Some(id), job.clone(), Some(SyncMode::Manual))
            .is_err());
        let tasks = Mutex::new(tasks);
        tick(&tasks);
        let mut tasks = tasks.into_inner().unwrap();
        assert!(tasks.save(Some(id), other, Some(SyncMode::Manual)).is_err());
        assert!(tasks
            .save(Some(999), test_job(root.path(), "missing"), None)
            .is_err());
        assert_eq!(tasks.list().len(), 2);
        assert_eq!(tasks.items[&id].status.job.name, job.name);
        tasks.action(id, "sync").unwrap();
    }

    #[test]
    fn automatic_tasks_wait_for_successful_confirmation() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let mut job = test_job(root.path(), "自动");
        job.sync_mode = SyncMode::Automatic;
        let source = Path::new(&job.local).join("file");
        let target = Path::new(&job.other).join("file");
        fs::write(&source, "first").unwrap();
        let mut tasks = Tasks::open(data.clone()).unwrap();
        let id = tasks.save(None, job, None).unwrap();
        let tasks = Mutex::new(tasks);
        tick(&tasks);
        let mut tasks = tasks.into_inner().unwrap();
        assert!(tasks.list()[0].previewed);
        assert!(!target.exists());
        tasks.action(id, "cancel_preview").unwrap();
        assert!(!tasks.list()[0].previewed);
        drop(tasks);

        let mut tasks = Tasks::open(data.clone()).unwrap();
        assert_eq!(tasks.list()[0].job.sync_mode, SyncMode::Automatic);
        assert!(tasks.next().is_none());
        assert_eq!(tasks.counts(), (0, 0));
        let tasks = Mutex::new(tasks);
        let run = |action| {
            tasks.lock().unwrap().action(id, action).unwrap();
            tick(&tasks);
        };
        run("preview");
        fs::write(&source, "modified").unwrap();
        run("sync");
        assert!(!target.exists());
        assert_eq!(tasks.lock().unwrap().counts(), (0, 0));
        run("preview");
        run("sync");
        assert_eq!(fs::read_to_string(&target).unwrap(), "modified");
        assert_eq!(tasks.lock().unwrap().counts(), (1, 0));
        drop(tasks);
        let tasks = Tasks::open(data).unwrap();
        assert_eq!(tasks.counts(), (1, 0));
        assert!(tasks.items[&id].watcher.is_some());
    }

    #[test]
    fn editing_automatic_tasks_respects_pauses_and_endpoint_changes() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let mut job = test_job(root.path(), "test");
        job.sync_mode = SyncMode::Automatic;
        let mut tasks = Tasks::open(data.clone()).unwrap();
        let id = tasks.save(None, job.clone(), None).unwrap();
        let tasks = Mutex::new(tasks);
        tick(&tasks);
        tasks.lock().unwrap().action(id, "sync").unwrap();
        tick(&tasks);
        let mut tasks = tasks.into_inner().unwrap();
        let changed = tasks.items[&id].changed.clone();
        *changed.lock().unwrap() = Some(Instant::now());
        job.minutes = 5;
        tasks
            .save(Some(id), job.clone(), Some(SyncMode::Automatic))
            .unwrap();
        assert_eq!(tasks.counts(), (1, 0));
        assert!(tasks.items[&id].watcher.is_some());
        assert!(Arc::ptr_eq(&changed, &tasks.items[&id].changed));
        tasks.all("pause");
        assert!(tasks
            .save(Some(id), job.clone(), Some(SyncMode::Automatic))
            .is_err());
        drop(tasks);

        let mut tasks = Tasks::open(data.clone()).unwrap();
        assert_eq!(tasks.list()[0].job.sync_mode, SyncMode::Paused);
        assert_eq!(tasks.counts(), (0, 0));
        tasks
            .save(Some(id), job.clone(), Some(SyncMode::Paused))
            .unwrap();
        assert_eq!(tasks.counts(), (1, 0));
        job.other = test_job(root.path(), "换位置").other;
        tasks
            .save(Some(id), job, Some(SyncMode::Automatic))
            .unwrap();
        assert!(!tasks.list()[0].initialized);
        assert_eq!(tasks.counts(), (0, 1));
        assert!(tasks.next().unwrap().action == Action::Preview);
        drop(tasks);
        assert_eq!(Tasks::open(data).unwrap().counts(), (0, 0));
    }

    #[test]
    fn manual_gate_restart_watch_and_pause() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let job = test_job(root.path(), "test");
        let local = PathBuf::from(&job.local);
        let other = PathBuf::from(&job.other);
        fs::write(local.join("file"), "old").unwrap();
        let mut tasks = Tasks::open(data.clone()).unwrap();
        let id = tasks.save(None, job.clone(), None).unwrap();
        assert!(tasks.save(None, job, None).is_err());
        assert!(tasks.action(id, "start").is_err());
        assert!(tasks.action(id, "sync").is_err());
        tasks.all("now");
        assert!(tasks.next().is_none());
        tasks.action(id, "preview").unwrap();
        let tasks = Mutex::new(tasks);
        tick(&tasks);
        assert!(!other.join("file").exists());
        tasks.lock().unwrap().action(id, "sync").unwrap();
        tick(&tasks);
        assert!(other.join("file").exists());
        tasks.lock().unwrap().action(id, "start").unwrap();
        drop(tasks);
        let mut tasks = Tasks::open(data.clone()).unwrap();
        assert_eq!(tasks.counts(), (1, 0));
        fs::write(other.join("file"), "changed").unwrap();
        let changed = tasks.items[&id].changed.clone();
        for _attempt in 0..100 {
            if changed.lock().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(changed.lock().unwrap().is_some());
        assert!(tasks.next().is_none());
        *changed.lock().unwrap() = Some(Instant::now() - Duration::from_secs(4));
        let tasks = Mutex::new(tasks);
        tick(&tasks);
        assert_eq!(fs::read(local.join("file")).unwrap(), b"changed");
        let mut tasks = tasks.into_inner().unwrap();
        assert_eq!(tasks.logs().unwrap()[0].label, "自动同步 · test");
        tasks.items.get_mut(&id).unwrap().due = Instant::now();
        let work = tasks.next().unwrap();
        assert!(tasks.list()[0].message.starts_with("已用 "));
        tasks.all("pause");
        let result = work.run(|_| {});
        assert!(result.is_err());
        tasks.finish(id, Action::Background, result);
        assert!(!tasks.list()[0].message.starts_with("已用 "));
        drop(tasks);
        let mut tasks = Tasks::open(data).unwrap();
        assert_eq!(tasks.counts(), (0, 0));
        tasks.action(id, "remove").unwrap();
        assert!(tasks.list().is_empty());
        assert!(other.join("file").exists());
    }
}
