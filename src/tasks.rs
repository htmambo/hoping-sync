use crate::bidirectional::{synchronize, Baseline, Report, SyncJob};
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

#[derive(Clone, Copy, PartialEq)]
enum Action {
    Preview,
    Apply,
    Background,
}

struct Task {
    status: Status,
    started: Option<Instant>,
    preview: Option<(Instant, Baseline)>,
    queued: Option<Action>,
    cancel: Arc<AtomicBool>,
    due: Instant,
    changed: Arc<Mutex<Option<Instant>>>,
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
            watcher: None,
        }
    }

    fn schedule(&mut self) {
        self.due = Instant::now() + Duration::from_secs(self.status.job.minutes as u64 * 60);
    }

    fn listen(&mut self) -> Result<()> {
        let job = &self.status.job;
        if !job.watch || self.watcher.is_some() {
            return Ok(());
        }
        let changed = self.changed.clone();
        let mut watcher =
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                if !event.is_ok_and(|event| event.kind.is_access()) {
                    *changed.lock().unwrap() = Some(Instant::now());
                }
            })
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
    preview: Option<(Instant, Baseline)>,
    data: PathBuf,
}

impl Work {
    fn run(self, progress: impl FnMut(String)) -> Result<(Option<Baseline>, Report)> {
        self.job.validate(&self.data)?;
        if self.action == Action::Apply
            && !self
                .preview
                .as_ref()
                .is_some_and(|(stamp, _)| stamp.elapsed() < Duration::from_secs(600))
        {
            return Err("请重新预览（有效期 10 分钟）".into());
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
        let (snapshot, report) = synchronize(
            &self.job,
            previous.as_ref(),
            self.preview.as_ref().map(|pair| &pair.1),
            self.action == Action::Preview,
            self.action == Action::Background,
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
        db.execute_batch("CREATE TABLE IF NOT EXISTS tasks(
            id INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0,
            created INTEGER NOT NULL, updated INTEGER NOT NULL, baseline TEXT, report TEXT,
            message TEXT NOT NULL DEFAULT '请先预览');").map_err(error)?;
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
                if task.status.enabled {
                    if let Err(err) = task.listen() {
                        task.status.enabled = false;
                        task.status.message = format!("监听失败，已暂停：{err}");
                    }
                    task.schedule();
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

    pub fn save(&mut self, job: SyncJob) -> Result<i64> {
        job.validate(&self.data)?;
        if self.quitting {
            return Err("正在退出".into());
        }
        for item in self.items.values() {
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
        self.db
            .execute(
                "INSERT INTO tasks(job,created,updated) VALUES(?1,?2,?2)",
                params![serde_json::to_string(&job).map_err(error)?, updated],
            )
            .map_err(error)?;
        let id = self.db.last_insert_rowid();
        self.items.insert(
            id,
            Task::new(Status {
                id,
                job,
                updated,
                busy: false,
                previewed: false,
                enabled: false,
                initialized: false,
                message: "请先预览".into(),
                report: None,
            }),
        );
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
            "start" if task.status.initialized && !task.status.previewed => {
                task.listen()?;
                self.db
                    .execute("UPDATE tasks SET enabled=1 WHERE id=?1", [id])
                    .map_err(error)?;
                task.status.enabled = true;
                task.schedule();
            }
            "now" if task.status.enabled => task.enqueue(Action::Background),
            "pause" => {
                task.cancel.store(true, Ordering::Relaxed);
                task.watcher = None;
                task.clear_preview();
                task.status.enabled = false;
                if task.queued.take().is_some() {
                    task.status.busy = false;
                }
                task.status.message = if task.status.busy {
                    "正在停止…"
                } else {
                    "已暂停"
                }
                .into();
                self.db
                    .execute("UPDATE tasks SET enabled=0 WHERE id=?1", [id])
                    .map_err(error)?;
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
        })
    }

    fn finish(&mut self, id: i64, result: Result<(Option<Baseline>, Report)>) {
        let task = self.items.get_mut(&id).unwrap();
        task.started = None;
        task.status.busy = false;
        task.status.updated = now();
        task.schedule();
        match result {
            Ok((preview, report)) => {
                task.status.report = Some(report);
                if let Some(snapshot) = preview {
                    task.status.previewed = true;
                    task.preview = Some((Instant::now(), snapshot));
                    task.status.message = "预览完成，尚未写入".into();
                } else {
                    task.status.initialized = true;
                    task.status.message = "同步完成".into();
                }
            }
            Err(err) => {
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
        let result = work.run(|message| {
            let mut tasks = tasks.lock().unwrap();
            let task = tasks.items.get_mut(&id).unwrap();
            if !task.cancel.load(Ordering::Relaxed) {
                task.status.message = message;
            }
        });
        tasks.lock().unwrap().finish(id, result);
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
            device: "test-pc".into(),
            local: local.display().to_string(),
            other: other.display().to_string(),
            nas: false,
            host: String::new(),
            user: String::new(),
            port: 22,
            delete_propagation: false,
            minutes: 10,
            watch: true,
        }
    }

    #[test]
    fn tray_prioritizes_running_work_and_removes_finished_rows() {
        let root = tempfile::tempdir().unwrap();
        let mut tasks = Tasks::open(root.path().join("data")).unwrap();
        assert!(tasks.tray_rows().is_empty());
        for index in 1..=6 {
            let id = tasks
                .save(test_job(root.path(), &index.to_string()))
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
        tasks.finish(6, Ok((None, Report::default())));
        assert_eq!(tasks.tray_rows().len(), 4);
        tasks.manual = Some("↓ 下载 · A&B\n相册".into());
        assert_eq!(tasks.counts(), (0, 5));
        assert_eq!(tasks.tray_rows()[0], "↓ 下载 · A&&B 相册");
        tasks.manual = None;
        tasks.all("pause");
        assert!(tasks.tray_rows().is_empty());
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
        let id = tasks.save(job.clone()).unwrap();
        assert!(tasks.save(job).is_err());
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
        tasks.items.get_mut(&id).unwrap().due = Instant::now();
        let work = tasks.next().unwrap();
        assert!(tasks.list()[0].message.starts_with("已用 "));
        tasks.all("pause");
        let result = work.run(|_| {});
        assert!(result.is_err());
        tasks.finish(id, result);
        assert!(!tasks.list()[0].message.starts_with("已用 "));
        drop(tasks);
        let mut tasks = Tasks::open(data).unwrap();
        assert_eq!(tasks.counts(), (0, 0));
        tasks.action(id, "remove").unwrap();
        assert!(tasks.list().is_empty());
        assert!(other.join("file").exists());
    }
}
