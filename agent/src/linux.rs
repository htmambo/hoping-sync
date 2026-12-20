use hoping_sync_agent::{reserved, Changes, Filters, Rules, MAX_PATHS};
use notify::{Config, RecommendedWatcher, RecursiveMode, Watcher};
use rusqlite::{Connection, OpenFlags};
use std::{
    env,
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};
use walkdir::WalkDir;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Root {
    path: PathBuf,
    identity: String,
    db: PathBuf,
}

fn identity(path: &Path) -> io::Result<String> {
    let meta = path.symlink_metadata()?;
    Ok(format!("{}:{}", meta.dev(), meta.ino()))
}

impl Root {
    fn open(path: &str) -> Result<Self> {
        let path = PathBuf::from(path);
        if !path.is_dir() || path.parent().is_none() || path.canonicalize()? != path {
            return Err("请指定同步目录的真实绝对路径".into());
        }
        let identity = identity(&path)?;
        let state = env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .unwrap_or(PathBuf::from(env::var_os("HOME").ok_or("缺少 HOME")?).join(".local/state"))
            .join("hoping-sync-agent");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&state)?;
        let db = state.join(format!("{identity}.sqlite3"));
        Ok(Self { path, identity, db })
    }

    fn check(&self) -> Result<()> {
        if identity(&self.path)? != self.identity || self.path.canonicalize()? != self.path {
            return Err("监听目录已被替换，请检查挂载并重启 Agent".into());
        }
        Ok(())
    }

    fn watch(&self) -> Result<()> {
        let executable = env::current_exe()?;
        let binary = identity(&executable)?;
        let instance = File::create(self.db.with_extension("instance"))?;
        instance.try_lock().map_err(|_| "该目录已有 Agent 实例")?;
        let mut db = Connection::open(&self.db)?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS changes(seq INTEGER PRIMARY KEY, path TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS epoch(id TEXT, root TEXT);",
        )?;
        let pending = Arc::new((Mutex::new(Changes::default()), Condvar::new()));
        let queue = pending.clone();
        let root = self.path.clone();
        let mut watcher = RecommendedWatcher::new(
            move |event| {
                if queue.0.lock().unwrap().record(&root, event) {
                    queue.1.notify_one();
                }
            },
            Config::default().with_follow_symlinks(false),
        )?;
        watcher.watch(&self.path, RecursiveMode::Recursive)?;
        self.check()?;
        // The first query after any interruption must reconcile the gap.
        let tx = db.transaction()?;
        tx.execute_batch("DELETE FROM changes; DELETE FROM epoch;")?;
        tx.execute(
            "INSERT INTO epoch VALUES(lower(hex(randomblob(16))), ?1)",
            [self.path.to_str().unwrap()],
        )?;
        tx.commit()?;
        let mut ready = File::create(self.db.with_extension("ready"))?;
        ready.write_all(binary.as_bytes())?;
        ready.lock()?;
        eprintln!("正在监听 {}", self.path.display());
        loop {
            let guard = pending.0.lock().unwrap();
            let (mut guard, _) = pending
                .1
                .wait_timeout_while(guard, Duration::from_secs(2), |p| {
                    p.paths.is_empty() && !p.rescan
                })
                .unwrap();
            let batch = std::mem::take(&mut *guard);
            drop(guard);
            // An atomic upgrade replaces the executable. Release this root's locks
            // so the next query can start the new watcher with a fresh epoch.
            if identity(&executable).ok().as_ref() != Some(&binary) {
                return Ok(());
            }
            self.check()?;
            if batch.rescan {
                return Err("监听中断或事件溢出，请重启 Agent 重新建立监听".into());
            }
            if batch.paths.is_empty() {
                continue;
            }
            let tx = db.transaction()?;
            {
                let mut insert = tx.prepare("INSERT INTO changes(path) VALUES(?1)")?;
                for path in batch.roots() {
                    insert.execute([path])?;
                }
            }
            tx.execute(
                "DELETE FROM changes WHERE seq <= (SELECT max(seq) FROM changes) - ?1",
                [MAX_PATHS as i64],
            )?;
            tx.commit()?;
        }
    }

    fn locked(&self, extension: &str) -> io::Result<bool> {
        let file = match File::open(self.db.with_extension(extension)) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        };
        match file.try_lock_shared() {
            Err(fs::TryLockError::WouldBlock) => Ok(true),
            Ok(()) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    fn ensure_running(&self) -> Result<()> {
        let executable = env::current_exe()?;
        let binary = identity(&executable)?;
        let log = self.db.with_extension("log");
        let mut child: Option<std::process::Child> = None;
        let start = Instant::now();
        loop {
            if self.locked("ready")?
                && fs::read_to_string(self.db.with_extension("ready"))? == binary
            {
                return Ok(());
            }
            if start.elapsed() > Duration::from_secs(120) {
                return Err(format!("等待 Agent 监听超时，请查看 {}", log.display()).into());
            }
            if let Some(process) = &mut child {
                if process.try_wait()?.is_some() {
                    let reason = fs::read_to_string(&log).unwrap_or_default();
                    return Err(
                        format!("启动 Agent 失败：{} ({})", reason.trim(), log.display()).into(),
                    );
                }
            } else if !self.locked("instance")? {
                child = Some(
                    Command::new("setsid")
                        .arg(&executable)
                        .arg("watch")
                        .arg(&self.path)
                        .current_dir("/")
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(File::create(&log)?)
                        .spawn()?,
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn changes(&self, cursor: &str, filters: Filters) -> Result<()> {
        let rules = filters.compile()?;
        self.ensure_running()?;
        let mut db = Connection::open_with_flags(&self.db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tx = db.transaction()?;
        let epoch: String = tx.query_row(
            "SELECT id FROM epoch WHERE root=?1",
            [self.path.to_str().unwrap()],
            |r| r.get(0),
        )?;
        let latest: i64 =
            tx.query_row("SELECT coalesce(max(seq),0) FROM changes", [], |r| r.get(0))?;
        let since = cursor
            .split_once(':')
            .filter(|(id, _)| *id == epoch)
            .and_then(|(_, seq)| seq.parse::<i64>().ok())
            .filter(|n| ((latest - MAX_PATHS as i64).max(0)..=latest).contains(n));
        let mut dirty = Changes::default();
        if let Some(seq) = since {
            let mut query = tx.prepare("SELECT path FROM changes WHERE seq > ?1")?;
            for name in query.query_map([seq], |row| row.get::<_, String>(0))? {
                dirty.paths.insert(name?);
            }
        }
        tx.commit()?;
        let mut output = io::BufWriter::new(io::stdout().lock());
        write!(output, "{epoch}:{latest}\0")?;
        if since.is_some() {
            write!(output, "delta\0")?;
            for name in dirty.roots() {
                if rules.excludes_path(name) {
                    continue;
                }
                write!(output, "reset\0{name}\0")?;
                self.scan(name, &rules, &mut output)?;
            }
        } else {
            write!(output, "full\0")?;
            self.scan("", &rules, &mut output)?;
        }
        self.check()?;
        output.flush()?;
        Ok(())
    }

    fn scan(&self, name: &str, rules: &Rules, out: &mut impl Write) -> Result<()> {
        let mut start = self.path.clone();
        let device = self.path.metadata()?.dev();
        if !name.is_empty() {
            for part in name.split('/') {
                if reserved(part) {
                    return Err("无效的变更路径".into());
                }
                start.push(part);
                match start.symlink_metadata() {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(e) => return Err(e.into()),
                    Ok(m) if m.is_symlink() || m.dev() != device => {
                        return Err("拒绝链接或跨设备目录".into())
                    }
                    _ => (),
                }
            }
        }
        for entry in WalkDir::new(start)
            .follow_root_links(false)
            .into_iter()
            .filter_entry(|e| {
                e.path() == self.path
                    || !rules.excludes(&e.file_name().to_string_lossy(), e.file_type().is_dir())
            })
        {
            let entry = entry?;
            let relative = entry
                .path()
                .strip_prefix(&self.path)?
                .to_str()
                .ok_or("文件名不是 UTF-8")?;
            if relative.is_empty() {
                continue;
            }
            let m = entry.metadata()?;
            if m.dev() != device || (!m.is_file() && !m.is_dir()) {
                return Err(format!("拒绝链接、跨设备目录或特殊文件：{relative}").into());
            }
            let kind = if m.is_dir() { "d" } else { "f" };
            write!(
                out,
                "{kind}\0{relative}\0{}\0{}\0{}:{}:{}:{}:{}\0",
                m.dev(),
                m.len(),
                m.ino(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec()
            )?;
        }
        Ok(())
    }
}

pub fn run() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [op] if op == "--version" => {
            println!(
                "hoping-sync-agent {} {}",
                env!("CARGO_PKG_VERSION"),
                hoping_sync_agent::PROTOCOL
            );
            Ok(())
        }
        [op, path] if op == "watch" => Root::open(path)?.watch(),
        [op, path, cursor] if op == "changes" => {
            Root::open(path)?.changes(cursor, Filters::default())
        }
        [op, path, cursor, filters] if op == "changes" => {
            Root::open(path)?.changes(cursor, serde_json::from_str(filters)?)
        }
        _ => Err("用法：hoping-sync-agent watch /同步目录 或 changes /同步目录 序号".into()),
    }
}
