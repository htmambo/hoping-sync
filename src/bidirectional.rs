use crate::sync::{directory, endpoint};
use hoping_sync_agent::{Changes, Filters};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

mod local;
mod transport;
use transport::{CommitPlan, Peer, Remote, StageUpdate};
use unicode_normalization::UnicodeNormalization;

#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, String>;

fn hex_digest(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(output, "{byte:02x}").unwrap();
    }
    output
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SyncMode {
    #[default]
    Manual,
    Automatic,
    Paused,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SyncJob {
    pub name: String,
    #[serde(default)]
    pub filters: Filters,
    #[serde(default)]
    pub sync_mode: SyncMode,
    #[serde(default = "device_name")]
    pub device: String,
    pub local: String,
    pub other: String,
    pub nas: bool,
    pub user: String,
    pub host: String,
    pub port: u16,
    pub delete_propagation: bool,
    pub watch: bool,
    #[serde(default)]
    pub pack_small_files: bool,
    #[serde(default)]
    pub chunk_large_files: bool,
    pub minutes: u32,
    #[serde(default = "daily")]
    pub audit_hours: u32,
}

fn daily() -> u32 {
    24
}

pub(crate) fn device_name() -> String {
    let hostname = hostname::get()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let device: String = hostname
        .trim()
        .chars()
        .filter(|item| item.is_alphanumeric() || matches!(item, '-' | '_'))
        .take(32)
        .collect();
    if device.is_empty() {
        "Computer".into()
    } else {
        device
    }
}

fn conflict_name(
    path: &str,
    device: &str,
    file: &FileState,
    reserved: &mut BTreeSet<String>,
) -> String {
    let original = Path::new(path);
    let stem = original.file_stem().unwrap().to_str().unwrap();
    let extension = original
        .extension()
        .and_then(|part| part.to_str())
        .filter(|part| part.len() <= 32)
        .map(|part| format!(".{part}"))
        .unwrap_or_default();
    for number in 1.. {
        let suffix = if number == 1 {
            String::new()
        } else {
            format!("-{number}")
        };
        let label = format!("（冲突-{device}-{}{suffix}）{extension}", &file.hash[..10]);
        let prefix = &stem[..stem.floor_char_boundary(255 - label.len())];
        let name = format!(
            "{}{prefix}{label}",
            path.rsplit_once('/')
                .map_or(String::new(), |(folder, _)| format!("{folder}/"))
        );
        if reserved.insert(name.clone()) {
            return name;
        }
    }
    unreachable!()
}

impl SyncJob {
    #[allow(dead_code)]
    pub fn same_endpoints(&self, other: &Self) -> bool {
        self.local == other.local
            && self.other == other.other
            && self.nas == other.nas
            && (!self.nas
                || (self.host == other.host && self.port == other.port && self.user == other.user))
    }

    pub fn validate(&self, data: &Path) -> Result<()> {
        self.filters.compile()?;
        if self.device.is_empty()
            || self.device.chars().count() > 32
            || !self
                .device
                .chars()
                .all(|item| item.is_alphanumeric() || matches!(item, '-' | '_'))
        {
            return Err("设备名限 1–32 位文字、数字、短横线或下划线".into());
        }
        if self.name.trim().is_empty() || !(1..=1440).contains(&self.minutes) {
            return Err("请输入任务名和 1–1440 分钟的间隔".into());
        }
        let local = directory(&self.local)?;
        let overlaps = |path: &Path| data.starts_with(path) || path.starts_with(data);
        if overlaps(&local) {
            return Err("不能同步应用数据目录或其上级目录".into());
        }
        if self.nas {
            if !(1..=720).contains(&self.audit_hours) {
                return Err("完整核对周期须为 1–720 小时".into());
            }
            endpoint(&self.host, &self.user, self.port, &self.other)?;
        } else {
            if self.pack_small_files || self.chunk_large_files {
                return Err("打包和分块加速仅支持 NAS 任务".into());
            }
            let other = directory(&self.other)?;
            if overlaps(&other) || other.starts_with(&local) || local.starts_with(&other) {
                return Err("同步目录不能重叠或包含应用数据".into());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FileState {
    hash: String,
    size: u64,
    #[serde(default)]
    stamp: String,
}

impl PartialEq for FileState {
    fn eq(&self, other: &Self) -> bool {
        self.size == other.size && self.hash == other.hash
    }
}

// The Agent and Unix client stamp is inode:mtime_sec:mtime_nsec:ctime_sec:ctime_nsec.
fn stamp_time(stamp: &str) -> Result<i128> {
    let mut parts = stamp.split(':').skip(1);
    let mut number = || {
        parts
            .next()
            .and_then(|part| part.parse::<i128>().ok())
            .ok_or("无效的文件时间戳")
    };
    let seconds = number()?;
    let nanos = number()?;
    if i64::try_from(seconds).is_err() || !(0..1_000_000_000).contains(&nanos) {
        return Err("无效的文件时间戳".into());
    }
    Ok(seconds * 1_000_000_000 + nanos)
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    identity: String,
    #[serde(default)]
    filters: Filters,
    // The last common content survives a temporary truncation. The live
    // snapshot still needs the zero size for incremental scans on either side.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    before_empty: BTreeMap<String, FileState>,
    files: BTreeMap<String, FileState>,
    #[serde(default)]
    folders: BTreeSet<String>,
    // Only needed between a full manual preview and its confirmation.
    #[serde(skip)]
    modified: BTreeMap<String, i128>,
    #[serde(default)]
    cursor: String,
    #[serde(default)]
    last_full: u64,
}

impl PartialEq for Snapshot {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.files == other.files
            && self.folders == other.folders
    }
}

impl Snapshot {
    fn reset_path(&mut self, name: &str) {
        self.files.remove(name);
        self.folders.remove(name);
        let prefix = format!("{name}/");
        let children: Vec<_> = self
            .files
            .range(prefix.clone()..)
            .take_while(|(path, _)| path.starts_with(&prefix))
            .map(|(p, _)| p.clone())
            .collect();
        for path in children {
            self.files.remove(&path);
        }
        let dirs: Vec<_> = self
            .folders
            .range(prefix.clone()..)
            .take_while(|path| path.starts_with(&prefix))
            .cloned()
            .collect();
        for path in dirs {
            self.folders.remove(&path);
        }
    }

    fn add_parents(&mut self, path: &str) {
        for (i, _) in path.match_indices('/') {
            self.folders.insert(path[..i].to_owned());
        }
    }
}

pub type Baseline = [Snapshot; 2];

fn check_names(snapshots: &Baseline) -> Result<()> {
    let mut names = BTreeMap::new();
    for snapshot in snapshots {
        for path in snapshot.files.keys().chain(&snapshot.folders) {
            for part in path.split('/') {
                if hoping_sync_agent::reserved(part)
                    || part.contains(['\\', ':'])
                    || part.chars().any(char::is_control)
                {
                    return Err(format!("无法跨平台同步此路径：{path}"));
                }
                #[cfg(windows)]
                {
                    let stem = part.split('.').next().unwrap().to_uppercase();
                    if part.contains(['<', '>', '"', '|', '?', '*'])
                        || part.ends_with(['.', ' '])
                        || matches!(stem.as_str(), "AUX" | "PRN" | "NUL" | "CON")
                        || ((stem.starts_with("COM") || stem.starts_with("LPT"))
                            && stem.len() == 4
                            && stem.as_bytes()[3].is_ascii_digit())
                    {
                        return Err(format!("Windows 不支持该路径：{path}"));
                    }
                }
            }
            let normalized = path.nfc().collect::<String>().to_lowercase();
            if let Some(other) = names.insert(normalized, path) {
                if other != path {
                    return Err(format!("大小写或字符规范化冲突：{path} 与 {other}"));
                }
            }
        }
    }
    Ok(())
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
pub struct Report {
    uploaded: usize,
    downloaded: usize,
    conflicts: usize,
    protected_deletions: usize,
    recycled: usize,
    #[serde(default)]
    planned_dirs: usize,
    #[serde(default)]
    removed_dirs: usize,
    #[serde(default)]
    corrected_times: usize,
    bytes: u64,
    messages: Vec<String>,
    #[serde(skip)]
    pub checkpoint: Option<Checkpoint>,
}

impl Report {
    #[allow(dead_code)]
    pub fn idle(checkpoint: Checkpoint) -> Self {
        Self {
            checkpoint: Some(checkpoint),
            messages: vec!["本机增量核对 · NAS 增量核对 · 无变更".into()],
            ..Default::default()
        }
    }

    pub fn summary(&self) -> String {
        let mode = if self.checkpoint.is_some() {
            format!("{} · ", self.messages[0])
        } else {
            String::new()
        };
        let mut summary = format!(
            "{mode}本机 → 对端 {} · 对端 → 本机 {} · 冲突 {} · 保护删除 {} · 回收 {}",
            self.uploaded, self.downloaded, self.conflicts, self.protected_deletions, self.recycled
        );
        if self.planned_dirs > 0 {
            summary.push_str(&format!(" · 待检查空目录 {}", self.planned_dirs));
        }
        if self.removed_dirs > 0 {
            summary.push_str(&format!(" · 清理空目录 {}", self.removed_dirs));
        }
        if self.corrected_times > 0 {
            summary.push_str(&format!(" · 校正 NAS 修改时间 {}", self.corrected_times));
        }
        summary
    }

    fn log(&mut self, text: String) {
        if self.messages.len() < 500 {
            self.messages.push(text);
        } else if self.messages.len() == 500 {
            self.messages
                .push("仅显示前 500 条，操作作用于全部项目".into());
        }
    }
}

fn check(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Relaxed) {
        Err("已停止，已完成的文件保留".into())
    } else {
        Ok(())
    }
}

struct ScanProgress<'a> {
    cancel: &'a AtomicBool,
    report: &'a mut dyn FnMut(String),
    phase: &'static str,
    side: &'static str,
    entries: usize,
    last: Option<Instant>,
    local_changes: Option<&'a Changes>,
    cursor: &'a str,
    now: u64,
    remote_delta: bool,
    track_times: bool,
    filters: Filters,
}

impl<'a> ScanProgress<'a> {
    fn new(cancel: &'a AtomicBool, preview: bool, report: &'a mut dyn FnMut(String)) -> Self {
        Self {
            cancel,
            report,
            phase: if preview {
                "只读扫描中"
            } else {
                "扫描中"
            },
            side: "本机",
            entries: 0,
            last: None,
            local_changes: None,
            cursor: "-",
            now: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            remote_delta: false,
            track_times: false,
            filters: Filters::default(),
        }
    }

    fn begin(&mut self, side: &'static str, path: &str) {
        self.side = side;
        self.entries = 0;
        self.last = None;
        let action = if side == "NAS" {
            "正在连接"
        } else {
            "打开目录"
        };
        (self.report)(format!("{} · {side} · {action}\n{path}", self.phase));
    }

    fn due(&mut self, force: bool) -> bool {
        if !force
            && self
                .last
                .is_some_and(|last| last.elapsed() < Duration::from_millis(300))
        {
            return false;
        }
        self.last = Some(Instant::now());
        true
    }

    fn entry(&mut self, path: &str) {
        self.entries += 1;
        if self.due(false) {
            (self.report)(format!(
                "{} · {} · 第 {} 项\n{path}",
                self.phase, self.side, self.entries
            ));
        }
    }
}

struct DigestProgress {
    started: Instant,
    files: usize,
    bytes: u64,
    done: u64,
}

impl DigestProgress {
    fn new(files: usize, bytes: u64) -> Self {
        Self {
            started: Instant::now(),
            files,
            bytes,
            done: 0,
        }
    }

    fn estimate(&self, elapsed: Duration) -> String {
        if self.done == 0 || self.done >= self.bytes || elapsed < Duration::from_secs(1) {
            return String::new();
        }
        let seconds = (elapsed.as_secs_f64() * (self.bytes - self.done) as f64 / self.done as f64)
            .ceil() as u64;
        let remaining = match seconds {
            0..60 => format!("{seconds} 秒"),
            60..3600 => format!("{} 分 {} 秒", seconds / 60, seconds % 60),
            _ => format!("{} 小时 {} 分", seconds / 3600, seconds / 60 % 60),
        };
        format!(" · 本阶段预计还需 {remaining}")
    }

    fn update(&self, scan: &mut ScanProgress<'_>, path: &str, index: usize, force: bool) {
        if !scan.due(force) {
            return;
        }
        let estimate = self.estimate(self.started.elapsed());
        (scan.report)(format!(
            "{} · {} · 计算摘要 {index}/{}{estimate}\n{path}",
            scan.phase, scan.side, self.files
        ));
    }
}

#[derive(Clone, Debug)]
pub struct Checkpoint {
    local: String,
    remote: String,
    cursor: String,
    last_full: u64,
}

pub struct Poll {
    remote: Remote,
    delta: bool,
}

fn within_audit(now: u64, last_full: u64, job: &SyncJob) -> bool {
    now.checked_sub(last_full)
        .is_some_and(|s| s < u64::from(job.audit_hours) * 3600)
}

impl Checkpoint {
    // Only retained for this watcher session. A restart always rescans the local root.
    pub fn poll(
        &self,
        job: &SyncJob,
        cancel: &AtomicBool,
        progress: &mut dyn FnMut(String),
    ) -> Result<Option<Poll>> {
        check(cancel)?;
        let mut scan = ScanProgress::new(cancel, false, progress);
        scan.filters = job.filters.clone();
        if !within_audit(scan.now, self.last_full, job) {
            return Ok(None);
        }
        let meta = Path::new(&job.local)
            .symlink_metadata()
            .map_err(|err| err.to_string())?;
        if local::identity(&meta)? != self.local {
            return Err("本机目录标识已变化，请检查挂载".into());
        }
        scan.cursor = &self.cursor;
        scan.begin("NAS", &job.other);
        let remote = Remote::connect(job, true, Some(&self.remote), &mut scan)?;
        Ok(Some(Poll {
            remote,
            delta: scan.remote_delta,
        }))
    }
}

impl Poll {
    pub fn idle(&mut self, checkpoint: &Checkpoint) -> Result<bool> {
        self.remote.idle(self.delta, &checkpoint.cursor)
    }
}

pub enum Run<'a> {
    Preview,
    Apply,
    Background(&'a Changes, Option<Box<Poll>>),
}

fn include_parents(dirs: &mut BTreeSet<String>, path: &str) {
    for (end, _) in path.rmatch_indices('/') {
        if !dirs.insert(path[..end].to_owned()) {
            break;
        }
    }
}

const LOCAL_TRANSFER_FILE_LIMIT: usize = 128;
const LOCAL_TRANSFER_BYTE_LIMIT: u64 = 128 * 1024 * 1024;
const NAS_TRANSFER_FILE_LIMIT: usize = 64;
const NAS_TRANSFER_BYTE_LIMIT: u64 = 32 * 1024 * 1024;

fn transfer_batch_end(paths: &[String], snapshot: &Snapshot, start: usize, nas: bool) -> usize {
    let (file_limit, byte_limit) = if nas {
        (NAS_TRANSFER_FILE_LIMIT, NAS_TRANSFER_BYTE_LIMIT)
    } else {
        (LOCAL_TRANSFER_FILE_LIMIT, LOCAL_TRANSFER_BYTE_LIMIT)
    };
    let mut end = start;
    let mut bytes = 0u64;
    while end < paths.len() {
        let size = snapshot.files[&paths[end]].size;
        if end > start && (end - start >= file_limit || bytes.saturating_add(size) > byte_limit) {
            break;
        }
        bytes = bytes.saturating_add(size);
        end += 1;
    }
    end
}

fn artifact_id(paths: &[String], snapshot: &Snapshot) -> String {
    let mut digest = Sha256::new();
    for path in paths {
        digest.update(path.as_bytes());
        digest.update([0]);
        digest.update(snapshot.files[path].hash.as_bytes());
        digest.update([0]);
    }
    hex_digest(&digest.finalize())[..16].into()
}

fn format_amount(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;
    let bytes = bytes as f64;
    if bytes >= TIB {
        format!("{:.1} TiB", bytes / TIB)
    } else if bytes >= GIB {
        format!("{:.1} GiB", bytes / GIB)
    } else if bytes >= MIB {
        format!("{:.1} MiB", bytes / MIB)
    } else if bytes >= KIB {
        format!("{:.1} KiB", bytes / KIB)
    } else {
        format!("{} B", bytes as u64)
    }
}

fn format_clock(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds >= 3600 {
        format!(
            "{}:{:02}:{:02}",
            seconds / 3600,
            seconds / 60 % 60,
            seconds % 60
        )
    } else {
        format!("{:02}:{:02}", seconds / 60, seconds % 60)
    }
}

pub fn synchronize(
    job: &SyncJob,
    previous: Option<&Baseline>,
    preview: Option<&Baseline>,
    run: Run<'_>,
    cancel: &AtomicBool,
    mut progress: impl FnMut(String),
) -> Result<(Baseline, Report)> {
    check(cancel)?;
    let dry_run = matches!(run, Run::Preview);
    let background = matches!(run, Run::Background(..));
    let cached = |index: usize| {
        previous
            .map(|base| &base[index])
            .or_else(|| preview.map(|base| &base[index]))
    };
    let mut scan = ScanProgress::new(cancel, dry_run, &mut progress);
    scan.filters = job.filters.clone();
    scan.track_times = job.nas && !background;
    if let (Run::Background(changes, _), Some(base)) = (&run, previous) {
        let filters = base.iter().all(|snapshot| snapshot.filters == job.filters);
        let incremental = filters
            && if job.nas {
                let remote = &base[1];
                !remote.cursor.is_empty() && within_audit(scan.now, remote.last_full, job)
            } else {
                job.watch
            };
        if incremental {
            if job.nas {
                scan.cursor = &base[1].cursor;
            }
            if !changes.rescan {
                scan.local_changes = Some(changes);
            }
        }
    }
    scan.begin(if job.nas { "NAS" } else { "对端" }, &job.other);
    let (right, other) = if let Run::Background(_, Some(mut poll)) = run {
        scan.remote_delta = poll.delta;
        let snapshot = poll.remote.snapshot(cached(1), &mut scan)?;
        (Peer::Nas(poll.remote), snapshot)
    } else {
        Peer::open(
            &job.other,
            job.nas.then_some(job),
            background,
            cached(1),
            &mut scan,
        )?
    };
    check(cancel)?;
    scan.begin("本机", &job.local);
    let (left, local) = Peer::open(&job.local, None, background, cached(0), &mut scan)?;
    let remote_delta = scan.remote_delta;
    let local_delta = scan.local_changes.is_some();
    (scan.report)(format!(
        "比对中 · 本机 {} 项 · {} {} 项",
        local.files.len() + local.folders.len(),
        if job.nas { "NAS" } else { "对端" },
        other.files.len() + other.folders.len()
    ));
    if let Some(path) = local
        .files
        .keys()
        .find(|path| other.folders.contains(*path))
        .or_else(|| {
            other
                .files
                .keys()
                .find(|path| local.folders.contains(*path))
        })
    {
        return Err(format!("文件与目录同名，请先处理：{path}"));
    }
    let mut current = [local, other];
    for snapshot in &mut current {
        snapshot.filters = job.filters.clone();
        snapshot.before_empty.clear();
    }
    let mut peers = [left, right];
    for side in 0..2 {
        let required = current[side]
            .files
            .keys()
            .filter(|path| {
                current[1 - side].files.contains_key(*path)
                    || previous.is_some_and(|old| old[side].files.contains_key(*path))
            })
            .cloned()
            .collect::<Vec<_>>();
        scan.side = if side == 0 {
            "本机"
        } else if job.nas {
            "NAS"
        } else {
            "对端"
        };
        peers[side].ensure_hashes(&mut current[side], &required, &mut scan)?;
    }
    check_names(&current)?;
    if preview.is_some_and(|expected| {
        expected != &current
            || expected
                .iter()
                .zip(&current)
                .any(|(old, new)| old.modified != new.modified)
    }) {
        return Err("文件与预览不一致，请重新预览".into());
    }
    let mut transfers = [Vec::new(), Vec::new()];
    let mut recycle = Vec::new();
    let mut time_updates = Vec::new();
    let mut upload_dirs = BTreeSet::new();
    let mut forks = Vec::new();
    let mut report = Report::default();
    if job.nas {
        report.checkpoint = Some(Checkpoint {
            local: current[0].identity.clone(),
            remote: current[1].identity.clone(),
            cursor: current[1].cursor.clone(),
            last_full: current[1].last_full,
        });
        let local = if local_delta { "增量" } else { "完整" };
        let remote = if remote_delta { "增量" } else { "完整" };
        report.log(format!("本机{local}核对 · NAS {remote}核对"));
    }
    let paths: BTreeSet<_> = current
        .iter()
        .flat_map(|snapshot| snapshot.files.keys().cloned())
        .collect();
    let mut reserved = paths.clone();
    for snapshot in &current {
        reserved.extend(snapshot.folders.iter().cloned());
    }
    for path in paths {
        check(cancel)?;
        let [local, remote] = current.each_ref().map(|snapshot| snapshot.files.get(&path));
        let empty = job.filters.empty
            && [local, remote]
                .into_iter()
                .flatten()
                .any(|file| file.size == 0);
        if !empty && local == remote {
            if job.nas && !background && current[0].modified[&path] != current[1].modified[&path] {
                report.corrected_times += 1;
                report.log(format!("校正 NAS 文件修改时间：{path}"));
                time_updates.push(path);
            }
            continue;
        }
        let mut old_files =
            [0, 1].map(|index| previous.and_then(|old| old[index].files.get(&path)));
        if let Some(old) = previous.filter(|old| old[0].filters.empty) {
            if old_files.iter().flatten().any(|file| file.size == 0) {
                let common = old[0]
                    .before_empty
                    .get(&path)
                    .filter(|_| local.is_some() && remote.is_some());
                old_files = [common, common];
            }
        }
        let [old_local, old_remote] = old_files;
        // A zero-length file may be a placeholder or mid-write. Ignore the
        // entire pair so the other copy cannot be deleted or restored over it.
        if empty {
            if old_local == old_remote {
                if let Some(common) = old_local {
                    current[0].before_empty.insert(path, common.clone());
                }
            }
            continue;
        }
        let conflict = old_local != old_remote || (local != old_local && remote != old_remote);
        let side = match (local, remote) {
            (Some(file), Some(_)) if conflict => {
                report.conflicts += 1;
                let saved = conflict_name(&path, &job.device, file, &mut reserved);
                report.log(format!("冲突 · 对端保留原名，本机版本另存并上传：{saved}"));
                report.uploaded += 1;
                report.bytes += file.size;
                transfers[0].push(saved.clone());
                forks.push((path.clone(), saved));
                1
            }
            (Some(_), Some(_)) => usize::from(local == old_local),
            _ => {
                let source = usize::from(local.is_none());
                if old_local.is_some() || old_remote.is_some() {
                    if job.delete_propagation && !conflict {
                        if job.nas && source == 1 {
                            include_parents(&mut upload_dirs, &path);
                        }
                        report.recycled += 1;
                        report.log(format!(
                            "移入{}回收目录：{path}",
                            if source == 0 { "本机" } else { "对端" }
                        ));
                        if !dry_run {
                            recycle.push((source, path));
                        }
                        continue;
                    }
                    report.protected_deletions += 1;
                    report.log(format!("保护删除 · 恢复缺失文件：{path}"));
                    if conflict {
                        report.conflicts += 1;
                    }
                }
                source
            }
        };
        let file = current[side].files[&path].clone();
        let target = 1 - side;
        if side == 0 {
            report.uploaded += 1;
        } else {
            report.downloaded += 1;
        }
        report.bytes += file.size;
        let old = current[target].files.get(&path);
        report.log(format!(
            "{}{}：{path}",
            if side == 0 {
                "本机 → 对端"
            } else {
                "对端 → 本机"
            },
            if old.is_some() {
                "（更新）"
            } else {
                "（新增）"
            }
        ));
        transfers[side].push(path);
    }
    if job.nas {
        for path in &transfers[0] {
            include_parents(&mut upload_dirs, path);
        }
        if !background {
            let mut download_dirs = BTreeSet::new();
            for path in &transfers[1] {
                include_parents(&mut download_dirs, path);
            }
            for path in current[0].folders.intersection(&current[1].folders) {
                if !download_dirs.contains(path)
                    && current[0].modified[path] != current[1].modified[path]
                    && upload_dirs.insert(path.clone())
                {
                    report.corrected_times += 1;
                    report.log(format!("校正 NAS 目录修改时间：{path}"));
                }
            }
        }
    }
    if !dry_run {
        for (path, saved) in &forks {
            check(cancel)?;
            let mut file = current[0].files[path].clone();
            peers[0].fork(path, &file.hash, saved)?;
            file.stamp.clear();
            current[0].files.insert(saved.clone(), file);
        }
        for (side, paths) in transfers.iter().enumerate() {
            if side == 1 {
                for (_, saved) in &forks {
                    check(cancel)?;
                    for peer in &mut peers {
                        peer.verify(saved, &current[0].files[saved].hash)?;
                    }
                }
            }
            if paths.is_empty() {
                continue;
            }
            let [left, right] = &mut peers;
            let (from, to, direction) = if side == 0 {
                (
                    left,
                    right,
                    if job.nas {
                        "↑ 上传"
                    } else {
                        "本机 → 对端"
                    },
                )
            } else {
                (
                    right,
                    left,
                    if job.nas {
                        "↓ 下载"
                    } else {
                        "对端 → 本机"
                    },
                )
            };
            let total = paths.len();
            progress(format!(
                "{direction} · 已完成 0/{total} 个文件 · 剩余 {total}\n等待传输开始…"
            ));
            let target = 1 - side;
            let mut last: Option<Instant> = None;
            let mut start = 0;
            while start < total {
                check(cancel)?;
                let end = transfer_batch_end(paths, &current[side], start, job.nas);
                let mut digest_scan = ScanProgress::new(cancel, false, &mut progress);
                digest_scan.side = if side == 0 {
                    "本机"
                } else if job.nas {
                    "NAS"
                } else {
                    "对端"
                };
                from.ensure_hashes(&mut current[side], &paths[start..end], &mut digest_scan)?;
                drop(digest_scan);
                let batch = &paths[start..end];
                let mut small = Vec::new();
                let mut remaining = Vec::new();
                let mut accelerated = 0;
                for path in batch {
                    let size = current[side].files[path].size;
                    if job.chunk_large_files && size >= 64 * 1024 * 1024 {
                        let id = artifact_id(std::slice::from_ref(path), &current[side]);
                        progress(format!("大文件分块传输 · 16 MiB/块\n{path}"));
                        from.stage_chunks(to, path, &id, 16 * 1024 * 1024, size, cancel)?;
                        accelerated += 1;
                    } else if job.pack_small_files && size <= 256 * 1024 {
                        small.push(path.clone());
                    } else {
                        remaining.push(path.clone());
                    }
                }
                if small.len() >= 4 {
                    let id = artifact_id(&small, &current[side]);
                    progress(format!("小文件打包传输 · {} 个文件", small.len()));
                    from.stage_packed(to, &id, &small, cancel)?;
                    accelerated += small.len();
                } else {
                    remaining.extend(small);
                }
                if !remaining.is_empty() {
                    from.stage_detailed(to, &remaining, cancel, &mut |update| {
                    let (completed, path, file) = match update {
                        StageUpdate::Count { completed, path } => (completed, path, None),
                        StageUpdate::File {
                            completed,
                            path,
                            progress,
                        } => (completed, path, Some(progress)),
                    };
                    if file
                        .as_ref()
                        .is_some_and(|file| file.elapsed < Duration::from_secs(10))
                        || last.is_some_and(|time| time.elapsed() < Duration::from_millis(300))
                    {
                        return;
                    }
                    last = Some(Instant::now());
                    let completed = start + accelerated + completed;
                    let heading = format!(
                        "{direction} · 已完成 {completed}/{total} 个文件 · 剩余 {}",
                        total - completed
                    );
                    if let Some(file) = file {
                        let size = current[side].files[&path].size;
                        progress(format!(
                            "{heading}\n正在传输：{path}\n{} / {}（{}%） · 速度 {} · 已用 {} · 预计剩余 {}",
                            format_amount(file.transferred.min(size)),
                            format_amount(size),
                            file.percent,
                            file.rate,
                            format_clock(file.elapsed),
                            format_clock(file.remaining),
                        ));
                    } else {
                        progress(format!("{heading}\n正在传输：{path}"));
                    }
                })?;
                }
                progress("校验并写入中…".into());
                check(cancel)?;
                let plans = paths[start..end]
                    .iter()
                    .map(|path| CommitPlan {
                        path: path.clone(),
                        old: current[target]
                            .files
                            .get(path)
                            .map_or_else(|| "-".into(), |file| file.hash.clone()),
                        file: current[side].files[path].clone(),
                    })
                    .collect::<Vec<_>>();
                from.verify_batch(&plans)?;
                to.commit_batch(&plans)?;
                for plan in plans {
                    let mut file = plan.file;
                    file.stamp.clear();
                    current[target].add_parents(&plan.path);
                    current[target].files.insert(plan.path, file);
                }
                start = end;
            }
        }
        if transfers.iter().all(|paths| paths.is_empty()) && !recycle.is_empty() {
            progress("校验并写入中…".into());
        }
        for (side, path) in recycle {
            check(cancel)?;
            peers[1 - side].verify(&path, "-")?;
            let saved = peers[side].trash(&path, &current[side].files[&path].hash)?;
            report.log(saved);
            current[side].files.remove(&path);
        }
    }
    if let Some(old) =
        previous.filter(|_| job.delete_propagation && current[0].folders != current[1].folders)
    {
        // Reverse lexical order visits every child before its parent. Only a
        // previously shared directory can be deleted by the opposite side.
        for path in old[0].folders.iter().rev() {
            check(cancel)?;
            let side = match (
                current[0].folders.contains(path),
                current[1].folders.contains(path),
            ) {
                (true, false) => 0,
                (false, true) => 1,
                _ => continue,
            };
            if !old[1].folders.contains(path) {
                continue;
            }
            let label = if side == 0 { "本机" } else { "对端" };
            if dry_run {
                report.planned_dirs += 1;
                report.log(format!("仅在目录为空时移除{label}目录：{path}"));
                continue;
            }
            peers[1 - side].verify(path, "-")?;
            if peers[side].remove_empty_dir(path)? {
                if job.nas && side == 1 {
                    include_parents(&mut upload_dirs, path);
                }
                current[side].folders.remove(path);
                report.removed_dirs += 1;
                report.log(format!("已移除{label}空目录：{path}"));
            } else {
                report.log(format!("保留{label}非空目录：{path}"));
            }
        }
    }
    if !dry_run {
        if let [Peer::Local(local), Peer::Nas(remote)] = &mut peers {
            upload_dirs.retain(|path| {
                current[0].folders.contains(path) && current[1].folders.contains(path)
            });
            let count = time_updates.len() + upload_dirs.len();
            if count > 0 {
                progress(format!("同步 NAS 修改时间 · {count} 项"));
                remote.sync_times(local, &current, &time_updates, &upload_dirs, cancel)?;
                for path in time_updates {
                    current[1].files.get_mut(&path).unwrap().stamp.clear();
                }
            }
        }
        for snapshot in &mut current {
            snapshot.modified = BTreeMap::new();
        }
        for peer in &mut peers {
            peer.finish()?;
        }
    }
    check(cancel)?;
    Ok((current, report))
}
