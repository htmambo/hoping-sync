use crate::sync::{directory, endpoint};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

mod local;
mod transport;
use transport::Peer;
use unicode_normalization::UnicodeNormalization;

#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, String>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SyncJob {
    pub name: String,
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
    pub minutes: u32,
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
    pub fn validate(&self, data: &Path) -> Result<()> {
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
            endpoint(&self.host, &self.user, self.port, &self.other)?;
        } else {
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

#[derive(Default, Debug, Serialize, Deserialize, PartialEq)]
pub struct Snapshot {
    identity: String,
    files: BTreeMap<String, FileState>,
    #[serde(default, skip_serializing)]
    folders: BTreeSet<String>,
}

pub type Baseline = [Snapshot; 2];

fn check_names(snapshots: &Baseline) -> Result<()> {
    let mut names = BTreeMap::new();
    for snapshot in snapshots {
        for path in snapshot.files.keys().chain(&snapshot.folders) {
            for part in path.split('/') {
                if part.is_empty()
                    || part.starts_with('.')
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
    bytes: u64,
    messages: Vec<String>,
}

impl Report {
    fn log(&mut self, text: String) {
        if self.messages.len() < 500 {
            self.messages.push(text);
        } else if self.messages.len() == 500 {
            self.messages
                .push("仅显示前 500 条，操作作用于全部文件".into());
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

pub fn synchronize(
    job: &SyncJob,
    previous: Option<&Baseline>,
    preview: Option<&Baseline>,
    dry_run: bool,
    background: bool,
    cancel: &AtomicBool,
    mut progress: impl FnMut(String),
) -> Result<(Baseline, Report)> {
    check(cancel)?;
    let cached = |index: usize| previous.map(|base| &base[index]);
    let mut scan = ScanProgress::new(cancel, dry_run, &mut progress);
    scan.begin("本机", &job.local);
    let (left, local) = Peer::open(&job.local, None, background, cached(0), &mut scan)?;
    check(cancel)?;
    scan.begin(if job.nas { "NAS" } else { "对端" }, &job.other);
    let (right, other) = Peer::open(
        &job.other,
        job.nas.then_some(job),
        background,
        cached(1),
        &mut scan,
    )?;
    progress(format!(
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
    check_names(&current)?;
    if preview.is_some_and(|expected| expected != &current) {
        return Err("文件与预览不一致，请重新预览".into());
    }
    let mut peers = [left, right];
    let mut transfers = [Vec::new(), Vec::new()];
    let mut recycle = Vec::new();
    let mut forks = Vec::new();
    let mut report = Report::default();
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
        if local == remote {
            continue;
        }
        let [old_local, old_remote] =
            [0, 1].map(|index| previous.and_then(|old| old[index].files.get(&path)));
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
    if !dry_run {
        for (path, saved) in &forks {
            check(cancel)?;
            let mut file = current[0].files[path].clone();
            peers[0].fork(path, &file.hash, saved)?;
            file.stamp.clear();
            current[0].files.insert(saved.clone(), file);
        }
        for (side, paths) in transfers.iter().enumerate() {
            if !paths.is_empty() {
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
                progress(format!("{direction} · {} 个文件", paths.len()));
                from.stage(to, paths, cancel)?;
            }
        }
        if transfers.iter().any(|paths| !paths.is_empty()) || !recycle.is_empty() {
            progress("校验并写入中…".into());
        }
        for (side, paths) in transfers.into_iter().enumerate() {
            if side == 1 {
                for (_, saved) in &forks {
                    check(cancel)?;
                    for peer in &mut peers {
                        peer.verify(saved, &current[0].files[saved].hash)?;
                    }
                }
            }
            let target = 1 - side;
            for path in paths {
                check(cancel)?;
                let mut file = current[side].files[&path].clone();
                let old = current[target]
                    .files
                    .get(&path)
                    .map_or("-", |file| &file.hash);
                peers[side].verify(&path, &file.hash)?;
                peers[target].commit(&path, old, &file.hash)?;
                file.stamp.clear();
                current[target].files.insert(path, file);
            }
        }
        for (side, path) in recycle {
            check(cancel)?;
            peers[1 - side].verify(&path, "-")?;
            let saved = peers[side].trash(&path, &current[side].files[&path].hash)?;
            report.log(saved);
            current[side].files.remove(&path);
        }
    }
    check(cancel)?;
    Ok((current, report))
}
