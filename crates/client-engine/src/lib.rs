use bytes::{Bytes, BytesMut};
use hoping_sync_core::client_store::{
    BaseEntryUpdate, ClientStore, LocalEntryRecord, LocalOutboxOp,
};
use hoping_sync_core::hash::{content_hash_from_leaves, digest_from_hex, digest_from_slice, hex_digest, hash_file_leaves_parallel, leaf_hash, ContentHasher, Digest, LEAF_SIZE};
use hoping_sync_core::rules::is_reserved;
use hoping_sync_core::rules::{
    ensure_parent_dirs, system_time_from_nanos, system_time_to_nanos, validate_relative_path, CompiledFilters, FilterRules,
};
use hoping_sync_core::store::{EntryRecord, EntryValue, KIND_DELETED, KIND_DIR, KIND_FILE};
use hoping_sync_net::tls::{ca_pem_fingerprint_hex, client_connector, connect_tls};
use notify::Watcher;
use hoping_sync_net::FramedStream;
use hoping_sync_proto::*;
use prost::Message as _;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::watch;
use walkdir::WalkDir;

mod changes;
mod pool;
mod small;
mod reuse;
use pool::HelperPool;
use changes::{Changes, LiveIndex};

type TlsFramed = FramedStream<tokio_rustls::TlsStream<TcpStream>>;
const LOCAL_STAGE_DIR: &str = ".hoping-sync-stage";
const LOCAL_TRASH_DIR: &str = ".hoping-sync-trash";
const PREP_FRAME_BUDGET: usize = 3 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct ClientEngineConfig {
    pub data_dir: PathBuf,
    pub local_root: PathBuf,
    pub server_addr: String,
    /// Additional addresses of the same server used when `server_addr` is unreachable.
    pub server_addrs: Vec<String>,
    /// Optional enrollment bundle reloaded before establishing a new session.
    pub bundle_path: Option<PathBuf>,
    pub server_ca_pem: Vec<u8>,
    pub auth_token: String,
    pub space_name: String,
    pub device_name: String,
    pub poll_interval_ms: u64,
    pub long_poll_ms: u64,
    pub transfer_streams: usize,
    /// Global download rate cap in decimal kilobits/s shared by all streams (0 = unlimited).
    pub download_limit_kbps: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MigrationItem {
    pub path: String,
    pub action: String,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MigrationPreview {
    pub server_addr: String,
    pub space_name: String,
    pub upload_files: usize,
    pub download_files: usize,
    pub conflict_files: usize,
    pub unchanged_files: usize,
    pub upload_bytes: u64,
    pub download_bytes: u64,
    pub total_actions: usize,
    pub items: Vec<MigrationItem>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SyncFileItem {
    pub path: String,
    pub size: u64,
    /// "up" = uploaded, "down" = downloaded, "del_up" = local deletion committed on server,
    /// "del_down" = remote deletion applied locally.
    pub direction: String,
    /// Server revision of the file entry or snapshot where this change came from.
    #[serde(default)]
    pub rev: i64,
    /// Origin label (originating device name, client id fallback, 服务端外部写入, 服务端快照, etc.).
    #[serde(default)]
    pub source: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct SyncReport {
    pub uploaded_files: usize,
    pub downloaded_files: usize,
    pub deleted_files: usize,
    pub conflicts: usize,
    pub bytes_uploaded: u64,
    pub bytes_downloaded: u64,
    pub reused_bytes: u64,
    pub last_server_rev: i64,
    pub messages: Vec<String>,
    pub items: Vec<SyncFileItem>,
}

pub type ProgressCallback = Arc<dyn Fn(SyncProgress) + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncProgress {
    pub stage: String,
    pub detail: String,
    pub done_items: u64,
    pub total_items: u64,
    pub done_bytes: u64,
    pub total_bytes: u64,
}

impl SyncProgress {
    pub fn message(&self) -> String {
        let mut text = self.stage.clone();
        if self.total_items > 0 {
            text.push_str(&format!(" {}/{} 项", self.done_items.min(self.total_items), self.total_items));
        }
        if self.total_bytes > 0 {
            text.push_str(&format!(" · {} / {}", format_progress_bytes(self.done_bytes), format_progress_bytes(self.total_bytes)));
        }
        if !self.detail.is_empty() {
            text.push_str(&format!(" · {}", self.detail));
        }
        text
    }
}

fn format_progress_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let units = ["KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64 / 1024.0;
    for unit in units {
        if value < 1024.0 || unit == "TiB" {
            return format!("{value:.1} {unit}");
        }
        value /= 1024.0;
    }
    format!("{bytes} B")
}

fn format_progress_eta(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds} 秒")
    } else if seconds < 3600 {
        format!("{} 分 {} 秒", seconds / 60, seconds % 60)
    } else {
        format!("{} 小时 {} 分", seconds / 3600, (seconds % 3600) / 60)
    }
}

/// Speed in bytes/sec and ETA seconds from a rolling `(time, cumulative_bytes)` window.
/// Needs at least 0.5s of samples to avoid tiny-sample bursts producing huge numbers.
fn speed_and_eta(samples: &VecDeque<(Instant, u64)>, total_bytes: u64, done_bytes: u64) -> Option<(u64, Option<u64>)> {
    let (t0, b0) = *samples.front()?;
    let (t1, b1) = *samples.back()?;
    let dt = t1.checked_duration_since(t0)?.as_secs_f64();
    if dt < 0.5 || b1 < b0 {
        return None;
    }
    let speed = ((b1 - b0) as f64 / dt) as u64;
    let remaining = total_bytes.saturating_sub(done_bytes);
    if remaining == 0 || speed == 0 {
        return Some((speed, None));
    }
    let eta = ((remaining as f64 / speed as f64).ceil() as u64).min(7 * 24 * 3600);
    Some((speed, Some(eta)))
}

struct ProgressMeter {
    last_emit: Instant,
    last_stage: String,
    samples: VecDeque<(Instant, u64)>,
}

#[derive(Clone)]
struct WorkProgress {
    cb: ProgressCallback,
    done_items: Arc<AtomicU64>,
    done_bytes: Arc<AtomicU64>,
    total_items: u64,
    total_bytes: u64,
    meter: Arc<Mutex<ProgressMeter>>,
}

impl WorkProgress {
    fn new(cb: &Option<ProgressCallback>, total_items: u64, total_bytes: u64, initial_stage: &str) -> Option<Self> {
        let p = Self {
            cb: cb.clone()?,
            done_items: Arc::new(AtomicU64::new(0)),
            done_bytes: Arc::new(AtomicU64::new(0)),
            total_items,
            total_bytes,
            meter: Arc::new(Mutex::new(ProgressMeter {
                last_emit: Instant::now() - Duration::from_secs(1),
                last_stage: String::new(),
                samples: VecDeque::new(),
            })),
        };
        p.emit(initial_stage, "", true, false);
        Some(p)
    }

    fn emit(&self, stage: &str, detail: &str, force: bool, record_speed: bool) {
        let mut extra_detail = detail.to_owned();
        let _ = self.meter.lock().map(|mut m| {
            let done_items = self.done_items.load(Ordering::Relaxed);
            let done_bytes = self.done_bytes.load(Ordering::Relaxed);
            let now = Instant::now();
            if record_speed {
                m.samples.push_back((now, done_bytes));
                while m.samples.len() > 2 && now.saturating_duration_since(m.samples[1].0) > Duration::from_secs(4) {
                    m.samples.pop_front();
                }
                while m.samples.len() > 512 {
                    m.samples.pop_front();
                }
            } else {
                m.samples.clear();
            }
            let fire = force || m.last_stage != stage || now.duration_since(m.last_emit) >= Duration::from_millis(200);
            if fire {
                m.last_emit = now;
                m.last_stage = stage.to_owned();
            }
            if record_speed && fire {
                match speed_and_eta(&m.samples, self.total_bytes, done_bytes) {
                    Some((speed, Some(eta))) if speed > 0 => {
                        extra_detail = format!("{}/s · 预计剩余 {}", format_progress_bytes(speed), format_progress_eta(eta));
                    }
                    Some((_, None)) => {
                        extra_detail = if self.total_bytes > 0 && done_bytes >= self.total_bytes { "即将完成" } else { "测速中" }.into();
                    }
                    _ => {
                        extra_detail = "测速中".into();
                    }
                }
            }
            if fire {
                (self.cb)(SyncProgress {
                    stage: stage.to_owned(),
                    detail: extra_detail,
                    done_items,
                    total_items: self.total_items,
                    done_bytes,
                    total_bytes: self.total_bytes,
                });
            }
        });
    }

    fn notify(&self, stage: &str, detail: &str) {
        self.emit(stage, detail, true, false);
    }

    fn bump(&self, stage: &str, items: u64, bytes: u64) {
        self.done_items.fetch_add(items, Ordering::Relaxed);
        self.done_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.emit(stage, "", false, true);
    }

    fn bump_bytes(&self, stage: &str, bytes: u64) {
        self.done_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.emit(stage, "", false, true);
    }

    fn bump_cached(&self, items: u64, bytes: u64) {
        self.done_items.fetch_add(items, Ordering::Relaxed);
        self.done_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.emit("正在下载文件", "", false, false);
    }
}

fn report_stage(cb: &Option<ProgressCallback>, stage: &str, detail: &str) {
    if let Some(cb) = cb {
        cb(SyncProgress {
            stage: stage.to_owned(),
            detail: detail.to_owned(),
            done_items: 0,
            total_items: 0,
            done_bytes: 0,
            total_bytes: 0,
        });
    }
}

struct Session {
    polled: Option<(i64, ClientBatchResult)>,
    more: bool,
    framed: TlsFramed,
    space_key: String,
    server_client_id: String,
    filter_version: u32,
    filter_json: String,
    need_snapshot: bool,
    /// Capability bits advertised by the server in `Welcome`.
    pool: HelperPool,
}

struct LeavesCache {
    entries: HashMap<Digest, (Vec<Digest>, u64)>,
    max_bytes: usize,
    bytes: usize,
    clock: u64,
}

impl LeavesCache {
    fn new(max_bytes: usize) -> Self {
        Self { entries: HashMap::new(), max_bytes, bytes: 0, clock: 0 }
    }

    fn get(&mut self, hash: &Digest) -> Option<&[Digest]> {
        let (leaves, last) = self.entries.get_mut(hash)?;
        self.clock += 1;
        *last = self.clock;
        Some(leaves)
    }

    fn insert(&mut self, hash: Digest, leaves: Vec<Digest>) {
        let bytes = leaves.capacity() * size_of::<Digest>();
        if bytes > self.max_bytes || self.get(&hash).is_some() {
            return;
        }
        if self.bytes + bytes > self.max_bytes {
            let mut oldest: Vec<_> = self.entries.iter().map(|(key, (_, clock))| (*clock, *key)).collect();
            oldest.sort_unstable();
            for (_, key) in oldest {
                if self.bytes + bytes <= self.max_bytes * 3 / 4 {
                    break;
                }
                if let Some((removed, _)) = self.entries.remove(&key) {
                    self.bytes -= removed.capacity() * size_of::<Digest>();
                }
            }
        }
        self.clock += 1;
        self.bytes += bytes;
        self.entries.insert(hash, (leaves, self.clock));
    }
}

pub struct ClientEngine {
    config: ClientEngineConfig,
    store: ClientStore,
    root: PathBuf,
    local_identity: String,
    session: Option<Session>,
    failed_cooldown: HashMap<String, (String, Instant)>,
    leaves_cache: LeavesCache,
    verified_parts: Arc<small::VerifiedParts>,
    self_writes: Arc<std::sync::Mutex<HashSet<String>>>,
    changes: Arc<Mutex<Changes>>,
    index: Option<LiveIndex>,
    local_notify: Option<Arc<tokio::sync::Notify>>,
    local_stop: Option<Arc<AtomicBool>>,
    progress_cb: Option<ProgressCallback>,
}

#[derive(Clone, Debug)]
struct LocalFile {
    record: LocalEntryRecord,
    hash: Digest,
}

#[derive(Clone, Debug)]
struct DownloadTask {
    path: String,
    size: u64,
    mtime_ns: i64,
    hash: Digest,
    entry_rev: i64,
    source: String,
}

/// `notify` 默认订阅了 `IN_OPEN`，仅打开或读取文件/目录也会上报事件。
/// 若把这类事件当成内容变更，扫描目录或重读 bundle 就会唤醒长轮询并丢弃会话，
/// 形成“重连→扫描→触发监听→再重连”的自激循环。注意 `IN_CLOSE_WRITE` 在 notify 中
/// 映射为 `Access(Close(Write))`，必须保留，只排除纯读取/打开类访问事件。
fn is_content_change_kind(kind: &notify::EventKind) -> bool {
    use notify::event::{AccessKind, AccessMode};
    !matches!(
        kind,
        notify::EventKind::Access(
            AccessKind::Open(_) | AccessKind::Read | AccessKind::Close(AccessMode::Read | AccessMode::Execute)
        )
    )
}

fn idle_long_poll_sync(
    store: &ClientStore,
    cfg: &mut ClientEngineConfig,
    local_identity: &str,
    session_slot: &mut Option<Session>,
    wait_ms: u32,
    wakeup: Option<Arc<tokio::sync::Notify>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let rt = Handle::current();
    if session_slot.is_none() {
        match connect_session(store, cfg, local_identity, &rt) {
            Ok(s) => *session_slot = Some(s),
            Err(_) => return,
        }
    }
    let Some(session) = session_slot.as_mut() else { return };
    let key = session.space_key.clone();
    let cursor = store.space_state(&key).ok().flatten().map_or(0, |s| s.last_server_rev);
    let fv = session.filter_version;
    if send_req(&mut session.framed, ClientPayload::ClientBatch(ClientBatch {
        client_cursor: cursor,
        filter_version: fv,
        ops: Vec::new(),
        wait_ms,
    }), &rt).is_err() {
        *session_slot = None;
        return;
    }
    let recv_fut = session.framed.recv::<ServerEnvelope>();
    // Keep the TLS session alive whenever the server actually replied (long-poll
    // batch result or timeout reply) — only cancel/drop when local wakeup aborted
    // our read or socket timed out/closed (avoiding half-consumed TLS frames).
    let response = rt.block_on(async move {
        tokio::time::timeout(Duration::from_millis(u64::from(wait_ms) + 5_000), async {
            tokio::select! {
                r = recv_fut => r.ok().flatten().and_then(|envelope| envelope.payload),
                _ = async {
                    match wakeup {
                        Some(w) => w.notified().await,
                        None => std::future::pending::<()>().await,
                    }
                } => None,
                _ = shutdown_rx.changed() => None,
            }
        }).await.unwrap_or(None)
    });
    if let Some(ServerPayload::ClientBatchResult(result)) = response {
        session.polled = Some((cursor, result));
    } else {
        *session_slot = None;
    }
}

#[cfg(target_os = "macos")]
fn volume_uuid(root: &Path) -> Option<[u8; 16]> {
    use std::os::unix::ffi::OsStrExt;
    let c_path = std::ffi::CString::new(root.as_os_str().as_bytes()).ok()?;
    let mut attrs: libc::attrlist = unsafe { std::mem::zeroed() };
    attrs.bitmapcount = libc::ATTR_BIT_MAP_COUNT;
    attrs.volattr = libc::ATTR_VOL_UUID;
    let mut buf = [0u32; 8];
    let rc = unsafe {
        libc::getattrlist(
            c_path.as_ptr(),
            &mut attrs as *mut libc::attrlist as *mut libc::c_void,
            buf.as_mut_ptr() as *mut libc::c_void,
            std::mem::size_of_val(&buf),
            0,
        )
    };
    if rc != 0 || buf[0] != 20 {
        return None;
    }
    let mut uuid = [0u8; 16];
    for (chunk, word) in uuid.as_chunks_mut::<4>().0.iter_mut().zip(&buf[1..5]) {
        chunk.copy_from_slice(&word.to_ne_bytes());
    }
    if uuid.iter().all(|b| *b == 0) {
        return None;
    }
    Some(uuid)
}

fn local_root_identity(root: &Path) -> Result<String, String> {
    let meta = root.metadata().map_err(|err| err.to_string())?;
    #[cfg(target_os = "macos")]
    {
        use std::fmt::Write;
        use std::os::unix::fs::MetadataExt;
        if let Some(uuid) = volume_uuid(root) {
            let mut hex = String::with_capacity(32);
            for b in uuid {
                let _ = write!(hex, "{b:02x}");
            }
            return Ok(format!("macvol:{hex}:{}", meta.ino()));
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(format!("{}:{}", meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        Ok(format!("win:{}", meta.created().map(system_time_to_nanos).unwrap_or(0)))
    }
}

fn root_identity_matches(stored: &str, current: &str) -> bool {
    if stored == current {
        return true;
    }
    let Some((current_head, current_ino)) = current.rsplit_once(':') else { return false };
    if !current_head.starts_with("macvol:") || current_ino.parse::<u64>().is_err() {
        return false;
    }
    match stored.split_once(':') {
        Some((dev, ino)) => dev.parse::<u64>().is_ok() && ino.parse::<u64>().is_ok() && ino == current_ino,
        None => false,
    }
}

impl ClientEngine {
    pub fn new(config: ClientEngineConfig) -> Result<Self, String> {
        if !config.local_root.is_dir() {
            return Err(format!("本机同步目录不存在：{}", config.local_root.display()));
        }
        let root = config.local_root.canonicalize().map_err(|err| err.to_string())?;
        let local_identity = local_root_identity(&root)?;
        std::fs::create_dir_all(&config.data_dir).map_err(|err| err.to_string())?;
        let store = ClientStore::open(&config.data_dir.join("client_index.sqlite3"))?;
        Ok(Self {
            config, store, root, local_identity, session: None, failed_cooldown: HashMap::new(),
            verified_parts: Arc::default(),
            leaves_cache: LeavesCache::new(32 * 1024 * 1024), self_writes: Arc::new(std::sync::Mutex::new(HashSet::new())),
            changes: Arc::default(), index: None,
            local_notify: None, local_stop: None, progress_cb: None,
        })
    }

    pub fn store(&self) -> &ClientStore {
        &self.store
    }

    pub fn set_progress_callback(&mut self, cb: Option<ProgressCallback>) {
        self.progress_cb = cb;
    }

    pub async fn sync_once(&mut self) -> Result<SyncReport, String> {
        tokio::task::block_in_place(|| self.sync_once_sync())
    }

    pub fn sync_once_sync(&mut self) -> Result<SyncReport, String> {
        self.sync_once_inner(false)
    }

    fn ensure_local_watcher(&mut self) {
        if self.local_notify.is_some() {
            return;
        }
        let notify = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::sync_channel::<notify::Result<notify::Event>>(4096);
        let root = self.root.clone();
        let self_writes = self.self_writes.clone();
        let changes = self.changes.clone();
        let signal = notify.clone();
        let stop_thread = stop.clone();
        std::thread::spawn(move || {
            let mut watcher = match notify_watcher::create(tx) {
                Some(w) => w,
                None => return,
            };
            if watcher.watch(&root, notify::RecursiveMode::Recursive).is_err() {
                return;
            }
            {
                let mut state = changes.lock().unwrap_or_else(|err| err.into_inner());
                state.ready = true;
                state.rescan = true;
            }
            let is_relevant = |ev: &notify::Result<notify::Event>| -> bool {
                match ev {
                    Ok(e) => {
                        if e.need_rescan() || e.paths.is_empty() {
                            changes.lock().unwrap_or_else(|err| err.into_inner()).rescan = true;
                            return true;
                        }
                        if !is_content_change_kind(&e.kind) {
                            return false;
                        }
                        let mut user_paths = false;
                        for p in &e.paths {
                            if p.components().any(|c| matches!(c, std::path::Component::Normal(os) if is_reserved(&os.to_string_lossy()))) {
                                continue;
                            }
                            let rel = p.strip_prefix(&root).ok().map(|r| r.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/"));
                            changes.lock().unwrap_or_else(|err| err.into_inner()).record(rel.as_deref());
                            let mut guard = self_writes.lock().unwrap_or_else(|e2| e2.into_inner());
                            if guard.len() > 8192 {
                                guard.clear();
                            }
                            if let Some(rel) = &rel {
                                if guard.remove(rel) {
                                    continue;
                                }
                            }
                            user_paths = true;
                        }
                        user_paths
                    }
                    Err(_) => {
                        changes.lock().unwrap_or_else(|err| err.into_inner()).rescan = true;
                        true
                    }
                }
            };
            let mut pending = false;
            let mut last = Instant::now();
            loop {
                if stop_thread.load(Ordering::Relaxed) {
                    return;
                }
                let wait = if pending { Duration::from_millis(40) } else { Duration::from_millis(150) };
                match rx.recv_timeout(wait) {
                    Ok(ev) => {
                        if is_relevant(&ev) {
                            pending = true;
                            last = Instant::now();
                        }
                        for other in rx.try_iter() {
                            if is_relevant(&other) {
                                pending = true;
                                last = Instant::now();
                            }
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        if pending && last.elapsed() >= Duration::from_millis(120) {
                            pending = false;
                            signal.notify_one();
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        changes.lock().unwrap_or_else(|err| err.into_inner()).ready = false;
                        return;
                    }
                }
            }
        });
        self.local_notify = Some(notify);
        self.local_stop = Some(stop);
    }

    fn sync_once_inner(&mut self, continuous: bool) -> Result<SyncReport, String> {
        let rt = Handle::current();
        if self.session.is_none() {
            report_stage(&self.progress_cb, "正在连接服务端", &self.config.server_addr);
            match connect_session(&self.store, &mut self.config, &self.local_identity, &rt) {
                Ok(session) => self.session = Some(session),
                Err(err) => {
                    self.session = None;
                    return Err(err);
                }
            }
        }
        let result = {
            let continuing = self.session.as_ref().is_some_and(|session| session.more);
            let session = self.session.as_mut().unwrap();
            run_round(session, RoundContext {
                index: &mut self.index,
                changed: if continuous {
                    let mut changes = self.changes.lock().unwrap_or_else(|err| err.into_inner());
                    if continuing && !changes.rescan {
                        Some(std::mem::take(&mut changes.paths))
                    } else {
                        changes.take()
                    }
                } else {
                    None
                },
                store: &mut self.store,
                root: &self.root,
                cfg: &self.config,
                failed_cooldown: &mut self.failed_cooldown,
                leaves_cache: &mut self.leaves_cache,
                verified_parts: &self.verified_parts,
                self_writes: &self.self_writes,
                rt: &rt,
                progress: &self.progress_cb,
            })
        };
        if result.is_err() || !continuous {
            self.index = None;
        }
        if result.is_err() {
            self.session = None;
        }
        result
    }

    pub async fn run_loop(&mut self, shutdown: watch::Receiver<bool>) -> Result<(), String> {
        self.run_loop_with(shutdown, |_| {}).await
    }

    pub async fn run_loop_with<F>(&mut self, mut shutdown: watch::Receiver<bool>, mut on_round: F) -> Result<(), String>
    where
        F: FnMut(&Result<SyncReport, String>),
    {
        self.ensure_local_watcher();
        let mut backoff_ms = 500u64;
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let result = tokio::task::block_in_place(|| self.sync_once_inner(true));
            on_round(&result);
            match result {
                Ok(_) => backoff_ms = 500,
                Err(err) => {
                    let wait = backoff_ms.min(30_000);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(wait)) => {},
                        _ = shutdown.changed() => return Ok(()),
                    }
                    if !*shutdown.borrow() {
                        eprintln!("hoping-sync-client 同步暂未完成，{wait}ms 后重试：{err}");
                    }
                    backoff_ms = (backoff_ms * 2).min(30_000);
                    continue;
                }
            }
            if *shutdown.borrow() {
                return Ok(());
            }
            if self.session.as_ref().is_some_and(|session| session.more) {
                continue;
            }
            let wait_ms = self.config.long_poll_ms.min(25_000) as u32;
            if wait_ms > 0 {
                let wakeup = self.local_notify.clone();
                let stop_rx = shutdown.clone();
                tokio::task::block_in_place(|| idle_long_poll_sync(&self.store, &mut self.config, &self.local_identity, &mut self.session, wait_ms, wakeup, stop_rx));
            } else {
                let interval = Duration::from_millis(self.config.poll_interval_ms.max(50));
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {},
                    _ = shutdown.changed() => return Ok(()),
                }
            }
        }
    }

    pub async fn preview_migration(&self) -> Result<MigrationPreview, String> {
        tokio::task::block_in_place(|| self.preview_migration_sync())
    }

    pub fn preview_migration_sync(&self) -> Result<MigrationPreview, String> {
        let rt = Handle::current();
        let mut cfg = self.config.clone();
        let mut session = connect_session(&self.store, &mut cfg, &self.local_identity, &rt)?;
        let filter_rules: FilterRules = serde_json::from_str(&session.filter_json).unwrap_or_default();
        let rules = filter_rules.compile()?;
        let cached = self.store.all_local_entries(&session.space_key)?;
        let root_dev = {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                self.root.metadata().map_err(|err| err.to_string())?.dev()
            }
            #[cfg(not(unix))]
            { 0 }
        };
        let (local_map, _, _skipped) = scan_local(&self.root, &rules, &cached, root_dev, std::slice::from_ref(&self.root), None)?;
        let state = self.store.space_state(&session.space_key)?;
        let known_fv = state.map_or(session.filter_version as i64, |s| s.filter_version) as u32;
        let (_, _, _, entries) = fetch_snapshot(&mut session.framed, known_fv, &rt)?;
        let mut server_map = HashMap::new();
        for entry in entries {
            server_map.insert(entry.path.clone(), entry);
        }

        let mut preview = MigrationPreview {
            server_addr: cfg.server_addr.clone(),
            space_name: self.config.space_name.clone(),
            upload_files: 0,
            download_files: 0,
            conflict_files: 0,
            unchanged_files: 0,
            upload_bytes: 0,
            download_bytes: 0,
            total_actions: 0,
            items: Vec::new(),
        };
        let mut all_paths: Vec<String> = local_map.keys().cloned().collect();
        for key in server_map.keys() {
            if !local_map.contains_key(key) {
                all_paths.push(key.clone());
            }
        }
        all_paths.sort();
        for path in all_paths {
            let local = local_map.get(&path);
            let server = server_map.get(&path);
            let (action, size) = match (local, server) {
                (Some(l), None) => {
                    preview.upload_files += 1;
                    preview.upload_bytes += l.record.size.max(0) as u64;
                    ("upload".to_string(), l.record.size.max(0) as u64)
                }
                (None, Some(s)) if s.kind == KIND_FILE => {
                    preview.download_files += 1;
                    let size = s.size.max(0) as u64;
                    preview.download_bytes += size;
                    ("download".to_string(), size)
                }
                (Some(l), Some(s)) if s.kind == KIND_FILE => {
                    if l.hash == s.content_hash.unwrap_or_default() {
                        preview.unchanged_files += 1;
                        continue;
                    }
                    preview.conflict_files += 1;
                    ("conflict".to_string(), l.record.size.max(0) as u64)
                }
                _ => continue,
            };
            preview.total_actions += 1;
            if preview.items.len() < 200 {
                preview.items.push(MigrationItem { path, action, size });
            }
        }
        Ok(preview)
    }
}


impl Drop for ClientEngine {
    fn drop(&mut self) {
        if let Some(stop) = &self.local_stop {
            stop.store(true, Ordering::Relaxed);
        }
    }
}

mod notify_watcher {
    use notify::{Config, RecommendedWatcher, Watcher};
    use std::sync::mpsc::SyncSender;

    pub fn create(tx: SyncSender<notify::Result<notify::Event>>) -> Option<RecommendedWatcher> {
        RecommendedWatcher::new(move |ev| { let _ = tx.send(ev); }, Config::default().with_follow_symlinks(false)).ok()
    }
}

const CLIENT_DELTA_MIN_SIZE: u64 = 4 * 1024 * 1024;

fn hash_file_leaves(path: &Path, size: u64) -> Result<Vec<Digest>, String> {
    let file = File::open(path).map_err(|err| err.to_string())?;
    let before = file.metadata().map_err(|err| err.to_string())?;
    let before_mtime = system_time_to_nanos(before.modified().map_err(|err| err.to_string())?);
    if before.len() != size {
        return Err(format!("文件在计算块哈希前发生变化：{}", path.display()));
    }
    let leaves = hash_file_leaves_parallel(&file, size)?;
    let after = file.metadata().map_err(|err| err.to_string())?;
    if after.len() != size || system_time_to_nanos(after.modified().map_err(|err| err.to_string())?) != before_mtime {
        return Err(format!("文件在计算块哈希期间发生变化：{}", path.display()));
    }
    Ok(leaves)
}

fn pack_hashes(leaves: &[Digest]) -> Vec<u8> {
    let mut out = Vec::with_capacity(leaves.len() * 32);
    for leaf in leaves {
        out.extend_from_slice(leaf);
    }
    out
}

fn hash_file(path: &Path, size: u64) -> Result<Digest, String> {
    let mut file = File::open(path).map_err(|err| err.to_string())?;
    let mut hasher = ContentHasher::new(size);
    let mut buf = vec![0u8; size.clamp(1, LEAF_SIZE) as usize];
    loop {
        let n = file.read(&mut buf).map_err(|err| err.to_string())?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n])?;
    }
    hasher.finalize()
}

fn file_stamp(meta: &fs::Metadata, mtime_ns: i64) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}:{}", meta.ino(), meta.len(), mtime_ns)
    }
    #[cfg(not(unix))]
    {
        format!("{}:{}", meta.len(), mtime_ns)
    }
}

/// Result of one scan of the sync root: the usable files, the local cache
/// records, and the notes about files that had to be skipped.
type ScanResult = (HashMap<String, LocalFile>, Vec<LocalEntryRecord>, Vec<String>);

/// Scans the sync root. Files that cannot be represented by the protocol (a
/// symlink, a name the path rules reject) are skipped and reported instead of
/// aborting the scan: one such file must never block every other file of the
/// directory from syncing.
fn scan_local(
    root: &Path,
    rules: &CompiledFilters,
    cached: &[LocalEntryRecord],
    root_dev: u64,
    starts: &[PathBuf],
    mut leaves_cache: Option<&mut LeavesCache>,
) -> Result<ScanResult, String> {
    let cache_map: HashMap<&str, &LocalEntryRecord> = cached.iter().map(|r| (r.path.as_str(), r)).collect();
    let mut map = HashMap::new();
    let mut records = Vec::new();
    let mut skipped: Vec<String> = Vec::new();
    for entry in starts.iter().flat_map(|start| WalkDir::new(start)
        .follow_root_links(false)
        .into_iter()
        .filter_entry(|e| {
            if e.path() == root {
                return true;
            }
            let name = e.file_name().to_string_lossy();
            !rules.excludes(&name, e.file_type().is_dir())
        }))
    {
        let entry = entry.map_err(|err| err.to_string())?;
        if entry.path() == root {
            continue;
        }
        if entry.file_type().is_symlink() {
            skipped.push(format!("跳过符号链接：{}", entry.path().display()));
            continue;
        }
        let rel = entry.path().strip_prefix(root).map_err(|err| err.to_string())?
            .to_str().ok_or("文件名不是 UTF-8")?
            .replace(std::path::MAIN_SEPARATOR, "/");
        // A name the protocol cannot represent (illegal separator, reserved
        // Windows name, ...) would make the server reject the WHOLE batch.
        // Skip it here so the rest of the directory still syncs.
        if let Err(reason) = validate_relative_path(&rel) {
            skipped.push(format!("跳过无法表示的路径（{reason}）：{rel}"));
            continue;
        }
        let meta = entry.metadata().map_err(|err| err.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.dev() != root_dev {
                skipped.push(format!("跳过跨文件系统的文件：{rel}"));
                continue;
            }
        }
        if meta.is_dir() || !meta.is_file() {
            continue;
        }
        let mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
        let stamp = file_stamp(&meta, mtime_ns);
        let hash = {
            let cached_hash = cache_map.get(rel.as_str()).and_then(|old| {
                if old.stamp == stamp { old.content_hash } else { None }
            });
            if let Some(h) = cached_hash {
                h
            } else if meta.len() >= CLIENT_DELTA_MIN_SIZE {
                let leaves = hash_file_leaves(entry.path(), meta.len())?;
                let hash = content_hash_from_leaves(meta.len(), &leaves)?;
                if let Some(cache) = leaves_cache.as_deref_mut() {
                    cache.insert(hash, leaves);
                }
                hash
            } else {
                hash_file(entry.path(), meta.len())?
            }
        };
        let rec = LocalEntryRecord {
            path: rel.clone(),
            kind: KIND_FILE,
            size: meta.len() as i64,
            mtime_ns,
            stamp,
            content_hash: Some(hash),
            dirty: false,
        };
        records.push(rec.clone());
        map.insert(rel, LocalFile { record: rec, hash });
    }
    Ok((map, records, skipped))
}

fn hash_hex(digest: Digest) -> String {
    hex_digest(&digest)
}

fn op_digest_from_hex(text: &str) -> Result<Vec<u8>, String> {
    if text.is_empty() {
        Ok(Vec::new())
    } else {
        Ok(digest_from_hex(text)?.to_vec())
    }
}

fn opt_hash_hex(digest: Option<Digest>) -> String {
    digest.map(hash_hex).unwrap_or_default()
}

fn base_fields(base: Option<&EntryRecord>) -> (u32, u64, String) {
    match base {
        Some(entry) if entry.kind == KIND_FILE => (
            1,
            entry.size.max(0) as u64,
            opt_hash_hex(entry.content_hash),
        ),
        Some(entry) if entry.kind == KIND_DIR => (2, 0, String::new()),
        _ => (0, 0, String::new()),
    }
}

fn make_outbox_put(space_key: &str, client_salt: &str, local: &LocalFile, base: Option<&EntryRecord>) -> LocalOutboxOp {
    let hash = local.hash;
    let size = local.record.size.max(0) as u64;
    let (base_kind, base_size, base_hex) = base_fields(base);
    let mut tr_material = Vec::new();
    tr_material.extend_from_slice(space_key.as_bytes());
    tr_material.push(0);
    tr_material.extend_from_slice(client_salt.as_bytes());
    tr_material.push(0);
    tr_material.extend_from_slice(local.record.path.as_bytes());
    tr_material.extend_from_slice(&hash);
    let transfer_id = format!("tr-{}", hex_digest(blake3::hash(&tr_material).as_bytes()));
    LocalOutboxOp {
        op_id: String::new(),
        space_id: space_key.to_string(),
        path: local.record.path.clone(),
        kind: "put".into(),
        size,
        mtime_ns: local.record.mtime_ns,
        hash_hex: hash_hex(hash),
        base_kind,
        base_size,
        base_hash_hex: base_hex,
        transfer_id,
    }
}

fn outbox_batch_limit(outbox: &[LocalOutboxOp]) -> usize {
    let mut budget = PREP_FRAME_BUDGET;
    outbox.iter().take(MAX_BATCH_OPS).take_while(|op| {
        let reserve = 4 * op.path.len() + op.op_id.len() + 768;
        if reserve > budget {
            return false;
        }
        budget -= reserve;
        true
    }).count()
}

fn make_outbox_remove(space_key: &str, path: &str, base: &EntryRecord) -> LocalOutboxOp {
    let (base_kind, base_size, base_hex) = base_fields(Some(base));
    LocalOutboxOp {
        op_id: String::new(),
        space_id: space_key.to_string(),
        path: path.to_string(),
        kind: "remove".into(),
        size: base.size.max(0) as u64,
        mtime_ns: base.mtime_ns,
        hash_hex: String::new(),
        base_kind,
        base_size,
        base_hash_hex: base_hex,
        transfer_id: String::new(),
    }
}

#[derive(serde::Deserialize)]
struct BundleConnectionParams {
    #[serde(default)]
    server_addr: String,
    #[serde(default)]
    server_addrs: Vec<String>,
    #[serde(default)]
    ca_pem: String,
    #[serde(default)]
    auth_token: String,
    #[serde(default)]
    space_name: String,
}

fn push_unique_addr(list: &mut Vec<String>, addr: &str) {
    let trimmed = addr.trim();
    if !trimmed.is_empty() && !list.iter().any(|existing| existing == trimmed) {
        list.push(trimmed.to_owned());
    }
}

pub fn space_key_for_server(server_ca_pem: &[u8], server_space_id: i64) -> Result<String, String> {
    Ok(format!("ca-{}#{}", ca_pem_fingerprint_hex(server_ca_pem)?, server_space_id))
}

fn reload_connection_from_bundle(cfg: &mut ClientEngineConfig) {
    let Some(path) = cfg.bundle_path.as_ref() else { return };
    let Ok(text) = fs::read_to_string(path) else { return };
    let Ok(file) = serde_json::from_str::<BundleConnectionParams>(&text) else { return };

    let mut file_addrs = Vec::new();
    push_unique_addr(&mut file_addrs, &file.server_addr);
    for addr in &file.server_addrs {
        push_unique_addr(&mut file_addrs, addr);
    }
    if !file_addrs.is_empty() {
        let previous = cfg.server_addr.trim().to_owned();
        if file_addrs.contains(&previous) {
            cfg.server_addr = previous;
        } else {
            cfg.server_addr = file_addrs[0].clone();
        }
        cfg.server_addrs = file_addrs;
    }
    if !file.ca_pem.trim().is_empty() {
        cfg.server_ca_pem = file.ca_pem.into_bytes();
    }
    if !file.auth_token.trim().is_empty() {
        cfg.auth_token = file.auth_token;
    }
    if !file.space_name.trim().is_empty() {
        cfg.space_name = file.space_name;
    }
}

fn candidate_addrs(cfg: &ClientEngineConfig) -> Vec<String> {
    let mut addrs = Vec::new();
    push_unique_addr(&mut addrs, &cfg.server_addr);
    for addr in &cfg.server_addrs {
        push_unique_addr(&mut addrs, addr);
    }
    addrs
}

fn open_stream_hello_at(cfg: &ClientEngineConfig, addr: &str, client_id: String, rt: &Handle) -> Result<(TlsFramed, Welcome), String> {
    let tcp = rt.block_on(async {
        tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await
    })
        .map_err(|_| format!("连接服务端 {addr} 超时（{}秒）", CONNECT_TIMEOUT.as_secs()))?
        .map_err(|err| format!("连接服务端 {addr} 失败：{err}"))?;
    tcp.set_nodelay(true).ok();
    let connector = client_connector(&cfg.server_ca_pem)?;
    let tls = rt.block_on(async {
        tokio::time::timeout(CONNECT_TIMEOUT, connect_tls(&connector, tcp)).await
    })
        .map_err(|_| format!("TLS 握手超时（{}秒）", CONNECT_TIMEOUT.as_secs()))?
        .map_err(|err| format!("TLS 握手失败（请核对 CA 证书）：{err}"))?;
    let mut framed = FramedStream::with_max_frame(tls, MAX_STREAM_FRAME);
    let hello = Hello {
        min_major: PROTOCOL_MAJOR,
        max_major: PROTOCOL_MAJOR,
        max_minor: PROTOCOL_MINOR,
        client_id,
        device_name: cfg.device_name.clone(),
        space_name: cfg.space_name.clone(),
        last_server_rev: 0,
        filter_version: 0,
        capabilities: SYNC_CAPABILITIES,
        auth_token: cfg.auth_token.clone(),
    };
    rt.block_on(async {
        tokio::time::timeout(HELLO_IO_TIMEOUT, framed.send(&ClientEnvelope { payload: Some(ClientPayload::Hello(hello)) })).await
    })
        .map_err(|_| "发送握手请求超时".to_string())?
        .map_err(|err| err.to_string())?;
    let env: ServerEnvelope = rt.block_on(async {
        tokio::time::timeout(HELLO_IO_TIMEOUT, framed.recv::<ServerEnvelope>()).await
    })
        .map_err(|_| "等待握手响应超时".to_string())?
        .map_err(|err| err.to_string())?
        .ok_or("服务端在握手时关闭连接")?;
    match env.payload {
        Some(ServerPayload::Welcome(w)) => Ok((framed, w)),
        Some(ServerPayload::Error(e)) => Err(format!("服务端拒绝连接（code={}）：{}", e.code, e.message)),
        _ => Err("服务端握手响应异常".into()),
    }
}

fn open_stream_hello(cfg: &ClientEngineConfig, client_id: String, rt: &Handle) -> Result<(TlsFramed, Welcome), String> {
    let addrs = candidate_addrs(cfg);
    let mut last_err = None;
    for addr in &addrs {
        match open_stream_hello_at(cfg, addr, client_id.clone(), rt) {
            Ok(ok) => return Ok(ok),
            Err(err) => last_err = Some(err),
        }
    }
    Err(format!("候选服务端地址均连接失败（{}）：{}", addrs.join("、"), last_err.unwrap_or_else(|| "无可用地址".into())))
}

fn connect_session(store: &ClientStore, cfg: &mut ClientEngineConfig, local_identity: &str, rt: &Handle) -> Result<Session, String> {
    let cid = store.client_id()?;
    reload_connection_from_bundle(cfg);
    let addrs = candidate_addrs(cfg);
    let mut last_err = None;
    let mut connected = None;
    for addr in &addrs {
        match open_stream_hello_at(cfg, addr, cid.clone(), rt) {
            Ok(ok) => {
                connected = Some((ok, addr.clone()));
                break;
            }
            Err(err) => last_err = Some(err),
        }
    }
    let ((framed, w), connected_addr) = connected.ok_or_else(|| {
        format!("候选服务端地址均连接失败（{}）：{}", addrs.join("、"), last_err.unwrap_or_else(|| "无可用地址".into()))
    })?;
    cfg.server_addr = connected_addr.clone();
    let space_key = space_key_for_server(&cfg.server_ca_pem, w.space_id)?;
    let legacy_key = format!("{connected_addr}#{}", w.space_id);
    if let Some(canonical_state) = store.space_state(&space_key)? {
        if !root_identity_matches(&canonical_state.root_identity, local_identity) {
            return Err("本机同步目录标识已变化，请检查挂载或新建数据目录绑定".into());
        }
    }
    if let Some(legacy_state) = store.space_state(&legacy_key)? {
        if !root_identity_matches(&legacy_state.root_identity, local_identity) {
            return Err("本机同步目录标识已变化，请检查挂载或新建数据目录绑定".into());
        }
    }
    store.rekey_space(&legacy_key, &space_key, w.filter_version as i64, local_identity)?;
    store.ensure_space(&space_key, w.filter_version as i64, local_identity)?;
    if let Some(state) = store.space_state(&space_key)? {
        if !root_identity_matches(&state.root_identity, local_identity) {
            return Err("本机同步目录标识已变化，请检查挂载或新建数据目录绑定".into());
        }
        if state.root_identity != local_identity {
            store.update_space_root_identity(&space_key, local_identity)?;
        }
    }
    let pool = HelperPool::new(&w);
    let server_client_id = if w.client_id.is_empty() { cid } else { w.client_id };
    Ok(Session {
        polled: None,
        more: false,
        framed,
        space_key,
        server_client_id,
        filter_version: w.filter_version,
        pool,
        filter_json: w.filter_json,
        need_snapshot: false,
    })
}

/// Upper bound for a single request/response exchange. Without it a client
/// waits forever when the server accepts the connection but never answers
/// (e.g. the server process is stuck), and the sync worker stops reporting
/// anything at all — the UI then looks frozen instead of showing a retry.
const IO_TIMEOUT: Duration = Duration::from_secs(120);
const FINISH_UPLOAD_TIMEOUT: Duration = Duration::from_secs(180);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const HELLO_IO_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_IO_TIMEOUT: Duration = Duration::from_secs(60);

/// Runs a future that talks to the server under [`IO_TIMEOUT`]. A server that
/// accepts the connection but never answers must not block the sync worker
/// forever: the round has to fail so the caller can reconnect and retry.
async fn with_io_timeout<F>(fut: F) -> Result<F::Output, String>
where
    F: std::future::Future,
{
    tokio::time::timeout(IO_TIMEOUT, fut)
        .await
        .map_err(|_| "等待服务端响应超时（服务端无响应）".to_string())
}

fn send_req(framed: &mut TlsFramed, payload: ClientPayload, rt: &Handle) -> Result<(), String> {
    rt.block_on(with_io_timeout(framed.send(&ClientEnvelope { payload: Some(payload) })))?
        .map_err(|err| err.to_string())
}

fn send_prepare(framed: &mut TlsFramed, items: Vec<PrepareItem>, rt: &Handle) -> Result<PreparedUploads, String> {
    send_req(framed, ClientPayload::PrepareUploads(PrepareUploadsRequest { items }), rt)?;
    match recv_res(framed, rt)? {
        ServerPayload::PreparedUploads(prepared) => Ok(prepared),
        _ => Err("服务端准备上传响应类型错误".into()),
    }
}

fn recv_res(framed: &mut TlsFramed, rt: &Handle) -> Result<ServerPayload, String> {
    let env: ServerEnvelope = rt.block_on(with_io_timeout(framed.recv()))?
        .map_err(|err| err.to_string())?
        .ok_or("服务端关闭了连接")?;
    match env.payload {
        Some(ServerPayload::Error(e)) => Err(format!("服务端返回错误（code={}）：{}", e.code, e.message)),
        Some(payload) => Ok(payload),
        None => Err("服务端返回空消息".into()),
    }
}

fn recv_download_res(framed: &mut TlsFramed, rt: &Handle) -> Result<ServerPayload, String> {
    let env: ServerEnvelope = rt.block_on(async {
        tokio::time::timeout(DOWNLOAD_IO_TIMEOUT, framed.recv::<ServerEnvelope>()).await
    })
        .map_err(|_| format!("下载等待服务端数据超时（{}秒无新帧）", DOWNLOAD_IO_TIMEOUT.as_secs()))?
        .map_err(|err| err.to_string())?
        .ok_or("服务端关闭了连接")?;
    match env.payload {
        Some(ServerPayload::Error(e)) => Err(format!("服务端返回错误（code={}）：{}", e.code, e.message)),
        Some(payload) => Ok(payload),
        None => Err("服务端返回空消息".into()),
    }
}

fn recv_uploads_finished(framed: &mut TlsFramed, rt: &Handle) -> Result<UploadsFinished, String> {
    let env: ServerEnvelope = rt.block_on(async {
        tokio::time::timeout(FINISH_UPLOAD_TIMEOUT, framed.recv::<ServerEnvelope>()).await
    })
        .map_err(|_| "等待服务端上传核验超时（180 秒未完成核验）".to_string())?
        .map_err(|err| err.to_string())?
        .ok_or("服务端关闭了连接")?;
    match env.payload {
        Some(ServerPayload::UploadsFinished(fin)) => Ok(fin),
        Some(ServerPayload::Error(e)) => Err(format!("服务端返回错误（code={}）：{}", e.code, e.message)),
        _ => Err("上传完成响应类型错误".into()),
    }
}

fn entry_from_proto(meta: &EntryMeta) -> Result<EntryRecord, String> {
    validate_relative_path(&meta.path)?;
    let hash = if meta.kind == KIND_FILE as u32 {
        if meta.content_hash.len() != 32 {
            return Err(format!("文件条目摘要长度非法：{}", meta.path));
        }
        Some(digest_from_slice(&meta.content_hash)?)
    } else {
        None
    };
    Ok(EntryRecord {
        path: meta.path.clone(),
        kind: meta.kind as i32,
        size: meta.size as i64,
        mtime_ns: meta.mtime_ns,
        content_hash: hash,
        entry_rev: meta.entry_rev,
    })
}

fn entry_value_from_record(entry: &EntryRecord) -> EntryValue {
    EntryValue {
        kind: entry.kind,
        size: entry.size.max(0) as u64,
        mtime_ns: entry.mtime_ns,
        hash: entry.content_hash,
    }
}

fn fetch_snapshot(framed: &mut TlsFramed, known_filter_version: u32, rt: &Handle) -> Result<(i64, u32, String, Vec<EntryRecord>), String> {
    send_req(framed, ClientPayload::GetSnapshot(GetSnapshotRequest { known_filter_version }), rt)?;
    let mut entries = Vec::new();
    let mut seen_fv: Option<u32> = None;
    loop {
        match recv_res(framed, rt)? {
            ServerPayload::SnapshotPage(page) => {
                if seen_fv.is_some_and(|prev| prev != page.filter_version) {
                    return Err("快照期间过滤版本发生变化".into());
                }
                seen_fv = Some(page.filter_version);
                let fv = page.filter_version;
                let json = page.filter_json;
                for meta in &page.entries {
                    entries.push(entry_from_proto(meta)?);
                }
                if page.done {
                    return Ok((page.head_rev, fv, json, entries));
                }
            }
            _ => return Err("快照请求返回了非快照消息".into()),
        }
    }
}

/// Pure snapshot merge planner: returns immediate base updates for converged
/// paths and download tasks for files that must be fetched from server. Paths
/// with local divergent edits keep their old base row so the normal diff step
/// generates per-path three-way Put operations afterward.
fn plan_snapshot_alignment(
    old_base: &HashMap<String, EntryRecord>,
    server: &HashMap<String, EntryRecord>,
    local: &HashMap<String, LocalFile>,
) -> (Vec<BaseEntryUpdate>, Vec<DownloadTask>) {
    let mut paths = HashSet::new();
    paths.extend(old_base.keys().cloned());
    paths.extend(server.keys().cloned());
    paths.extend(local.keys().cloned());

    let mut base_updates = Vec::new();
    let mut downloads = Vec::new();
    for path in paths {
        let b = old_base.get(&path);
        let s = server.get(&path);
        let l = local.get(&path);
        match s {
            Some(srv) if srv.kind == KIND_FILE => {
                let local_matches = l.is_some_and(|f| f.hash == srv.content_hash.unwrap_or_default() && f.record.size == srv.size);
                if local_matches {
                    base_updates.push(BaseEntryUpdate { path: path.clone(), delete: false, value: Some(entry_value_from_record(srv)) });
                } else {
                    let local_clean_or_absent = match l {
                        None => b.is_none() || matches!(b.map(|x| x.kind), Some(KIND_DELETED)),
                        Some(f) => b.and_then(|be| be.content_hash).is_some_and(|bh| bh == f.hash) && b.is_some_and(|be| be.size == f.record.size),
                    };
                    if local_clean_or_absent {
                        downloads.push(DownloadTask {
                            path: path.clone(),
                            size: srv.size.max(0) as u64,
                            mtime_ns: srv.mtime_ns,
                            hash: srv.content_hash.unwrap_or_default(),
                            entry_rev: srv.entry_rev,
                            source: "服务端".into(),
                        });
                        base_updates.push(BaseEntryUpdate { path: path.clone(), delete: false, value: Some(entry_value_from_record(srv)) });
                    }
                    // Divergent local file: leave base_entries[path] untouched so
                    // diff vs base produces a Put with true ancestor hash.
                }
            }
            _ => {
                if b.is_some() {
                    base_updates.push(BaseEntryUpdate { path: path.clone(), delete: true, value: None });
                }
            }
        }
    }
    (base_updates, downloads)
}

fn local_trash_file(root: &Path, rel: &str) -> Result<(), String> {
    let src = hoping_sync_core::rules::checked_join(root, rel)?;
    if !src.exists() {
        return Ok(());
    }
    let trash_root = root.join(LOCAL_TRASH_DIR);
    if let Ok(meta) = fs::symlink_metadata(&trash_root) {
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err("本机回收目录异常".into());
        }
    } else {
        fs::create_dir(&trash_root).map_err(|err| err.to_string())?;
    }
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
    let dest = trash_root.join(format!("{stamp}")).join(rel);
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(|err| err.to_string())?;
    }
    fs::rename(&src, &dest).map_err(|err| format!("移入本机回收目录失败 {rel}：{err}"))
}


#[derive(Clone)]
struct UploadWork {
    transfer_id: String,
    path: String,
    size: u64,
    mtime_ns: i64,
    content_hash: Vec<u8>,
    progress_credit: Option<u64>,
    missing_ranges: Vec<u64>,
}

impl UploadWork {
    fn pending_bytes(&self) -> u64 {
        self.missing_ranges.as_chunks::<2>().0.iter().map(|p| p[1].saturating_sub(p[0])).sum()
    }
}

/// Stand-in for the per-file fixed cost of an upload (fsync, staging rows,
/// finish transaction) expressed in "bytes of transfer time" so the LPT split
/// balances by file count as well as by size. Without it a group of many small
/// files looks cheap and becomes the slowest stream of the round.
const UPLOAD_FIXED_COST_BYTES: u64 = 1024 * 1024;

fn lpt_partition<T: Clone>(items: &[T], weights: &[u64], max_groups: usize) -> Vec<Vec<T>> {
    if items.is_empty() || max_groups <= 1 {
        return if items.is_empty() { Vec::new() } else { vec![items.to_vec()] };
    }
    let k = max_groups.min(items.len());
    let mut order: Vec<usize> = (0..items.len()).collect();
    order.sort_by(|&a, &b| weights[b].cmp(&weights[a]));
    let mut groups: Vec<Vec<T>> = vec![Vec::new(); k];
    let mut loads = vec![0u64; k];
    for idx in order {
        let best = (0..k).min_by_key(|&g| loads[g]).unwrap_or(0);
        groups[best].push(items[idx].clone());
        loads[best] = loads[best].saturating_add(weights[idx]);
    }
    groups.into_iter().filter(|g| !g.is_empty()).collect()
}

type GroupUploadResult = (Vec<String>, Vec<(String, String)>, u64);
type UploadSummary = (HashSet<String>, HashMap<String, String>, u64);


#[derive(Clone)]
struct UploadContext<'a> {
    rt: &'a Handle,
    pool: &'a HelperPool,
    upload_id: u64,
    progress: Option<WorkProgress>,
}

fn send_upload_data(
    framed: &mut TlsFramed,
    root: &Path,
    items: &[UploadWork],
    ctx: &UploadContext<'_>,
    skipped_paths: &mut Vec<String>,
) -> Result<u64, String> {
    let rt = ctx.rt;
    let server_caps = ctx.pool.caps;
    let progress = ctx.progress.clone();
    // Small-file packing is negotiated per connection: whole-file transfers up to
    // SMALL_PACK_MAX_FILE are buffered and sent as compressed packs, everything
    // else (large, partially resumed, delta-prefilled) keeps chunked upload.
    let packing = server_caps & CAP_ZSTD_SMALL != 0;
    let is_packable = |w: &UploadWork| {
        w.missing_ranges.len() == 2 && w.missing_ranges[0] == 0 && w.missing_ranges[1] == w.size
            && w.size > 0 && w.size <= SMALL_PACK_MAX_FILE
    };
    let mut bytes_uploaded = 0u64;
    let mut pack = SmallPackBuilder::default();
    let mut pack_items = 0u64;
    let mut pack_logical = 0u64;
    for w in items {
        if w.missing_ranges.is_empty() {
            if let Some(p) = &progress {
                p.bump("正在上传文件", 1, w.size);
            }
            continue;
        }
        if packing && is_packable(w) {
            pack.push(w);
            pack_items += 1;
            pack_logical += w.size;
            if pack.raw_bytes >= SMALL_PACK_TARGET_BYTES {
                bytes_uploaded += send_small_pack(framed, root, &mut pack, rt, skipped_paths)?;
                if let Some(p) = &progress {
                    p.bump("正在打包上传小文件", pack_items, pack_logical);
                }
                pack_items = 0;
                pack_logical = 0;
            }
            continue;
        }
        let full = root.join(&w.path);
        // A file that vanished or changed since it was queued must not fail the
        // whole batch: its queued upload is stale. Skip it and let the next round
        // recompute the diff (a vanished file drops out of the outbox, an edited
        // one is re-queued with its new content).
        let mut file = match File::open(&full) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                skipped_paths.push(w.path.clone());
                continue;
            }
            Err(err) => return Err(format!("打开待上传文件失败 {}：{err}", w.path)),
        };
        let before = file.metadata().map_err(|err| err.to_string())?;
        if before.len() != w.size || system_time_to_nanos(before.modified().map_err(|err| err.to_string())?) != w.mtime_ns {
            skipped_paths.push(w.path.clone());
            continue;
        }
        let mut chunk = BytesMut::with_capacity(WIRE_CHUNK_SIZE as usize);
        for pair in w.missing_ranges.as_chunks::<2>().0.iter() {
            let (start, end) = (pair[0], pair[1]);
            let mut offset = start;
            file.seek(SeekFrom::Start(start)).map_err(|err| err.to_string())?;
            while offset < end {
                let len = ((end - offset) as usize).min(WIRE_CHUNK_SIZE as usize);
                chunk.resize(len, 0);
                file.read_exact(&mut chunk[..]).map_err(|err| err.to_string())?;
                let frame = ClientEnvelope { payload: Some(ClientPayload::UploadChunk(UploadChunk {
                    transfer_id: w.transfer_id.clone(), offset, data: chunk.split().freeze(),
                })) };
                rt.block_on(with_io_timeout(framed.send_no_flush(&frame)))?.map_err(|err| err.to_string())?;
                bytes_uploaded += len as u64;
                if let Some(p) = &progress {
                    p.bump_bytes("正在上传文件", len as u64);
                }
                offset += len as u64;
            }
        }
        let after = file.metadata().map_err(|err| err.to_string())?;
        if after.len() != w.size || system_time_to_nanos(after.modified().map_err(|err| err.to_string())?) != w.mtime_ns {
            return Err(format!("文件在上传读取期间发生变化：{}", w.path));
        }
        if let (Some(meter), Some(credit)) = (&progress, w.progress_credit) {
            meter.bump("正在上传文件", 1, credit);
        }
    }
    if !pack.pending.is_empty() {
        bytes_uploaded += send_small_pack(framed, root, &mut pack, rt, skipped_paths)?;
        if let Some(p) = &progress {
            p.bump("正在打包上传小文件", pack_items, pack_logical);
        }
    }
    // Flush all buffered frames before signalling completion. Pack frames are data
    // frames like `UploadChunk`, so their ids join this single `FinishUploads`.
    rt.block_on(with_io_timeout(framed.flush()))?.map_err(|err| err.to_string())?;
    Ok(bytes_uploaded)
}

fn finish_uploads(framed: &mut TlsFramed, items: &[UploadWork], ctx: &UploadContext<'_>, bytes_uploaded: u64) -> Result<GroupUploadResult, String> {
    let finish_ids = items.iter().map(|item| item.transfer_id.clone()).collect();
    let progress = &ctx.progress;
    let rt = ctx.rt;
    send_req(framed, ClientPayload::FinishUploads(FinishUploadsRequest { transfer_ids: finish_ids }), rt)?;
    if let Some(p) = progress {
        p.notify("服务端正在核验上传批次", &format!("本组 {} 个文件", items.len()));
    }
    let fin = recv_uploads_finished(framed, rt)?;
    if let Some(p) = progress {
        p.notify("上传批次核验完成", "");
    }
    let mut ok = Vec::new();
    let mut failed = Vec::new();
    for r in fin.results {
        if r.ok { ok.push(r.transfer_id); } else { failed.push((r.transfer_id, r.error)); }
    }
    Ok((ok, failed, bytes_uploaded))
}

/// Whole-file small transfers waiting to be compressed into one `SmallPackUpload`.
#[derive(Default)]
struct SmallPackBuilder {
    pending: Vec<UploadWork>,
    raw_bytes: u64,
}

impl SmallPackBuilder {
    fn push(&mut self, w: &UploadWork) {
        self.raw_bytes += w.size;
        self.pending.push(w.clone());
    }
}

/// zstd level for small-file packs: low levels keep compression cheap on
/// incompressible data while still removing the redundancy typical of text.
const SMALL_PACK_ZSTD_LEVEL: i32 = 1;

/// Reads the buffered files, compresses them into a single pack frame and
/// returns the compressed size. The frame is a data frame like `UploadChunk`;
/// the caller's `FinishUploads` already lists every item of the group.
fn send_small_pack(
    framed: &mut TlsFramed,
    root: &Path,
    pack: &mut SmallPackBuilder,
    rt: &Handle,
    skipped_paths: &mut Vec<String>,
) -> Result<u64, String> {
    let mut payload = Vec::with_capacity(pack.raw_bytes as usize);
    let mut entries = Vec::with_capacity(pack.pending.len());
    for w in &pack.pending {
        let path = root.join(&w.path);
        // A file that vanished since it was queued must not fail the whole pack.
        // It is skipped and reported; the next round recomputes the diff.
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                skipped_paths.push(w.path.clone());
                continue;
            }
            Err(err) => return Err(format!("打开待打包文件失败 {}：{err}", w.path)),
        };
        let before = file.metadata().map_err(|err| err.to_string())?;
        if before.len() != w.size || system_time_to_nanos(before.modified().map_err(|err| err.to_string())?) != w.mtime_ns {
            skipped_paths.push(w.path.clone());
            continue;
        }
        let start = payload.len();
        std::io::Read::read_to_end(&mut file, &mut payload).map_err(|err| err.to_string())?;
        if (payload.len() - start) as u64 != w.size {
            skipped_paths.push(w.path.clone());
            payload.truncate(start);
            continue;
        }
        entries.push(SmallPackEntry {
            transfer_id: w.transfer_id.clone(),
            path: w.path.clone(),
            size: w.size,
            mtime_ns: w.mtime_ns,
            content_hash: w.content_hash.clone(),
            offset: start as u64,
        });
    }
    if entries.is_empty() {
        // Every file of the pack was skipped: there is nothing to send.
        pack.pending.clear();
        pack.raw_bytes = 0;
        return Ok(0);
    }
    let compressed = zstd::bulk::compress(&payload, SMALL_PACK_ZSTD_LEVEL).map_err(|err| format!("打包压缩失败：{err}"))?;
    let sent = compressed.len() as u64;
    send_req(framed, ClientPayload::SmallPackUpload(SmallPackUpload {
        codec: "zstd".into(),
        uncompressed_size: payload.len() as u64,
        payload: Bytes::from(compressed),
        entries,
    }), rt)?;
    pack.pending.clear();
    pack.raw_bytes = 0;
    Ok(sent)
}

fn upload_parts(work: &[UploadWork]) -> Vec<UploadWork> {
    let mut parts = Vec::new();
    for item in work {
        if item.pending_bytes() <= DL_RANGE_SIZE {
            parts.push(item.clone());
            continue;
        }
        let mut credit = item.progress_credit;
        for pair in item.missing_ranges.as_chunks::<2>().0 {
            let mut start = pair[0];
            while start < pair[1] {
                let end = start.saturating_add(DL_RANGE_SIZE).min(pair[1]);
                let mut part = item.clone();
                part.progress_credit = credit.take();
                part.missing_ranges = vec![start, end];
                parts.push(part);
                start = end;
            }
        }
    }
    parts
}

fn upload_helper(
    cfg: &ClientEngineConfig, root: &Path, group: &[UploadWork], ctx: &UploadContext<'_>, skipped: &mut Vec<String>,
) -> Result<GroupUploadResult, String> {
    let mut stream = ctx.pool.take(cfg, ctx.rt)?;
    if ctx.upload_id != 0 {
        send_req(&mut stream, ClientPayload::JoinUpload(JoinUpload { upload_id: ctx.upload_id }), ctx.rt)?;
        let bytes = send_upload_data(&mut stream, root, group, ctx, skipped)?;
        send_req(&mut stream, ClientPayload::FinishUploads(FinishUploadsRequest::default()), ctx.rt)?;
        if !recv_uploads_finished(&mut stream, ctx.rt)?.results.is_empty() {
            return Err("辅助流返回意外的收尾结果".into());
        }
        ctx.pool.put(stream);
        return Ok((Vec::new(), Vec::new(), bytes));
    }
    let request = group.iter().map(|item| PrepareItem {
        transfer_id: item.transfer_id.clone(), path: item.path.clone(), size: item.size,
        mtime_ns: item.mtime_ns, content_hash: item.content_hash.clone(), block_hashes: Vec::new(),
    }).collect();
    let prepared = send_prepare(&mut stream, request, ctx.rt)?;
    let mut active = Vec::new();
    let mut converged = Vec::new();
    let by_id: HashMap<_, _> = group.iter().map(|item| (item.transfer_id.as_str(), item)).collect();
    for item in prepared.items {
        if item.skip_upload {
            converged.push(item.transfer_id);
        } else {
            let mut task = (*by_id.get(item.transfer_id.as_str()).ok_or("未知上传标识")?).clone();
            task.missing_ranges = item.missing_ranges;
            active.push(task);
        }
    }
    let bytes = send_upload_data(&mut stream, root, &active, ctx, skipped)?;
    let (mut done, failed, bytes) = finish_uploads(&mut stream, &active, ctx, bytes)?;
    done.extend(converged);
    Ok((done, failed, bytes))
}

fn upload_multi(
    session_framed: &mut TlsFramed,
    cfg: &ClientEngineConfig,
    root: &Path,
    work: Vec<UploadWork>,
    ctx: &UploadContext<'_>,
    skipped_paths: &mut Vec<String>,
) -> Result<UploadSummary, String> {
    let streams = cfg.transfer_streams.clamp(1, 8);
    let parts = if ctx.upload_id != 0 && streams > 1 { upload_parts(&work) } else { work.clone() };
    let weights: Vec<_> = parts.iter().map(|item| item.pending_bytes().saturating_add(UPLOAD_FIXED_COST_BYTES)).collect();
    let groups = lpt_partition(&parts, &weights, streams);
    let main = groups.first().map_or(&[][..], Vec::as_slice);
    let mut done = HashSet::new();
    let mut failed = HashMap::new();
    let mut bytes = 0;
    std::thread::scope(|scope| -> Result<(), String> {
        let mut handles = Vec::new();
        for group in groups.iter().skip(1) {
            handles.push(scope.spawn(move || {
                let mut skipped = Vec::new();
                let outcome = upload_helper(cfg, root, group, ctx, &mut skipped);
                (group, outcome, skipped)
            }));
        }
        bytes += send_upload_data(session_framed, root, main, ctx, skipped_paths)?;
        for handle in handles {
            let (group, outcome, skipped) = handle.join().map_err(|_| "并行上传线程异常")?;
            skipped_paths.extend(skipped);
            match outcome {
                Ok((success, errors, sent)) => {
                    done.extend(success);
                    failed.extend(errors);
                    bytes += sent;
                }
                Err(err) if ctx.upload_id != 0 => return Err(err),
                Err(err) => {
                    for item in group {
                        failed.insert(item.transfer_id.clone(), err.clone());
                    }
                }
            }
        }
        Ok(())
    })?;
    let finish = if ctx.upload_id != 0 { work.as_slice() } else { main };
    let (success, errors, sent) = finish_uploads(session_framed, finish, ctx, bytes)?;
    done.extend(success);
    failed.extend(errors);
    Ok((done, failed, sent))
}

/// GCRA-style slot schedule shared by all download streams. Each upcoming chunk
/// reserves a slot `[start, start + bytes/rate)` on one global timeline; callers
/// sleep until `start` before reading. Slots never overlap across threads and when
/// `now` is already past `next_time` (naturally slow link) no extra sleep is added.
struct RateSchedule {
    rate_bps: f64,
    next_time: Instant,
}

impl RateSchedule {
    fn new(rate_bps: f64, now: Instant) -> Self {
        Self { rate_bps, next_time: now }
    }

    fn reserve_at(&mut self, now: Instant, bytes: u64) -> Duration {
        let start = if self.next_time > now { self.next_time } else { now };
        self.next_time = start + Duration::from_secs_f64(bytes as f64 / self.rate_bps);
        start.saturating_duration_since(now)
    }
}

struct RateLimiter {
    schedule: Mutex<RateSchedule>,
}

impl RateLimiter {
    fn new(limit_kbps: u64) -> Option<Self> {
        if limit_kbps == 0 {
            return None;
        }
        let rate_bps = limit_kbps as f64 * 125.0;
        Some(Self { schedule: Mutex::new(RateSchedule::new(rate_bps, Instant::now())) })
    }

    fn throttle(&self, expected_bytes: u64) {
        if expected_bytes == 0 {
            return;
        }
        let now = Instant::now();
        let wait = self.schedule.lock().unwrap_or_else(|e| e.into_inner()).reserve_at(now, expected_bytes);
        if !wait.is_zero() {
            std::thread::sleep(wait);
        }
    }
}

struct DownloadInputs<'a> {
    local: &'a HashMap<String, LocalFile>,
    progress: &'a Option<ProgressCallback>,
    verified: &'a Arc<small::VerifiedParts>,
}

fn download_multi(
    session: &mut Session,
    cfg: &ClientEngineConfig,
    root: &Path,
    tasks: Vec<DownloadTask>,
    rt: &Handle,
    inputs: DownloadInputs<'_>,
) -> Result<(u64, usize), String> {
    let DownloadInputs { local, progress: progress_cb, verified } = inputs;
    if tasks.is_empty() {
        return Ok((0, 0));
    }
    let limiter = RateLimiter::new(cfg.download_limit_kbps);
    let limiter = limiter.as_ref();
    let total_bytes: u64 = tasks.iter().map(|t| t.size).sum();
    let progress = WorkProgress::new(progress_cb, tasks.len() as u64, total_bytes, "正在下载文件");
    let pool = &session.pool;
    let session_framed = &mut session.framed;
    if pool.caps & CAP_RANGE_DOWNLOAD == 0 {
        // Legacy server: whole-file download, one file per stream, no resume.
        if tasks.len() < 2 || cfg.transfer_streams <= 1 {
            let n = tasks.len();
            let bytes = download_files(session_framed, root, &tasks, rt, progress.clone(), limiter)?;
            return Ok((bytes, n));
        }
        let weights: Vec<u64> = tasks.iter().map(|t| t.size.max(1)).collect();
        let groups = lpt_partition(&tasks, &weights, cfg.transfer_streams.clamp(1, 8));
        if groups.len() <= 1 {
            let n = tasks.len();
            let bytes = download_files(session_framed, root, &tasks, rt, progress.clone(), limiter)?;
            return Ok((bytes, n));
        }
        let (first_group, rest_groups) = groups.split_first().unwrap();
        return std::thread::scope(|scope| -> Result<(u64, usize), String> {
            let mut handles = Vec::new();
            for g in rest_groups {
                let progress = progress.clone();
                handles.push(scope.spawn(move || -> Result<(u64, usize), String> {
                    let mut helper = pool.take(cfg, rt)?;
                    let n = g.len();
                    let bytes = download_files(&mut helper, root, g, rt, progress.clone(), limiter)?;
                    pool.put(helper);
                    Ok((bytes, n))
                }));
            }
            let (mut total_bytes, mut total_n) = {
                let b = download_files(session_framed, root, first_group, rt, progress.clone(), limiter)?;
                (b, first_group.len())
            };
            for h in handles {
                let (b, n) = h.join().map_err(|_| "并行下载线程异常".to_string())??;
                total_bytes += b;
                total_n += n;
            }
            Ok((total_bytes, total_n))
        });
    }
    let context = DownloadContext { cfg, root, tasks: &tasks, rt, progress, limiter, pool, local };
    download_ranges_multi(session_framed, context, verified)
}

/// Range size for downloads (multiple of LEAF_SIZE, so range leaf hashes compose).
const DL_RANGE_SIZE: u64 = 32 * 1024 * 1024;

const RANGE_DL_REQ_ITEMS: usize = 8;
const RANGE_DL_REQ_BYTES: u64 = 64 * 1024 * 1024;
const RANGE_DL_MAX_INFLIGHT_REQS: usize = 4;
const RANGE_DL_INFLIGHT_BYTES: u64 = 256 * 1024 * 1024;

type StageShared = (Arc<File>, Arc<RangeManifest>);

#[derive(Clone, Debug)]
struct RangeWork {
    task_index: usize,
    start: u64,
    end: u64,
}

/// Persisted per-range leaf hashes of an in-progress multi-range download, so a
/// later attempt can tell which byte ranges of the staged file are already good
/// without downloading them again. Stored next to the staged file and updated
/// atomically after every finished range, so a process kill never corrupts it.
struct RangeManifest {
    path: PathBuf,
    entries: std::sync::Mutex<BTreeMap<(u64, u64), Vec<Digest>>>,
    io_lock: std::sync::Mutex<()>,
}

impl RangeManifest {
    fn load(stage_path: &Path) -> Result<Self, String> {
        let path = PathBuf::from(format!("{}.ranges.json", stage_path.display()));
        let mut entries = BTreeMap::new();
        if let Ok(text) = fs::read_to_string(&path) {
            if let Ok(saved) = serde_json::from_str::<BTreeMap<String, Vec<String>>>(&text) {
                for (k, leaves_hex) in saved {
                    if let Some((s, e)) = parse_range_key(&k) {
                        let leaves: Option<Vec<Digest>> = leaves_hex.iter().map(|h| digest_from_hex(h).ok()).collect();
                        if let Some(leaves) = leaves {
                            entries.insert((s, e), leaves);
                        }
                    }
                }
            }
        }
        if let Ok(log) = fs::read_to_string(path.with_extension("log")) {
            for line in log.lines() {
                if let Ok((start, end, leaves)) = serde_json::from_str::<(u64, u64, Vec<Digest>)>(line) {
                    entries.insert((start, end), leaves);
                }
            }
        }
        Ok(Self { path, entries: std::sync::Mutex::new(entries), io_lock: std::sync::Mutex::new(()) })
    }

    fn get(&self, start: u64, end: u64) -> Option<Vec<Digest>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).get(&(start, end)).cloned()
    }

    fn insert(&self, start: u64, end: u64, leaves: Vec<Digest>) -> Result<(), String> {
        let _io = self.io_lock.lock().unwrap_or_else(|err| err.into_inner());
        let mut entries = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        let count = entries.len() + 1;
        if count <= 4 || count.is_power_of_two() {
            entries.insert((start, end), leaves);
            let snapshot = self.snapshot_json(&entries)?;
            if let Err(err) = self.write_atomic_inner(&snapshot) {
                entries.remove(&(start, end));
                return Err(err);
            }
            return Ok(());
        }
        let mut log = OpenOptions::new().create(true).append(true).open(self.path.with_extension("log"))
            .map_err(|err| err.to_string())?;
        let record = serde_json::to_string(&(start, end, &leaves)).map_err(|err| err.to_string())?;
        writeln!(log, "\n{record}").and_then(|_| log.sync_data()).map_err(|err| err.to_string())?;
        entries.insert((start, end), leaves);
        Ok(())
    }

    fn snapshot_json(&self, entries: &BTreeMap<(u64, u64), Vec<Digest>>) -> Result<String, String> {
        let snapshot: BTreeMap<String, Vec<String>> = entries
            .iter()
            .map(|((s, e), ls)| (format!("{s}-{e}"), ls.iter().map(|d| hex_digest(d)).collect::<Vec<_>>()))
            .collect();
        serde_json::to_string(&snapshot).map_err(|err| err.to_string())
    }

    fn write_atomic(&self, json: &str) -> Result<(), String> {
        let _io = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.write_atomic_inner(json)
    }

    fn write_atomic_inner(&self, json: &str) -> Result<(), String> {
        let tmp = self.path.with_extension("tmp");
        {
            let mut f = File::create(&tmp).map_err(|err| err.to_string())?;
            f.write_all(json.as_bytes()).map_err(|err| err.to_string())?;
            f.sync_all().map_err(|err| err.to_string())?;
        }
        fs::rename(&tmp, &self.path).map_err(|err| err.to_string())?;
        let _ = fs::remove_file(self.path.with_extension("log"));
        Ok(())
    }

    fn remove_file(&self) {
        let _ = fs::remove_file(&self.path);
        let _ = fs::remove_file(self.path.with_extension("tmp"));
        let _ = fs::remove_file(self.path.with_extension("log"));
    }
}

fn parse_range_key(key: &str) -> Option<(u64, u64)> {
    let (s, e) = key.split_once('-')?;
    Some((s.parse().ok()?, e.parse().ok()?))
}

static HELPER_STREAM_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_helper_client_id() -> String {
    format!("multi-dl-{}-{}", std::process::id(), HELPER_STREAM_SEQ.fetch_add(1, Ordering::Relaxed))
}

/// Deterministic per (path, version) temp file for a small/medium single-range
/// download, so an already-verified temp survives a failed round and is reused.
fn small_stage_file(stage_dir: &Path, path: &str, hash: &Digest) -> PathBuf {
    let path_tag = hex_digest(blake3::hash(path.as_bytes()).as_bytes());
    stage_dir.join(format!("dl-one-{}-{}.part", &path_tag[..12], hex_digest(&hash[..16])))
}

/// Verifies a small staged file's full protocol content hash without trusting its name.
fn small_file_matches_hash(path: &Path, size: u64, expected: &Digest) -> bool {
    let Ok(f) = File::open(path) else { return false };
    if f.metadata().map(|m| m.len()).unwrap_or(u64::MAX) != size {
        return false;
    }
    if size == 0 {
        return content_hash_from_leaves(0, &[leaf_hash(&[])]).map(|h| h == *expected).unwrap_or(false);
    }
    let mut reader = f;
    let mut hasher = ContentHasher::new(size);
    let mut buf = vec![0u8; LEAF_SIZE as usize];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => if hasher.update(&buf[..n]).is_err() { return false },
            Err(_) => return false,
        }
    }
    hasher.finalize().map(|h| h == *expected).unwrap_or(false)
}

/// Removes download leftovers (orphan staged ranges/manifests or unreferenced
/// small temp files) that are no longer referenced and have not been touched for
/// 7 days. Never fails the download: best-effort housekeeping only.
fn sweep_stale_download_staging(stage_dir: &Path, keep: &std::collections::HashSet<PathBuf>) {
    const MAX_AGE_SECS: u64 = 7 * 24 * 3600;
    let Ok(entries) = fs::read_dir(stage_dir) else { return };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let path = entry.path();
        if keep.contains(&path) {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !(name.starts_with("dl-ranged-") || name.starts_with("dl-one-")) {
            continue;
        }
        let fresh = entry.metadata().ok().and_then(|m| m.modified().ok())
            .and_then(|t| now.duration_since(t).ok())
            .map(|d| d.as_secs() < MAX_AGE_SECS)
            .unwrap_or(true);
        if !fresh {
            let _ = fs::remove_file(&path);
        }
    }
}

fn ensure_stage_dir(root: &Path) -> Result<PathBuf, String> {
    let stage_dir = root.join(LOCAL_STAGE_DIR);
    if let Ok(meta) = fs::symlink_metadata(&stage_dir) {
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err("本机暂存目录异常".into());
        }
    } else {
        fs::create_dir(&stage_dir).map_err(|err| err.to_string())?;
    }
    Ok(stage_dir)
}

/// Name of the single staged file for (path, version) of a multi-range download.
fn ranged_stage_file(stage_dir: &Path, path: &str, hash: &Digest) -> PathBuf {
    let path_tag = hex_digest(blake3::hash(path.as_bytes()).as_bytes());
    stage_dir.join(format!("dl-ranged-{}-{}.part", &path_tag[..12], hex_digest(&hash[..16])))
}

fn push_chunk_leaves(leaf_buf: &mut Vec<u8>, mut data: &[u8], leaves: &mut Vec<Digest>) {
    let leaf_size = LEAF_SIZE as usize;
    if !leaf_buf.is_empty() {
        let count = (leaf_size - leaf_buf.len()).min(data.len());
        leaf_buf.extend_from_slice(&data[..count]);
        if leaf_buf.len() < leaf_size {
            return;
        }
        leaves.push(leaf_hash(leaf_buf));
        leaf_buf.clear();
        data = &data[count..];
    }
    let full = data.chunks_exact(leaf_size);
    leaf_buf.extend_from_slice(full.remainder());
    leaves.extend(full.map(leaf_hash));
}

/// Reads `[start, end)` from `path` and computes its leaf hashes. Used when
/// validating cached ranges of a resumed download.
fn read_range_leaves(path: &Path, start: u64, end: u64) -> Result<Vec<Digest>, String> {
    let mut file = File::open(path).map_err(|err| err.to_string())?;
    file.seek(SeekFrom::Start(start)).map_err(|err| err.to_string())?;
    let mut left = end - start;
    let mut buf = Vec::with_capacity(LEAF_SIZE as usize);
    let mut leaves = Vec::new();
    while left > 0 {
        let want = left.min(LEAF_SIZE) as usize;
        buf.clear();
        buf.resize(want, 0);
        file.read_exact(&mut buf).map_err(|err| err.to_string())?;
        leaves.push(leaf_hash(&buf));
        left -= want as u64;
    }
    Ok(leaves)
}

/// Reads one pipelined range response for `[start, end)` — the `expected_index`-th
/// item of a request batch already sent on `framed` — calling `sink(offset, bytes)`
/// for each chunk. Verifies the range header (path version, offset, file size,
/// expected hash) and contiguity/length of chunks, and checks that the BLAKE3 of
/// the range matches what the server reports. Returns the network bytes received.
fn recv_one_item_range_from_server(
    framed: &mut TlsFramed,
    task: &DownloadTask,
    range: &RangeWork,
    expected_index: u32,
    rt: &Handle,
    limiter: Option<&RateLimiter>,
    mut sink: impl FnMut(u64, &[u8]) -> Result<(), String>,
) -> Result<u64, String> {
    let start = range.start;
    let len = range.end - start;
    let mut hasher = blake3::Hasher::new();
    let mut received = 0u64;
    match recv_res(framed, rt)? {
        ServerPayload::DownloadFileStart(s) if s.index == expected_index => {
            if s.path != task.path || s.offset != start || s.size != task.size || s.content_hash != task.hash.as_slice() {
                return Err(format!("下载范围头与请求不符：{}（文件可能在下载前被修改）", task.path));
            }
        }
        _ => return Err("下载流缺少范围头".into()),
    }
    loop {
        if let Some(l) = limiter {
            l.throttle(len.saturating_sub(received).min(LEAF_SIZE));
        }
        match recv_res(framed, rt)? {
            ServerPayload::DownloadChunk(c) if c.index == expected_index => {
                if c.offset != start + received || c.data.is_empty() || received + c.data.len() as u64 > len {
                    return Err("下载块偏移或长度超出请求范围".into());
                }
                hasher.update(&c.data);
                sink(start + received, &c.data)?;
                received += c.data.len() as u64;
            }
            ServerPayload::DownloadFileEnd(end_msg) if end_msg.index == expected_index => {
                // Whole-file requests (length 0, i.e. an empty file) report the
                // protocol content hash, checked by the caller instead.
                if len > 0 {
                    let local: [u8; 32] = hasher.finalize().into();
                    if end_msg.content_hash != local.as_slice() {
                        return Err("下载范围摘要与服务端不符".into());
                    }
                }
                break;
            }
            _ => return Err("下载范围消息顺序异常".into()),
        }
    }
    if received != len {
        return Err(format!("下载范围字节数不完整：收到 {received}，应为 {len}"));
    }
    Ok(received)
}

#[derive(Default)]
struct RangeAttempt {
    reading: bool,
    bytes: u64,
}

struct RangeQueue {
    pending: VecDeque<RangeWork>,
    retries: HashMap<(usize, u64), u32>,
    workers: usize,
    failures: Vec<String>,
    aborted: bool,
}

impl RangeQueue {
    fn fill(&mut self, window: &mut VecDeque<RangeWork>) {
        if self.aborted {
            return;
        }
        let limit = (window.len() + self.pending.len().div_ceil(self.workers))
            .min(RANGE_DL_REQ_ITEMS * RANGE_DL_MAX_INFLIGHT_REQS);
        let mut bytes: u64 = window.iter().map(|range| range.end - range.start).sum();
        while window.len() < limit {
            let Some(next) = self.pending.front() else { break };
            let length = next.end - next.start;
            if bytes + length > RANGE_DL_INFLIGHT_BYTES {
                break;
            }
            bytes += length;
            window.push_back(self.pending.pop_front().unwrap());
        }
    }

    fn retry(&mut self, window: VecDeque<RangeWork>, attempt: &RangeAttempt, error: String) {
        let mut remaining = window.into_iter();
        if attempt.reading {
            if let Some(failed) = remaining.next() {
                let retries = self.retries.entry((failed.task_index, failed.start)).or_default();
                *retries += 1;
                if *retries > SMALL_ITEM_MAX_RETRIES {
                    self.failures.push(error);
                } else {
                    self.pending.push_back(failed);
                }
            }
        }
        self.pending.extend(remaining);
    }
}

struct RangeWorker<'a> {
    queue: &'a Mutex<RangeQueue>,
    files: &'a HashMap<usize, StageShared>,
    tasks: &'a [DownloadTask],
    cfg: &'a ClientEngineConfig,
    pool: &'a HelperPool,
    rt: &'a Handle,
    progress: Option<WorkProgress>,
    limiter: Option<&'a RateLimiter>,
}

impl RangeWorker<'_> {
    fn run(&self, mut main: Option<&mut TlsFramed>) -> (u64, bool) {
        let mut dirty = false;
        let mut owned = None;
        let mut bytes = 0;
        let mut failures = 0u32;
        loop {
            let mut window = VecDeque::new();
            self.queue.lock().unwrap_or_else(|err| err.into_inner()).fill(&mut window);
            if window.is_empty() {
                break;
            }
            let mut attempt = RangeAttempt::default();
            let result = (|| {
                let framed = match main.as_deref_mut() {
                    Some(stream) => stream,
                    None => {
                        if owned.is_none() {
                            owned = Some(self.pool.take(self.cfg, self.rt)?);
                        }
                        owned.as_mut().unwrap()
                    }
                };
                download_ranges_on_conn(framed, self, &mut window, &mut attempt)
            })();
            bytes += attempt.bytes;
            if let Err(error) = result {
                dirty |= main.take().is_some();
                owned = None;
                if attempt.reading {
                    failures = 0;
                } else {
                    failures += 1;
                }
                {
                    let mut queue = self.queue.lock().unwrap_or_else(|err| err.into_inner());
                    if failures >= SMALL_MAX_CONN_OPEN_FAILURES {
                        queue.failures.push(format!("范围下载连接连续失败：{error}"));
                        queue.aborted = true;
                        break;
                    }
                    queue.retry(window, &attempt, error);
                }
                if failures > 0 {
                    std::thread::sleep(Duration::from_millis((200u64 << failures).min(5000)));
                }
            } else {
                failures = 0;
            }
        }
        if let Some(stream) = owned {
            self.pool.put(stream);
        }
        (bytes, dirty)
    }
}

/// Downloads the assigned ranges of multi-range files into their shared staged
/// file using positional writes, computing each range's leaf hashes on the fly
/// and persisting them in the manifest. Ranges are requested in pipelined
/// batches — the server answers requests in order on one connection — so the
/// next range starts transferring without a round-trip gap. Stops at the first
/// connection error and returns the ranges completed so far (already recorded
/// in the manifest).
fn download_ranges_on_conn(
    framed: &mut TlsFramed, worker: &RangeWorker<'_>, work: &mut VecDeque<RangeWork>, attempt: &mut RangeAttempt,
) -> Result<(), String> {
    let tasks = worker.tasks;
    let rt = worker.rt;
    let mut in_flight = VecDeque::new();
    let mut in_flight_bytes = 0u64;
    let mut sent = 0usize;
    let mut leaf_buf = Vec::new();
    loop {
        while sent < work.len() && in_flight.len() < RANGE_DL_MAX_INFLIGHT_REQS {
            let budget = RANGE_DL_REQ_BYTES.min(RANGE_DL_INFLIGHT_BYTES.saturating_sub(in_flight_bytes));
            let mut req_bytes = 0u64;
            let mut items = Vec::new();
            let task_index = work[sent].task_index;
            for range in work.iter().skip(sent).take(RANGE_DL_REQ_ITEMS) {
                if range.task_index != task_index {
                    break;
                }
                let length = range.end - range.start;
                if req_bytes + length > budget && (!items.is_empty() || !in_flight.is_empty()) {
                    break;
                }
                let task = &tasks[range.task_index];
                items.push(DownloadItem {
                    path: task.path.clone(),
                    expected_hash: task.hash.to_vec(),
                    mtime_ns: task.mtime_ns,
                    offset: range.start,
                    length,
                });
                req_bytes += length;
            }
            if items.is_empty() {
                break;
            }
            let count = items.len();
            send_req(framed, ClientPayload::DownloadFiles(DownloadFilesRequest { items }), rt)?;
            sent += count;
            in_flight_bytes += req_bytes;
            in_flight.push_back((count, req_bytes));
        }

        let Some((count, req_bytes)) = in_flight.pop_front() else { break };
        for req_idx in 0..count {
            let range = &work[0];
            let task = &tasks[range.task_index];
            let (file, manifest) = worker.files.get(&range.task_index).ok_or("缺少范围暂存文件")?;
            leaf_buf.clear();
            let mut leaves = Vec::with_capacity((range.end - range.start).div_ceil(LEAF_SIZE) as usize);
            attempt.reading = true;
            let got = recv_one_item_range_from_server(
                framed, task, range, req_idx as u32, rt, worker.limiter,
                |off, data| {
                    hoping_sync_core::file_io::write_at_pos(file, off, data)?;
                    push_chunk_leaves(&mut leaf_buf, data, &mut leaves);
                    Ok(())
                },
            )?;
            if !leaf_buf.is_empty() {
                leaves.push(leaf_hash(&leaf_buf));
            }
            manifest.insert(range.start, range.end, leaves)?;
            work.pop_front();
            sent -= 1;
            attempt.bytes += got;
            attempt.reading = false;
            if let Some(meter) = &worker.progress {
                meter.bump("正在分块下载大文件", 0, got);
            }
        }
        in_flight_bytes -= req_bytes;
        worker.queue.lock().unwrap_or_else(|err| err.into_inner()).fill(work);
    }
    Ok(())
}

fn place_staged_file(full_path: &Path, target: &Path) -> Result<(), String> {
    #[cfg(not(unix))]
    if target.exists() {
        fs::remove_file(target).map_err(|err| err.to_string())?;
    }
    fs::rename(full_path, target).map_err(|err| format!("本地原子落盘失败 {}：{err}", target.display()))
}

fn verify_target_path(root: &Path, rel: &str) -> Result<PathBuf, String> {
    let target = ensure_parent_dirs(root, rel)?;
    if let Ok(meta) = fs::symlink_metadata(&target) {
        if meta.is_dir() || meta.file_type().is_symlink() {
            return Err(format!("下载目标被目录或链接占用：{rel}"));
        }
    }
    Ok(target)
}

struct DownloadContext<'a> {
    cfg: &'a ClientEngineConfig,
    root: &'a Path,
    tasks: &'a [DownloadTask],
    rt: &'a Handle,
    progress: Option<WorkProgress>,
    limiter: Option<&'a RateLimiter>,
    pool: &'a HelperPool,
    local: &'a HashMap<String, LocalFile>,
}

/// Multi-range download with resume. Small files (<= DL_RANGE_SIZE, one range)
/// stream into private temp files and are verified by their full content hash.
/// Larger files are preallocated once per (path, version), filled by parallel
/// connections writing at their offsets, and tracked by a leaf-hash manifest so
/// later attempts only fetch ranges that are not already complete on disk.
///
/// Nothing is moved into the sync root unless EVERY task in this call succeeded;
/// partial progress stays in the stage directory for the next attempt, keeping
/// base/local bookkeeping in step with what was placed.
fn download_ranges_multi(
    session_framed: &mut TlsFramed, context: DownloadContext<'_>, verified: &Arc<small::VerifiedParts>,
) -> Result<(u64, usize), String> {
    let DownloadContext { cfg, root, tasks, rt, progress, limiter, pool, local } = context;
    let stage_dir = ensure_stage_dir(root)?;
    let mut net_bytes = 0u64;
    let mut failures: Vec<String> = Vec::new();
    let mut main_ok = true;

    // 1. Small/medium files (one range <= DL_RANGE_SIZE): deterministic temp per
    //    (path, hash). Verified temps from earlier failed rounds are reused after
    //    a full hash check; missing ones are pulled from a shared batch queue by
    //    up to `transfer_streams` connections with per-connection reconnect and
    //    pipelined batch requests.
    let mut ready_small: Vec<(usize, PathBuf)> = Vec::new();
    let mut small_todo: Vec<usize> = Vec::new();
    let mut keep_stage: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    if let Some(p) = &progress {
        p.notify("正在核验已暂存的下载文件", "");
    }
    let mut cached_items = 0u64;
    let mut cached_bytes = 0u64;
    let mut ranged = Vec::new();
    let wanted: HashSet<_> = tasks.iter().map(|task| task.hash).collect();
    let candidates: HashMap<_, _> = local.values().filter(|file| wanted.contains(&file.hash)).map(|file| (file.hash, file)).collect();
    for (task_index, task) in tasks.iter().enumerate() {
        let tmp = small_stage_file(&stage_dir, &task.path, &task.hash);
        keep_stage.insert(tmp.clone());
        let cached = verified.take(&tmp, task);
        if cached || small_file_matches_hash(&tmp, task.size, &task.hash)
            || candidates.get(&task.hash).is_some_and(|source| reuse::local_copy(root, source, task, &tmp)) {
            let file = OpenOptions::new().write(true).open(&tmp).map_err(|err| err.to_string())?;
            small::sync_file(&file, task.mtime_ns)?;
            verified.remember(&tmp, &file, task.hash);
            ready_small.push((task_index, tmp));
            cached_items += 1;
            cached_bytes += task.size;
        } else if task.size > DL_RANGE_SIZE || reuse::eligible(task, local, pool.caps) {
            ranged.push(task_index);
        } else {
            small_todo.push(task_index);
        }
    }
    if let Some(p) = &progress {
        p.bump_cached(cached_items, cached_bytes);
    }
    if !small_todo.is_empty() {
        small_todo.sort_unstable_by(|&a, &b| tasks[b].size.cmp(&tasks[a].size));
        let batches = small_download_batches(&small_todo, tasks);
        let worker_count = cfg.transfer_streams.clamp(1, 8).min(batches.len());
        let queue = SmallWorkQueue::new(batches, tasks.len());
        let flush = small::FlushQueue::new(cfg.transfer_streams.clamp(1, 8).min(small_todo.len()), verified.clone());
        let small_ctx = SmallDlShared { cfg, pool, flush: &flush, stage_dir: &stage_dir, tasks, queue: &queue, rt, progress: &progress, limiter };
        let (sb, sr, main_dirty, main_replacement) = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 1..worker_count {
                handles.push(scope.spawn(move || {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run_small_worker(&small_ctx, None)))
                        .unwrap_or_else(|_| {
                            small_ctx.queue.abort("并行下载辅助线程异常退出");
                            SmallWorkerResult::default()
                        })
                }));
            }
            let main_run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run_small_worker(&small_ctx, Some(session_framed))
            }))
            .unwrap_or_else(|_| {
                small_ctx.queue.abort("主下载线程异常退出");
                SmallWorkerResult { main_dirty: true, ..SmallWorkerResult::default() }
            });
            let mut net = main_run.net_bytes;
            let mut done = main_run.completed;
            for h in handles {
                match h.join() {
                    Ok(r) => {
                        net += r.net_bytes;
                        done.extend(r.completed);
                    }
                    Err(_) => queue.abort("并行下载线程异常退出"),
                }
            }
            (net, done, main_run.main_dirty, main_run.main_replacement)
        });
        flush.finish()?;
        net_bytes += sb;
        ready_small.extend(sr);
        if main_dirty {
            if let Some(rep) = main_replacement {
                *session_framed = rep;
            } else {
                main_ok = false;
                failures.push("主下载连接异常且未能重建干净会话".into());
            }
        }
        if let Some(summary) = queue.failures_summary() {
            failures.push(summary);
        }
    }
    ready_small.sort_unstable_by_key(|(i, _)| *i);

    // 2. Large files: shared preallocated staged file + range manifest.
    struct BigStage {
        task_index: usize,
        ranges: Vec<(u64, u64)>,
        missing: Vec<RangeWork>,
        manifest: Arc<RangeManifest>,
        file: Arc<File>,
    }

    let mut big_stages: Vec<BigStage> = Vec::new();
    for task_index in ranged {
        let task = &tasks[task_index];
        let stage_path = ranged_stage_file(&stage_dir, &task.path, &task.hash);
        keep_stage.insert(stage_path.clone());
        let manifest = Arc::new(RangeManifest::load(&stage_path)?);
        keep_stage.insert(manifest.path.clone());
        keep_stage.insert(manifest.path.with_extension("tmp"));
        keep_stage.insert(manifest.path.with_extension("log"));
        let file = Arc::new(
            OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&stage_path).map_err(|err| err.to_string())?,
        );
        file.set_len(task.size).map_err(|err| err.to_string())?;

        let mut ranges = Vec::new();
        let mut start = 0u64;
        while start < task.size {
            let end = (start + DL_RANGE_SIZE).min(task.size);
            ranges.push((start, end));
            start = end;
        }
        let mut manifest_dirty = false;
        if main_ok && reuse::eligible(task, local, pool.caps) {
            if let Some(grid) = reuse::prefill(session_framed, rt, root, task, &file, &manifest)? {
                ranges = grid;
                manifest_dirty = true;
            }
        }
        // Only trust manifest entries on this file's exact range grid with the
        // expected leaf count (a corrupt JSON could otherwise have end < start).
        let grid: std::collections::HashSet<(u64, u64)> = ranges.iter().copied().collect();
        {
            let mut entries = manifest.entries.lock().unwrap_or_else(|e| e.into_inner());
            let before = entries.len();
            entries.retain(|k, leaves| grid.contains(k) && leaves.len() as u64 == (k.1 - k.0).div_ceil(LEAF_SIZE));
            manifest_dirty |= entries.len() != before;
        }

        // Keep only manifest entries whose bytes on disk hash to the recorded leaves.
        let cached: Vec<(u64, u64, Vec<Digest>)> = {
            let entries = manifest.entries.lock().unwrap_or_else(|e| e.into_inner());
            entries.iter().map(|((s, e), ls)| (*s, *e, ls.clone())).collect()
        };
        let mut invalid: Vec<(u64, u64)> = Vec::new();
        for (s, e, leaves) in cached {
            match read_range_leaves(&stage_path, s, e) {
                Ok(actual) if actual == leaves => {}
                _ => invalid.push((s, e)),
            }
        }
        if !invalid.is_empty() {
            let mut entries = manifest.entries.lock().unwrap_or_else(|e| e.into_inner());
            for k in invalid {
                entries.remove(&k);
            }
            manifest_dirty = true;
        }
        if manifest_dirty {
            let json = {
                let entries = manifest.entries.lock().unwrap_or_else(|e| e.into_inner());
                manifest.snapshot_json(&entries)?
            };
            manifest.write_atomic(&json)?;
        }

        let missing: Vec<RangeWork> = ranges
            .iter()
            .filter(|(s, e)| manifest.get(*s, *e).is_none())
            .map(|(s, e)| RangeWork { task_index, start: *s, end: *e })
            .collect();
        let remaining: u64 = missing.iter().map(|range| range.end - range.start).sum();
        if let Some(meter) = &progress {
            meter.bump_cached(0, task.size - remaining);
        }
        big_stages.push(BigStage {
            task_index,
            ranges,
            missing,
            manifest,
            file,
        });
    }

    sweep_stale_download_staging(&stage_dir, &keep_stage);

    // 3. Download missing ranges over up to `transfer_streams` connections.
    //    Helper failures do not block other groups from making staged progress
    //    (persisted in manifests for next round); a dirty main session is skipped.
    let all_missing: Vec<RangeWork> = big_stages.iter().flat_map(|b| b.missing.clone()).collect();
    if !all_missing.is_empty() {
        let mut lookup: HashMap<usize, StageShared> = HashMap::new();
        for b in &big_stages {
            lookup.insert(b.task_index, (Arc::clone(&b.file), Arc::clone(&b.manifest)));
        }
        let workers = cfg.transfer_streams.clamp(1, 8).min(all_missing.len());
        let queue = Mutex::new(RangeQueue {
            pending: all_missing.into(), retries: HashMap::new(), workers, failures: Vec::new(), aborted: false,
        });
        let worker = RangeWorker { queue: &queue, files: &lookup, tasks, cfg, pool, rt, progress: progress.clone(), limiter };
        let dirty = std::thread::scope(|scope| {
            let handles: Vec<_> = (1..workers).map(|_| scope.spawn(|| worker.run(None))).collect();
            let (bytes, dirty) = worker.run(main_ok.then_some(&mut *session_framed));
            net_bytes += bytes;
            for handle in handles {
                match handle.join() {
                    Ok((bytes, _)) => net_bytes += bytes,
                    Err(_) => failures.push("并行下载线程异常".into()),
                }
            }
            dirty
        });
        failures.extend(queue.into_inner().unwrap_or_else(|err| err.into_inner()).failures);
        if dirty && failures.is_empty() {
            *session_framed = pool.take(cfg, rt)?;
        }
    }

    // 4. Verify each multi-range file's full content hash in memory from its
    //    recorded range leaf hashes (no copying, no re-reading staged bytes).
    let mut ready_big: Vec<(usize, PathBuf, Arc<RangeManifest>)> = Vec::new();
    for b in &big_stages {
        let task = &tasks[b.task_index];
        let mut all_leaves: Vec<Digest> = Vec::new();
        let mut complete = true;
        for (s, e) in &b.ranges {
            match b.manifest.get(*s, *e) {
                Some(ls) => all_leaves.extend(ls),
                None => {
                    complete = false;
                    break;
                }
            }
        }
        if !complete {
            failures.push(format!("大文件部分范围尚未完成：{}", task.path));
            continue;
        }
        if all_leaves.len() as u64 != hoping_sync_core::hash::expected_leaves(task.size) {
            failures.push(format!("大文件叶哈希数量与预期不符：{}", task.path));
            continue;
        }
        match content_hash_from_leaves(task.size, &all_leaves) {
            Ok(h) if h == task.hash => {
                let times = FileTimes::new().set_modified(system_time_from_nanos(task.mtime_ns));
                if let Err(err) = b.file.set_times(times).and_then(|_| b.file.sync_all()) {
                    failures.push(format!("暂存文件刷盘失败 {}：{err}", task.path));
                } else {
                    ready_big.push((b.task_index, ranged_stage_file(&stage_dir, &task.path, &task.hash), Arc::clone(&b.manifest)));
                }
            }
            _ => {
                // Cached ranges matched their own recorded leaf hashes yet failed
                // the full-file hash. Drop staged bytes and manifest so the next
                // attempt downloads afresh instead of looping on the same error.
                let _ = fs::remove_file(ranged_stage_file(&stage_dir, &task.path, &task.hash));
                b.manifest.remove_file();
                failures.push(format!("下载文件内容哈希与声明不符（已清除暂存，下轮重新下载）：{}", task.path));
            }
        }
    }

    if !failures.is_empty() {
        // Verified small temps and large staged ranges/manifests are kept on disk:
        // next round re-validates and reuses them. Nothing was placed in sync root.
        const MAX_SHOWN_FAILURES: usize = 6;
        let mut shown = failures.iter().take(MAX_SHOWN_FAILURES).cloned().collect::<Vec<_>>().join("；");
        if failures.len() > MAX_SHOWN_FAILURES {
            shown.push_str(&format!("；另有 {} 类错误略去", failures.len() - MAX_SHOWN_FAILURES));
        }
        return Err(format!("部分文件下载未完成（已下载进度保留在暂存区供续传）：{shown}"));
    }

    // 5. All verified: place every file into the sync root. Errors are collected
    //    so a single placement failure does not skip cleaning or stranding others.
    let mut place_errs: Vec<String> = Vec::new();
    for (task_index, tmp) in &ready_small {
        let task = &tasks[*task_index];
        let placed = verify_target_path(root, &task.path).and_then(|target| place_staged_file(tmp, &target));
        if let Err(e) = placed {
            place_errs.push(e);
        } else {
            verified.remove(tmp);
        }
    }
    for (task_index, staged_path, manifest) in &ready_big {
        let task = &tasks[*task_index];
        let placed = verify_target_path(root, &task.path).and_then(|target| place_staged_file(staged_path, &target));
        if let Err(e) = placed {
            place_errs.push(e);
        } else {
            manifest.remove_file();
        }
    }
    if !place_errs.is_empty() {
        return Err(format!("下载落盘失败：{}", place_errs.join("；")));
    }
    Ok((net_bytes, tasks.len()))
}

const SMALL_DL_BATCH_FILES: usize = 32;
const SMALL_DL_BATCH_BYTES: u64 = 8 * 1024 * 1024;
const SMALL_DL_PIPELINE_BATCHES: usize = 8;
const SMALL_DL_PIPELINE_BYTES: u64 = 16 * 1024 * 1024;
const SMALL_ITEM_MAX_RETRIES: u32 = 3;
const SMALL_MAX_CONN_OPEN_FAILURES: u32 = 6;

fn small_download_batches(indices: &[usize], tasks: &[DownloadTask]) -> Vec<Vec<usize>> {
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut bytes = 0u64;
    for &i in indices {
        let sz = tasks[i].size;
        let budget = if sz <= SMALL_PACK_MAX_FILE { SMALL_PACK_TARGET_BYTES } else { SMALL_DL_BATCH_BYTES };
        if !cur.is_empty() && (cur.len() >= SMALL_DL_BATCH_FILES || bytes.saturating_add(sz) > budget) {
            out.push(std::mem::take(&mut cur));
            bytes = 0;
        }
        cur.push(i);
        bytes = bytes.saturating_add(sz);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn batch_bytes(batch: &[usize], tasks: &[DownloadTask]) -> u64 {
    batch.iter().fold(0u64, |acc, &i| acc.saturating_add(tasks[i].size))
}

struct SmallWorkQueue {
    inner: Mutex<SmallWorkQueueState>,
}

enum SmallFailure {
    BeforeHeader,
    Reading,
    Sending,
}

struct SmallWorkQueueState {
    send_failures: u32,
    queue: VecDeque<Vec<usize>>,
    in_progress: usize,
    attempts: Vec<u32>,
    failed_items: Vec<usize>,
    last_item_error: String,
    aborted: Option<String>,
}

impl SmallWorkQueue {
    fn new(batches: Vec<Vec<usize>>, task_count: usize) -> Self {
        Self {
            inner: Mutex::new(SmallWorkQueueState {
                send_failures: 0,
                queue: batches.into_iter().collect(),
                in_progress: 0,
                attempts: vec![0; task_count],
                failed_items: Vec::new(),
                last_item_error: String::new(),
                aborted: None,
            }),
        }
    }

    fn claim(&self, max_bytes: u64, force: bool, tasks: &[DownloadTask]) -> Option<Vec<usize>> {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if s.aborted.is_some() {
            return None;
        }
        let front = s.queue.front()?;
        let fits = force || batch_bytes(front, tasks) <= max_bytes;
        if !fits {
            return None;
        }
        let batch = s.queue.pop_front().unwrap();
        s.in_progress += 1;
        Some(batch)
    }

    fn complete_batch(&self) {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        s.in_progress = s.in_progress.saturating_sub(1);
        s.send_failures = 0;
    }

    /// Returns items that were claimed (part of in-flight batches, or one batch
    /// whose request failed to send) back to the retry pool or to `failed_items`.
    /// Decrements `in_progress` by `batch_count` atomically under the same lock.
    fn return_items(&self, mut batches: VecDeque<Vec<usize>>, confirmed: usize, failure: SmallFailure, err: &str) {
        let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        state.in_progress = state.in_progress.saturating_sub(batches.len());
        if state.aborted.is_some() {
            return;
        }
        state.last_item_error = err.to_string();
        if let Some(mut front) = batches.pop_front() {
            front.drain(..confirmed);
            match failure {
                SmallFailure::BeforeHeader if front.len() > 1 => {
                    let tail = front.split_off(front.len().div_ceil(2));
                    state.queue.push_back(front);
                    front = tail;
                }
                SmallFailure::BeforeHeader | SmallFailure::Reading => {
                    let index = front[0];
                    state.attempts[index] += 1;
                    if state.attempts[index] > SMALL_ITEM_MAX_RETRIES {
                        state.failed_items.push(index);
                        front.remove(0);
                    }
                }
                SmallFailure::Sending => {
                    state.send_failures += 1;
                    if state.send_failures >= SMALL_MAX_CONN_OPEN_FAILURES {
                        state.aborted = Some(format!("下载请求连续发送失败：{err}"));
                        return;
                    }
                }
            }
            if !front.is_empty() {
                state.queue.push_back(front);
            }
        }
        state.queue.extend(batches);
    }

    fn should_stop(&self) -> bool {
        let s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        s.aborted.is_some() || (s.queue.is_empty() && s.in_progress == 0)
    }

    fn is_aborted(&self) -> bool {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).aborted.is_some()
    }

    fn abort(&self, reason: &str) {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if s.aborted.is_none() {
            s.aborted = Some(reason.to_string());
        }
    }

    fn failures_summary(&self) -> Option<String> {
        let s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ab) = &s.aborted {
            return Some(format!("小文件下载提前中止（{ab}）"));
        }
        if s.failed_items.is_empty() {
            return None;
        }
        Some(format!("{} 个文件多次重试后仍下载失败（最后错误：{}）", s.failed_items.len(), s.last_item_error))
    }
}

#[derive(Default)]
struct SmallWorkerResult {
    net_bytes: u64,
    completed: Vec<(usize, PathBuf)>,
    main_dirty: bool,
    main_replacement: Option<TlsFramed>,
}

#[derive(Clone, Copy)]
struct SmallDlShared<'a> {
    pool: &'a HelperPool,
    flush: &'a small::FlushQueue,
    cfg: &'a ClientEngineConfig,
    stage_dir: &'a Path,
    tasks: &'a [DownloadTask],
    queue: &'a SmallWorkQueue,
    rt: &'a Handle,
    progress: &'a Option<WorkProgress>,
    limiter: Option<&'a RateLimiter>,
}

/// Pumps pipelined small-file batches over ONE clean connection. Returns `Ok(n)`
/// with how many items completed on this connection once the queue has no more
/// batches to prefetch (`framed` is then clean and reusable). On `Err` the caller
/// must NOT reuse `framed`: all unfinished in-flight items have already been
/// returned to `queue` and every `in_progress` slot for them has been released.
fn run_small_pipeline_on_conn(
    framed: &mut TlsFramed,
    ctx: &SmallDlShared<'_>,
    net_bytes: &mut u64,
    done_out: &mut Vec<(usize, PathBuf)>,
) -> Result<usize, String> {
    let SmallDlShared { stage_dir, tasks, queue, rt, progress, limiter, .. } = *ctx;
    let mut in_flight: VecDeque<Vec<usize>> = VecDeque::new();
    let mut pack = small::PackReader::default();
    let mut done_front = 0usize;
    let mut in_flight_bytes = 0u64;
    let mut done_this_conn = 0usize;

    loop {
        if queue.is_aborted() {
            queue.return_items(in_flight, done_front, SmallFailure::Sending, "下载队列已中止");
            return Err("下载队列已中止".into());
        }
        loop {
            if in_flight.len() >= SMALL_DL_PIPELINE_BATCHES {
                break;
            }
            let budget_left = SMALL_DL_PIPELINE_BYTES.saturating_sub(in_flight_bytes);
            let force = in_flight.len() < 2;
            let Some(next_batch) = queue.claim(budget_left, force, tasks) else { break };
            match send_small_batch_request(framed, &next_batch, tasks, rt, ctx.pool.caps) {
                Ok(()) => {
                    in_flight_bytes = in_flight_bytes.saturating_add(batch_bytes(&next_batch, tasks));
                    in_flight.push_back(next_batch);
                }
                Err(err) => {
                    in_flight.push_back(next_batch);
                    queue.return_items(in_flight, done_front, SmallFailure::Sending, &err);
                    return Err(err);
                }
            }
        }

        let Some(&task_idx) = in_flight.front().and_then(|front| front.get(done_front)) else {
            return Ok(done_this_conn);
        };
        let batch = &in_flight[0];
        let mut started = done_front != 0;
        let result = if small::can_pack(ctx.pool.caps, batch, tasks) {
            pack.read(framed, ctx, batch, done_front, &mut started)
        } else {
            read_one_small_item(framed, stage_dir, &tasks[task_idx], done_front as u32, rt, limiter, &mut started)
        };
        match result {
            Ok((b, tmp, file)) => {
                if let Err(err) = ctx.flush.submit(file, &tmp, &tasks[task_idx]) {
                    queue.abort(&err);
                    queue.return_items(in_flight, done_front, SmallFailure::Reading, &err);
                    return Err(err);
                }
                *net_bytes += b;
                done_out.push((task_idx, tmp));
                done_this_conn += 1;
                if let Some(p) = progress {
                    p.bump("正在下载文件", 1, tasks[task_idx].size);
                }
                in_flight_bytes = in_flight_bytes.saturating_sub(tasks[task_idx].size);
                done_front += 1;
                if in_flight.front().is_some_and(|front| done_front == front.len()) {
                    in_flight.pop_front();
                    done_front = 0;
                    queue.complete_batch();
                }
            }
            Err(err) => {
                let failure = if started { SmallFailure::Reading } else { SmallFailure::BeforeHeader };
                queue.return_items(in_flight, done_front, failure, &err);
                return Err(err);
            }
        }
    }
}

fn run_small_worker(ctx: &SmallDlShared<'_>, mut main_framed: Option<&mut TlsFramed>) -> SmallWorkerResult {
    let SmallDlShared { cfg, queue, rt, .. } = *ctx;
    let mut out = SmallWorkerResult::default();
    let mut owned_conn: Option<TlsFramed> = None;
    let mut conn_open_failures = 0u32;

    while !queue.should_stop() {
        if main_framed.is_none() && owned_conn.is_none() {
            match ctx.pool.take(cfg, rt) {
                Ok(conn) => {
                    owned_conn = Some(conn);
                    conn_open_failures = 0;
                }
                Err(err) => {
                    conn_open_failures += 1;
                    if conn_open_failures > SMALL_MAX_CONN_OPEN_FAILURES {
                        queue.abort(&format!("下载连接连续重建失败（{conn_open_failures} 次）：{err}"));
                        break;
                    }
                    let backoff_ms = (200u64 << conn_open_failures.min(4)).min(3_000);
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    continue;
                }
            }
        }

        let run = if let Some(f) = main_framed.as_deref_mut() {
            run_small_pipeline_on_conn(f, ctx, &mut out.net_bytes, &mut out.completed)
        } else {
            run_small_pipeline_on_conn(owned_conn.as_mut().unwrap(), ctx, &mut out.net_bytes, &mut out.completed)
        };
        match run {
            Ok(done_n) => {
                conn_open_failures = 0;
                if done_n == 0 && !queue.should_stop() {
                    std::thread::sleep(Duration::from_millis(15));
                }
            }
            Err(_) => {
                if main_framed.is_some() {
                    main_framed = None;
                    out.main_dirty = true;
                }
                owned_conn = None;
            }
        }
    }
    if out.main_dirty {
        out.main_replacement = owned_conn;
    } else if let Some(stream) = owned_conn {
        ctx.pool.put(stream);
    }
    out
}

fn send_small_batch_request(
    framed: &mut TlsFramed,
    batch: &[usize],
    tasks: &[DownloadTask],
    rt: &Handle,
    caps: u64,
) -> Result<(), String> {
    if batch.is_empty() {
        return Ok(());
    }
    let req_items: Vec<DownloadItem> = batch.iter().map(|&i| DownloadItem {
        path: tasks[i].path.clone(),
        expected_hash: tasks[i].hash.to_vec(),
        mtime_ns: tasks[i].mtime_ns,
        offset: 0,
        length: tasks[i].size,
    }).collect();
    let request = DownloadFilesRequest { items: req_items };
    let payload = if small::can_pack(caps, batch, tasks) {
        ClientPayload::DownloadPack(request)
    } else {
        ClientPayload::DownloadFiles(request)
    };
    send_req(framed, payload, rt)
}

/// Reads one file from an already-issued multi-item `DownloadFiles` response into
/// its deterministic small-file temp path and verifies range + full content hash.
fn read_one_small_item(
    framed: &mut TlsFramed,
    stage_dir: &Path,
    task: &DownloadTask,
    expected_index: u32,
    rt: &Handle,
    limiter: Option<&RateLimiter>,
    started: &mut bool,
) -> Result<(u64, PathBuf, File), String> {
    let tmp = small_stage_file(stage_dir, &task.path, &task.hash);
    let mut file = OpenOptions::new().write(true).create(true).truncate(true).open(&tmp).map_err(|err| err.to_string())?;
    let result: Result<u64, String> = (|| {
        match recv_download_res(framed, rt)? {
            ServerPayload::DownloadFileStart(s) if s.index == expected_index => {
                *started = true;
                if s.offset != 0 || s.path != task.path || s.size != task.size || s.content_hash != task.hash {
                    return Err(format!("下载文件头与请求不符：{}（文件可能在下载前被修改）", task.path));
                }
            }
            _ => return Err("下载流缺少文件头".into()),
        }
        let mut range_hasher = (task.size > 0).then(blake3::Hasher::new);
        let mut content_hasher = ContentHasher::new(task.size);
        let mut received = 0u64;
        loop {
            if let Some(l) = limiter {
                l.throttle(task.size.saturating_sub(received).min(LEAF_SIZE));
            }
            match recv_download_res(framed, rt)? {
                ServerPayload::DownloadChunk(c) if c.index == expected_index => {
                    if c.offset != received || c.data.is_empty() || received + c.data.len() as u64 > task.size {
                        return Err("下载块偏移或长度超出请求范围".into());
                    }
                    if let Some(h) = &mut range_hasher {
                        h.update(&c.data);
                    }
                    content_hasher.update(&c.data)?;
                    file.write_all(&c.data).map_err(|err| err.to_string())?;
                    received += c.data.len() as u64;
                }
                ServerPayload::DownloadFileEnd(end_msg) if end_msg.index == expected_index => {
                    if task.size > 0 {
                        let local: [u8; 32] = range_hasher.take().unwrap().finalize().into();
                        if end_msg.content_hash != local.to_vec() {
                            return Err("下载范围摘要与服务端不符".into());
                        }
                    }
                    break;
                }
                _ => return Err("下载文件消息顺序异常".into()),
            }
        }
        if received != task.size {
            return Err(format!("下载字节数不完整：收到 {received}，应为 {}", task.size));
        }
        if task.size == 0 {
            if content_hash_from_leaves(0, &[leaf_hash(&[])])? != task.hash {
                return Err(format!("空文件哈希与声明不符：{}", task.path));
            }
        } else if content_hasher.finalize()? != task.hash {
            return Err(format!("下载文件哈希与声明不符：{}", task.path));
        }
        Ok(received)
    })();
    match result {
        Ok(bytes) => Ok((bytes, tmp, file)),
        Err(err) => {
            drop(file);
            let _ = fs::remove_file(&tmp);
            Err(err)
        }
    }
}

fn download_files(framed: &mut TlsFramed, root: &Path, tasks: &[DownloadTask], rt: &Handle, progress: Option<WorkProgress>, limiter: Option<&RateLimiter>) -> Result<u64, String> {
    if tasks.is_empty() {
        return Ok(0);
    }
    let stage_dir = root.join(LOCAL_STAGE_DIR);
    if let Ok(meta) = fs::symlink_metadata(&stage_dir) {
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err("本机暂存目录异常".into());
        }
    } else {
        fs::create_dir(&stage_dir).map_err(|err| err.to_string())?;
    }
    let items: Vec<DownloadItem> = tasks.iter().map(|t| DownloadItem {
        path: t.path.clone(),
        expected_hash: t.hash.to_vec(),
        mtime_ns: t.mtime_ns,
        offset: 0,
        length: 0,
    }).collect();
    send_req(framed, ClientPayload::DownloadFiles(DownloadFilesRequest { items }), rt)?;

    let mut bytes = 0u64;
    for (index, task) in tasks.iter().enumerate() {
        let index = index as u32;
        let start = match recv_res(framed, rt)? {
            ServerPayload::DownloadFileStart(s) if s.index == index => s,
            _ => return Err("下载流缺少文件头".into()),
        };
        if start.content_hash != task.hash.to_vec() || start.size != task.size {
            return Err(format!("下载文件头与请求不符：{}", task.path));
        }
        let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let stage_path = stage_dir.join(format!("dl-{}-{seq}-{index}.part", std::process::id()));
        let mut file = OpenOptions::new().write(true).create(true).truncate(true).open(&stage_path).map_err(|err| err.to_string())?;
        let mut hasher = ContentHasher::new(task.size);
        let mut received = 0u64;
        loop {
            if let Some(l) = limiter {
                l.throttle(task.size.saturating_sub(received).min(LEAF_SIZE));
            }
            match recv_res(framed, rt)? {
                ServerPayload::DownloadChunk(c) if c.index == index => {
                    if c.offset != received {
                        return Err("下载块偏移不连续".into());
                    }
                    file.write_all(&c.data).map_err(|err| err.to_string())?;
                    hasher.update(&c.data)?;
                    received += c.data.len() as u64;
                }
                ServerPayload::DownloadFileEnd(end) if end.index == index => break,
                _ => return Err("下载流消息顺序异常".into()),
            }
        }
        if received != task.size {
            return Err(format!("下载字节数不完整：{}", task.path));
        }
        file.sync_all().map_err(|err| err.to_string())?;
        drop(file);
        if hasher.finalize()? != task.hash {
            let _ = fs::remove_file(&stage_path);
            return Err(format!("下载内容哈希校验失败：{}", task.path));
        }
        set_mtime(&stage_path, start.mtime_ns)?;
        let target = ensure_parent_dirs(root, &task.path)?;
        if let Ok(meta) = fs::symlink_metadata(&target) {
            if meta.is_dir() || meta.file_type().is_symlink() {
                return Err(format!("下载目标被目录或链接占用：{}", task.path));
            }
        }
        #[cfg(not(unix))]
        if target.exists() {
            fs::remove_file(&target).map_err(|err| err.to_string())?;
        }
        fs::rename(&stage_path, &target).map_err(|err| format!("本地原子落盘失败 {}：{err}", task.path))?;
        bytes += task.size;
        if let Some(p) = &progress {
            p.bump("正在下载文件", 1, task.size);
        }
    }
    Ok(bytes)
}

static STAGE_SEQ: AtomicU64 = AtomicU64::new(1);

fn set_mtime(path: &Path, mtime_ns: i64) -> Result<(), String> {
    let file = OpenOptions::new().write(true).open(path).map_err(|err| err.to_string())?;
    file.set_times(FileTimes::new().set_modified(system_time_from_nanos(mtime_ns))).map_err(|err| err.to_string())
}

struct RoundContext<'a> {
    index: &'a mut Option<LiveIndex>,
    changed: Option<HashSet<String>>,
    store: &'a mut ClientStore,
    root: &'a Path,
    cfg: &'a ClientEngineConfig,
    failed_cooldown: &'a mut HashMap<String, (String, Instant)>,
    leaves_cache: &'a mut LeavesCache,
    verified_parts: &'a Arc<small::VerifiedParts>,
    self_writes: &'a Arc<std::sync::Mutex<HashSet<String>>>,
    rt: &'a Handle,
    progress: &'a Option<ProgressCallback>,
}

fn run_round(session: &mut Session, ctx: RoundContext<'_>) -> Result<SyncReport, String> {
    let RoundContext { store, root, cfg, failed_cooldown, leaves_cache, verified_parts, self_writes, rt, progress, index, mut changed } = ctx;
    let polled = session.polled.take();
    session.more = false;
    let mut report = SyncReport::default();
    let client_salt = store.client_id()?;
    let space_key = session.space_key.clone();
    let mut state = store.space_state(&space_key)?.ok_or("本地 Space 状态未初始化")?;

    let filter_rules: FilterRules = serde_json::from_str(&session.filter_json).unwrap_or_default();
    let rules = filter_rules.compile()?;
    let need_snapshot = !state.base_initialized || session.need_snapshot || state.filter_version != session.filter_version as i64;
    let polled = polled.filter(|(cursor, _)| !need_snapshot && *cursor == state.last_server_rev).map(|(_, result)| result);
    if polled.as_ref().is_some_and(|page| page.events.last().is_some_and(|event| event.rev < page.head_rev)) {
        changed = None;
    }
    let mut previous = index.take().filter(|prior| !need_snapshot && prior.valid(session, state.last_server_rev));
    if let Some(paths) = &mut changed {
        paths.extend(failed_cooldown.keys().cloned());
        if let Some(response) = &polled {
            paths.extend(response.events.iter().map(|event| event.path.clone()));
        }
    }
    let roots = previous.as_ref().and(changed.as_ref()).and_then(|paths| changes::scan_roots(root, paths, &rules));
    if roots.is_none() {
        previous = None;
        changed = None;
    }
    let checked = previous.as_ref().map_or_else(Instant::now, |prior| prior.checked);
    let mut affected = HashSet::new();
    let cached_local = if let (Some(prior), Some(paths)) = (&mut previous, &changed) {
        if paths.is_empty() {
            Vec::new()
        } else {
            affected.extend(paths.iter().cloned());
            affected.extend(prior.local.keys().chain(prior.base.keys()).filter(|path| changes::affected(path, paths)).cloned());
            affected.iter().filter_map(|path| prior.local.remove(path).map(|file| file.record)).collect()
        }
    } else {
        store.all_local_entries(&space_key)?
    };
    let root_dev = {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            root.metadata().map_err(|err| err.to_string())?.dev()
        }
        #[cfg(not(unix))]
        { 0 }
    };
    report_stage(progress, "正在扫描本机目录并比对差异", "");
    let starts = roots.unwrap_or_else(|| vec![root.to_path_buf()]);
    let (scanned, local_records, skipped) = scan_local(root, &rules, &cached_local, root_dev, &starts, Some(leaves_cache))?;
    let (mut local_map, old_base) = if let Some(prior) = previous {
        affected.extend(scanned.keys().cloned());
        let mut combined = prior.local;
        combined.extend(scanned);
        (combined, Some(prior.base))
    } else {
        (scanned, None)
    };
    // Report the files that could not be synced so the user learns about them
    // instead of silently wondering why a file never appears on the server.
    for note in skipped {
        if report.messages.len() < 50 {
            report.messages.push(note);
        }
    }
    if !cached_local.is_empty() || !local_records.is_empty() {
        store.update_local_cache(&space_key, &cached_local, &local_records)?;
    }
    if need_snapshot {
        report_stage(progress, "正在拉取服务端快照", "");
        let (snapshot_rev, fv, fj, entries) = fetch_snapshot(&mut session.framed, state.filter_version as u32, rt)?;
        let mut server_map = HashMap::new();
        for entry in entries {
            server_map.insert(entry.path.clone(), entry);
        }
        let old_base_map: HashMap<String, EntryRecord> = store.all_base_entries(&space_key)?.into_iter().map(|e| (e.path.clone(), e)).collect();

        // Handle server-side deletions against clean local copies immediately.
        let mut local_changes: Vec<(String, Option<LocalEntryRecord>)> = Vec::new();
        for (path, old) in &old_base_map {
            if !server_map.contains_key(path) {
                let clean_local = local_map.get(path).is_some_and(|lf| Some(lf.hash) == old.content_hash && lf.record.size == old.size);
                if clean_local || !local_map.contains_key(path) {
                    if clean_local {
                        local_trash_file(root, path)?;
                        self_writes.lock().unwrap_or_else(|e| e.into_inner()).insert(path.clone());
                    }
                    report.deleted_files += 1;
                    report.items.push(SyncFileItem { path: path.clone(), size: old.size.max(0) as u64, direction: "del_down".into(), rev: snapshot_rev, source: "服务端快照".into() });
                    if report.messages.len() < 50 {
                        report.messages.push(format!("远端删除已在本机生效：{path}"));
                    }
                    local_changes.push((path.clone(), None));
                }
            }
        }

        let (mut base_updates, downloads) = plan_snapshot_alignment(&old_base_map, &server_map, &local_map);
        base_updates.retain(|u| !u.delete);
        for (path, _) in &local_changes {
            base_updates.push(BaseEntryUpdate { path: path.clone(), delete: true, value: None });
        }
        let mut local_updates: HashMap<String, Option<LocalEntryRecord>> = local_changes.into_iter().collect();
        for dl in &downloads {
            local_updates.insert(dl.path.clone(), Some(LocalEntryRecord {
                path: dl.path.clone(), kind: KIND_FILE, size: dl.size as i64, mtime_ns: dl.mtime_ns,
                stamp: String::new(), content_hash: Some(dl.hash), dirty: false,
            }));
        }
        let (dl_bytes, dl_count) = download_multi(session, cfg, root, downloads.clone(), rt, DownloadInputs { local: &local_map, progress, verified: verified_parts })?;
        if !downloads.is_empty() {
        report_stage(progress, "下载传输完成，正在落盘更新索引", "");
    }
        {
            let mut guard = self_writes.lock().unwrap_or_else(|e| e.into_inner());
            for dl in &downloads {
                guard.insert(dl.path.clone());
            }
        }
        report.bytes_downloaded += dl_bytes;
        report.downloaded_files += dl_count;
        for dl in &downloads {
            report.items.push(SyncFileItem { path: dl.path.clone(), size: dl.size, direction: "down".into(), rev: dl.entry_rev, source: dl.source.clone() });
        }

        // Fix stamp on downloaded entries so cached hashes are reused next scan.
        for (path, rec) in local_updates.iter_mut() {
            if let Some(r) = rec {
                if let Ok(meta) = fs::symlink_metadata(root.join(path)) {
                    r.mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
                    r.stamp = file_stamp(&meta, r.mtime_ns);
                }
            }
        }
        for (path, rec) in &local_updates {
            match rec {
                Some(r) if r.content_hash.is_some() => {
                    local_map.insert(path.clone(), LocalFile { record: r.clone(), hash: r.content_hash.unwrap() });
                }
                _ => {
                    local_map.remove(path);
                }
            }
        }
        let local_vec: Vec<(String, Option<LocalEntryRecord>)> = local_updates.into_iter().collect();
        store.commit_applied_events(&space_key, state.last_server_rev, snapshot_rev, Some(fv as i64), &base_updates, &local_vec)?;
        state.last_server_rev = snapshot_rev;
        state.filter_version = fv as i64;
        state.base_initialized = true;
        session.filter_version = fv;
        session.filter_json = fj;
        session.need_snapshot = false;
    }

    // Build local diff -> persistent per-path outbox (enqueued in one transaction).
    let mut base_map = match old_base {
        Some(base) => base,
        None => store.all_base_entries(&space_key)?.into_iter().map(|entry| (entry.path.clone(), entry)).collect(),
    };
    let mut dirty_paths = HashSet::new();
    let mut to_enqueue: Vec<LocalOutboxOp> = Vec::new();
    let mut candidates = Vec::new();
    if changed.is_some() {
        candidates.extend(affected.iter());
    } else {
        candidates.extend(local_map.keys());
        candidates.extend(base_map.keys().filter(|path| !local_map.contains_key(*path)));
    }
    for path in candidates {
        let base = base_map.get(path);
        let Some(local) = local_map.get(path) else {
            if let Some(base) = base.filter(|entry| entry.kind == KIND_FILE) {
                let cooldown_key = format!("rm:{path}");
                dirty_paths.insert(path.clone());
                if !failed_cooldown.get(path).is_some_and(|(key, when)| key == &cooldown_key && when.elapsed() < Duration::from_secs(30)) {
                    to_enqueue.push(make_outbox_remove(&space_key, path, base));
                }
            }
            continue;
        };
        let same = base.is_some_and(|b| b.kind == KIND_FILE && b.content_hash == Some(local.hash) && b.size == local.record.size);
        if same {
            continue;
        }
        let op = make_outbox_put(&space_key, &client_salt, local, base);
        if let Some((last_key, when)) = failed_cooldown.get(&op.path) {
            if last_key == &op.transfer_id && when.elapsed() < Duration::from_secs(30) {
                dirty_paths.insert(path.clone());
                continue;
            }
        }
        dirty_paths.insert(path.clone());
        to_enqueue.push(op);
    }
    store.enqueue_outbox_batch(&to_enqueue)?;
    if changed.is_none() || !affected.is_empty() {
        let stale: Vec<String> = store.outbox_path_pairs(&space_key)?.into_iter()
            .filter(|(_, path)| (changed.is_none() || affected.contains(path)) && !dirty_paths.contains(path))
            .map(|(op_id, _)| op_id)
            .collect();
        if !stale.is_empty() {
            store.ack_outbox(&stale)?;
        }
    }
    let mut outbox = store.outbox_batch_for_space(&space_key, MAX_BATCH_OPS + 1)?;
    let limit = outbox_batch_limit(&outbox);
    let mut backlog = outbox.len() > limit;
    outbox.truncate(limit);
    let mut rescan = false;
    let mut skip_upload_ids = HashSet::new();
    let mut ok_transfers = HashSet::new();
    let mut failed_transfers: HashMap<String, String> = HashMap::new();

    let puts: Vec<&LocalOutboxOp> = outbox.iter().filter(|op| op.kind == "put").collect();
    if !puts.is_empty() {
        let mut prep_items = Vec::with_capacity(puts.len());
        let mut budget = PREP_FRAME_BUDGET;
        for op in &puts {
            let content_bytes = op_digest_from_hex(&op.hash_hex).unwrap_or_default();
            let expected_hash = digest_from_slice(&content_bytes).unwrap_or_default();
            let mut block_hashes = Vec::new();
            if op.base_kind == KIND_FILE as u32 && op.size >= CLIENT_DELTA_MIN_SIZE
                && hoping_sync_core::hash::expected_leaves(op.size) * 32 <= (PREP_FRAME_BUDGET / 2) as u64 {
                if let Some(leaves) = leaves_cache.get(&expected_hash) {
                    block_hashes = pack_hashes(leaves);
                } else if let Ok(leaves) = hash_file_leaves(&root.join(&op.path), op.size) {
                    if content_hash_from_leaves(op.size, &leaves).ok() == Some(expected_hash) {
                        block_hashes = pack_hashes(&leaves);
                        leaves_cache.insert(expected_hash, leaves);
                    }
                }
            }
            let request = PrepareItem {
                transfer_id: op.transfer_id.clone(),
                path: op.path.clone(),
                size: op.size,
                mtime_ns: op.mtime_ns,
                content_hash: content_bytes,
                block_hashes,
            };
            let cost = request.encoded_len() + 8;
            if cost > budget {
                backlog = true;
                break;
            }
            budget -= cost;
            prep_items.push(request);
        }
        let mut prepared = send_prepare(&mut session.framed, prep_items, rt)?;
        if session.pool.caps & CAP_PARALLEL_UPLOAD == 0 {
            prepared.upload_id = 0;
        }
        let by_id: HashMap<_, _> = puts.iter().map(|op| (op.transfer_id.as_str(), op)).collect();
        let mut work = Vec::new();
        for item in prepared.items {
            let op = by_id.get(item.transfer_id.as_str()).ok_or("服务端返回了未知上传标识")?;
            if item.skip_upload {
                report.reused_bytes += op.size;
                skip_upload_ids.insert(item.transfer_id);
                continue;
            }
            let mut last = 0;
            let mut needed = 0;
            for range in item.missing_ranges.as_chunks::<2>().0 {
                if range[0] < last || range[0] >= range[1] || range[1] > op.size {
                    return Err("服务端返回了无效上传范围".into());
                }
                needed += range[1] - range[0];
                last = range[1];
            }
            if !item.missing_ranges.len().is_multiple_of(2) {
                return Err("服务端上传范围缺少终点".into());
            }
            report.reused_bytes += op.size - needed;
            work.push(UploadWork {
                transfer_id: item.transfer_id, path: op.path.clone(), size: op.size, mtime_ns: op.mtime_ns,
                content_hash: op_digest_from_hex(&op.hash_hex)?, progress_credit: Some(op.size - needed), missing_ranges: item.missing_ranges,
            });
        }
        let mut upload_skipped: Vec<String> = Vec::new();
        report_stage(progress, "正在准备并上传变更文件", &format!("{} 个待上传文件", work.len()));
        let upload_ctx = UploadContext {
            rt, pool: &session.pool, upload_id: prepared.upload_id,
            progress: WorkProgress::new(progress, work.len() as u64, work.iter().map(|item| item.size).sum(), "正在上传文件"),
        };
        let (ok_set, fail_map, sent_bytes) =
            upload_multi(&mut session.framed, cfg, root, work, &upload_ctx, &mut upload_skipped)?;
        // A file that vanished or changed while it was queued must not stay in
        // the outbox forever: its upload can never succeed. Drop those entries so
        // the next round recomputes the diff from the files that really exist.
        if !upload_skipped.is_empty() {
            rescan = true;
            let skipped: HashSet<&str> = upload_skipped.iter().map(|p| p.as_str()).collect();
            let stale: Vec<String> = store
                .outbox_path_pairs(&space_key)?
                .into_iter()
                .filter(|(_, path)| skipped.contains(path.as_str()))
                .map(|(op_id, _)| op_id)
                .collect();
            if !stale.is_empty() {
                store.ack_outbox(&stale)?;
            }
            for path in &upload_skipped {
                if report.messages.len() < 50 {
                    report.messages.push(format!("文件在上传前已变化，已跳过：{path}"));
                }
            }
        }
        report.bytes_uploaded += sent_bytes;
        ok_transfers.extend(ok_set);
        failed_transfers.extend(fail_map);
    }

    let mut client_ops = Vec::new();
    for op in &outbox {
        if op.kind == "put" {
            if failed_transfers.contains_key(&op.transfer_id) {
                continue;
            }
            if !ok_transfers.contains(&op.transfer_id) && !skip_upload_ids.contains(&op.transfer_id) {
                continue;
            }
            client_ops.push(ClientOp {
                op_id: op.op_id.clone(),
                path: op.path.clone(),
                op: op_kind::PUT,
                base_kind: op.base_kind,
                base_size: op.base_size,
                base_hash: op_digest_from_hex(&op.base_hash_hex)?,
                size: op.size,
                mtime_ns: op.mtime_ns,
                content_hash: op_digest_from_hex(&op.hash_hex)?,
                transfer_id: op.transfer_id.clone(),
            });
        } else {
            client_ops.push(ClientOp {
                op_id: op.op_id.clone(),
                path: op.path.clone(),
                op: op_kind::REMOVE,
                base_kind: op.base_kind,
                base_size: op.base_size,
                base_hash: op_digest_from_hex(&op.base_hash_hex)?,
                size: 0,
                mtime_ns: 0,
                content_hash: Vec::new(),
                transfer_id: String::new(),
            });
        }
    }
    for (tid, err) in &failed_transfers {
        report.messages.push(format!("上传失败（transfer {tid}）：{err}"));
    }

    let mut polled_consumed = false;
    let mut page = if let Some(result) = polled.filter(|_| client_ops.is_empty()) {
        polled_consumed = true;
        result
    } else {
        report_stage(progress, "正在提交变更批次到服务端", &format!("{} 项操作", client_ops.len()));
        send_req(&mut session.framed, ClientPayload::ClientBatch(ClientBatch {
            client_cursor: state.last_server_rev,
            filter_version: session.filter_version,
            ops: client_ops,
            wait_ms: 0,
        }), rt)?;
        match recv_res(&mut session.framed, rt)? {
            ServerPayload::ClientBatchResult(result) => result,
            _ => return Err("同步提交响应类型错误".into()),
        }
    };

    let target_head = page.head_rev;
    let ack = page.ack.take();
    let mut cursor = state.last_server_rev;
    let mut events = HashMap::new();
    loop {
        if page.need_snapshot || page.filter_version != session.filter_version {
            session.filter_version = page.filter_version;
            session.filter_json = page.filter_json;
            session.need_snapshot = true;
        } else if page.head_rev < target_head || page.head_rev < cursor {
            session.need_snapshot = true;
        } else {
            let previous_cursor = cursor;
            for event in page.events {
                if cursor == target_head {
                    break;
                }
                if event.rev != cursor + 1 || event.entry.as_ref().is_none_or(|meta| meta.path != event.path) {
                    session.need_snapshot = true;
                    break;
                }
                cursor = event.rev;
                events.insert(event.path.clone(), event);
            }
            if cursor < target_head && cursor == previous_cursor {
                session.need_snapshot = true;
            }
        }
        if session.need_snapshot {
            session.more = !need_snapshot;
            report.last_server_rev = state.last_server_rev;
            return Ok(report);
        }
        if cursor == target_head {
            break;
        }
        send_req(&mut session.framed, ClientPayload::ClientBatch(ClientBatch {
            client_cursor: cursor, filter_version: session.filter_version, ops: Vec::new(), wait_ms: 0,
        }), rt)?;
        page = match recv_res(&mut session.framed, rt)? {
            ServerPayload::ClientBatchResult(next) => next,
            _ => return Err("增量分页响应类型错误".into()),
        };
    }

    let mut to_ack_outbox: Vec<String> = Vec::new();
    let mut base_updates: BTreeMap<String, BaseEntryUpdate> = BTreeMap::new();
    let mut local_updates: BTreeMap<String, Option<LocalEntryRecord>> = BTreeMap::new();
    let mut downloads: BTreeMap<String, DownloadTask> = BTreeMap::new();

    if let Some(ack) = ack {
        for item in &ack.items {
            to_ack_outbox.push(item.op_id.clone());
            failed_cooldown.remove(&item.request_path);
            match item.outcome.as_str() {
                "committed" | "deleted" | "already_converged" => {
                    report.uploaded_files += usize::from(item.outcome == "committed");
                    if item.outcome == "committed" {
                        let size = item.entry.as_ref().map(|e| e.size).unwrap_or_else(|| {
                            outbox.iter().find(|op| op.op_id == item.op_id).map_or(0, |op| op.size)
                        });
                        report.items.push(SyncFileItem { path: item.detail_path.clone(), size, direction: "up".into(), rev: item.server_entry_rev, source: cfg.device_name.clone() });
                    } else if item.outcome == "deleted" {
                        let size = item.entry.as_ref().map(|e| e.size).unwrap_or_else(|| {
                            outbox.iter().find(|op| op.op_id == item.op_id).map_or(0, |op| op.size)
                        });
                        report.deleted_files += 1;
                        report.items.push(SyncFileItem { path: item.detail_path.clone(), size, direction: "del_up".into(), rev: item.server_entry_rev, source: cfg.device_name.clone() });
                        if report.messages.len() < 50 {
                            report.messages.push(format!("本机删除已同步：{}", item.detail_path));
                        }
                    }
                    if item.detail_path != item.request_path {
                        // Conflict copy created: preserve both versions on client and base.
                        report.conflicts += 1;
                        report.messages.push(format!("冲突保留两份：{} 与 {}", item.request_path, item.detail_path));
                        if let Some(server_entry) = &item.server_entry {
                            if server_entry.kind == KIND_FILE as u32 {
                                let rec = entry_from_proto(server_entry)?;
                                downloads.insert(item.request_path.clone(), DownloadTask {
                                    path: item.request_path.clone(),
                                    size: server_entry.size,
                                    mtime_ns: server_entry.mtime_ns,
                                    hash: rec.content_hash.unwrap_or_default(),
                                    entry_rev: server_entry.entry_rev,
                                    source: "服务端".into(),
                                });
                                base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                            }
                        }
                        if let Some(copy_entry) = &item.entry {
                            if copy_entry.kind == KIND_FILE as u32 {
                                let rec = entry_from_proto(copy_entry)?;
                                downloads.insert(item.detail_path.clone(), DownloadTask {
                                    path: item.detail_path.clone(),
                                    size: copy_entry.size,
                                    mtime_ns: copy_entry.mtime_ns,
                                    hash: rec.content_hash.unwrap_or_default(),
                                    entry_rev: copy_entry.entry_rev,
                                    source: "冲突副本".into(),
                                });
                                base_updates.insert(item.detail_path.clone(), BaseEntryUpdate { path: item.detail_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                            }
                        }
                    } else if item.outcome == "deleted" || item.entry.as_ref().is_none_or(|e| e.kind == KIND_DELETED as u32) {
                        base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: true, value: None });
                        local_updates.insert(item.request_path.clone(), None);
                    } else if let Some(entry_meta) = &item.entry {
                        let rec = entry_from_proto(entry_meta)?;
                        base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                    }
                }
                "pull_server" => {
                    if let Some(server_entry) = item.server_entry.as_ref().or(item.entry.as_ref()) {
                        if server_entry.kind == KIND_FILE as u32 {
                            let rec = entry_from_proto(server_entry)?;
                            let local_has = local_map.get(&item.request_path).is_some_and(|l| l.hash == rec.content_hash.unwrap_or_default());
                            if !local_has {
                                downloads.insert(item.request_path.clone(), DownloadTask {
                                    path: item.request_path.clone(),
                                    size: server_entry.size,
                                    mtime_ns: server_entry.mtime_ns,
                                    hash: rec.content_hash.unwrap_or_default(),
                                    entry_rev: server_entry.entry_rev,
                                    source: "服务端恢复".into(),
                                });
                            }
                            base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                        } else {
                            base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: true, value: None });
                        }
                    }
                }
                other => {
                    report.messages.push(format!("路径 {} 未提交：{other}", item.request_path));
                    let cooldown_key = outbox.iter()
                        .find(|o| o.op_id == item.op_id || o.path == item.request_path)
                        .map(|o| if o.kind == "put" { o.transfer_id.clone() } else { format!("rm:{}", o.path) })
                        .unwrap_or_else(|| item.op_id.clone());
                    failed_cooldown.insert(item.request_path.clone(), (cooldown_key, Instant::now()));
                }
            }
        }
    }

    let mut events: Vec<_> = events.into_values().collect();
    events.sort_unstable_by_key(|event| event.rev);
    for event in events {
        if event.origin_client == session.server_client_id {
            continue;
        }
        let path = event.path.clone();
        let meta = event.entry.as_ref().ok_or("增量事件缺少文件信息")?;
        let origin_source = if event.origin_client == "server-external" {
            "服务端外部写入".to_string()
        } else if !event.origin_device.is_empty() {
            event.origin_device.clone()
        } else if !event.origin_client.is_empty() {
            event.origin_client.clone()
        } else {
            "其他设备".into()
        };
        if event.kind == event_kind::DELETE || meta.kind == KIND_DELETED as u32 {
            let clean_local = local_map.get(&path).is_some_and(|lf| {
                base_map.get(&path).and_then(|b| b.content_hash).is_some_and(|bh| bh == lf.hash)
            });
            if clean_local || !local_map.contains_key(&path) {
                if clean_local {
                    local_trash_file(root, &path)?;
                    self_writes.lock().unwrap_or_else(|e| e.into_inner()).insert(path.clone());
                }
                report.deleted_files += 1;
                report.items.push(SyncFileItem { path: path.clone(), size: meta.size, direction: "del_down".into(), rev: event.rev, source: origin_source.to_string() });
                if report.messages.len() < 50 {
                    report.messages.push(format!("远端删除已在本机生效：{path}"));
                }
                local_updates.insert(path.clone(), None);
            }
            base_updates.insert(path, BaseEntryUpdate { path: event.path.clone(), delete: true, value: None });
            downloads.remove(&event.path);
        } else if meta.kind == KIND_FILE as u32 {
            let rec = entry_from_proto(meta)?;
            let target_hash = rec.content_hash.unwrap_or_default();
            let local_has = local_map.get(&path).is_some_and(|lf| lf.hash == target_hash);
            base_updates.insert(path.clone(), BaseEntryUpdate { path: path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
            if !local_has {
                downloads.insert(path.clone(), DownloadTask {
                    path: path.clone(), size: meta.size, mtime_ns: meta.mtime_ns, hash: target_hash,
                    entry_rev: meta.entry_rev, source: origin_source.to_string(),
                });
            } else {
                downloads.remove(&path);
            }
        }
    }

    // Snapshot and base updates for downloads happen only after every byte is verified.
    let (dl_bytes, dl_count) = download_multi(session, cfg, root, downloads.values().cloned().collect::<Vec<_>>(), rt, DownloadInputs { local: &local_map, progress, verified: verified_parts })?;
    if !downloads.is_empty() {
        report_stage(progress, "下载传输完成，正在落盘更新索引", "");
    }
    {
        let mut guard = self_writes.lock().unwrap_or_else(|e| e.into_inner());
        for dl in downloads.values() {
            guard.insert(dl.path.clone());
        }
    }
    report.bytes_downloaded += dl_bytes;
    report.downloaded_files += dl_count;
    for dl in downloads.values() {
        report.items.push(SyncFileItem { path: dl.path.clone(), size: dl.size, direction: "down".into(), rev: dl.entry_rev, source: dl.source.clone() });
    }
    for dl in downloads.values() {
        if let Ok(meta) = fs::symlink_metadata(root.join(&dl.path)) {
            let mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
            local_updates.insert(dl.path.clone(), Some(LocalEntryRecord {
                path: dl.path.clone(), kind: KIND_FILE, size: dl.size as i64, mtime_ns,
                stamp: file_stamp(&meta, mtime_ns), content_hash: Some(dl.hash), dirty: false,
            }));
        }
    }

    let base_vec: Vec<BaseEntryUpdate> = base_updates.into_values().collect();
    let local_vec: Vec<(String, Option<LocalEntryRecord>)> = local_updates.into_iter().collect();
    if cursor != state.last_server_rev || !base_vec.is_empty() || !local_vec.is_empty() {
        store.commit_applied_events(&space_key, state.last_server_rev, cursor, None, &base_vec, &local_vec)?;
    }
    if !to_ack_outbox.is_empty() {
        store.ack_outbox(&to_ack_outbox)?;
    }
    session.more = (backlog && !to_ack_outbox.is_empty() && failed_transfers.is_empty())
        || (session.need_snapshot && !need_snapshot)
        || (!need_snapshot && !polled_consumed && target_head > state.last_server_rev);
    if !rescan && !session.need_snapshot && failed_transfers.is_empty() {
        for update in base_vec {
            if let Some(value) = update.value {
                base_map.insert(update.path.clone(), EntryRecord {
                    path: update.path, kind: value.kind, size: value.size as i64, mtime_ns: value.mtime_ns,
                    content_hash: value.hash, entry_rev: cursor,
                });
            } else {
                base_map.remove(&update.path);
            }
        }
        for (path, record) in local_vec {
            if let Some((record, hash)) = record.and_then(|rec| rec.content_hash.map(|hash| (rec, hash))) {
                local_map.insert(path, LocalFile { record, hash });
            } else {
                local_map.remove(&path);
            }
        }
        *index = Some(LiveIndex { space: space_key, filter: session.filter_version, cursor, checked, local: local_map, base: base_map });
    }
    report.last_server_rev = cursor;
    Ok(report)
}

#[cfg(test)]
mod watcher_event_tests {
    use super::is_content_change_kind;
    use notify::event::{AccessKind, AccessMode, CreateKind, DataChange, ModifyKind, RemoveKind, RenameMode};
    use notify::EventKind;

    #[test]
    fn read_and_open_events_are_not_content_changes_but_writes_are() {
        assert!(!is_content_change_kind(&EventKind::Access(AccessKind::Open(AccessMode::Any))));
        assert!(!is_content_change_kind(&EventKind::Access(AccessKind::Open(AccessMode::Write))));
        assert!(!is_content_change_kind(&EventKind::Access(AccessKind::Close(AccessMode::Read))));
        assert!(!is_content_change_kind(&EventKind::Access(AccessKind::Read)));

        assert!(is_content_change_kind(&EventKind::Access(AccessKind::Close(AccessMode::Write))));
        assert!(is_content_change_kind(&EventKind::Access(AccessKind::Close(AccessMode::Any))));
        assert!(is_content_change_kind(&EventKind::Modify(ModifyKind::Data(DataChange::Any))));
        assert!(is_content_change_kind(&EventKind::Modify(ModifyKind::Name(RenameMode::Both))));
        assert!(is_content_change_kind(&EventKind::Create(CreateKind::File)));
        assert!(is_content_change_kind(&EventKind::Remove(RemoveKind::File)));
        assert!(is_content_change_kind(&EventKind::Other));
    }
}

#[cfg(test)]
mod progress_speed_tests {
    use super::*;

    #[test]
    fn upload_bytes_advance_before_file_completion_and_callbacks_stay_ordered() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let capture = events.clone();
        let callback: ProgressCallback = Arc::new(move |progress| capture.lock().unwrap().push(progress));
        let progress = WorkProgress::new(&Some(callback), 2, 100, "正在上传文件").unwrap();

        let mut workers = Vec::new();
        for _ in 0..4 {
            let progress = progress.clone();
            workers.push(std::thread::spawn(move || {
                progress.bump_bytes("正在上传文件", 10);
                progress.notify("正在上传文件", "");
            }));
        }
        for worker in workers {
            worker.join().unwrap();
        }

        let events = events.lock().unwrap();
        assert!(events.iter().any(|event| event.done_items == 0 && event.done_bytes > 0));
        assert!(events.windows(2).all(|pair| pair[0].done_bytes <= pair[1].done_bytes));
    }

    #[test]
    fn rolling_speed_and_eta_are_computed_from_window_and_need_half_second() {
        let base = Instant::now();
        let mut samples = VecDeque::new();
        samples.push_back((base, 0));
        samples.push_back((base + Duration::from_millis(200), 1024 * 1024));
        assert!(speed_and_eta(&samples, 10 * 1024 * 1024, 1024 * 1024).is_none());

        samples.push_back((base + Duration::from_millis(1000), 4 * 1024 * 1024));
        let (speed, eta) = speed_and_eta(&samples, 12 * 1024 * 1024, 4 * 1024 * 1024).unwrap();
        assert!((speed as f64 / (4.0 * 1024.0 * 1024.0) - 1.0).abs() < 0.05);
        assert_eq!(eta, Some(2));
        assert_eq!(format_progress_eta(8), "8 秒");
        assert_eq!(format_progress_eta(125), "2 分 5 秒");
        assert_eq!(format_progress_eta(3900), "1 小时 5 分");

        let p = SyncProgress {
            stage: "正在打包上传小文件".into(), detail: "1.0 MiB/s · 预计剩余 12 秒".into(),
            done_items: 50, total_items: 100, done_bytes: 50 * 1024 * 1024, total_bytes: 100 * 1024 * 1024,
        };
        assert!(p.message().contains("50.0 MiB / 100.0 MiB · 1.0 MiB/s · 预计剩余 12 秒"), "{}", p.message());
    }

    #[test]
    fn outbox_reserves_ack_space_for_long_paths_without_reducing_short_batches() {
        let base = EntryRecord {
            path: "file".into(), kind: KIND_FILE, size: 1, mtime_ns: 0, content_hash: Some([1; 32]), entry_rev: 1,
        };
        let short = make_outbox_remove("space", &base.path, &base);
        assert_eq!(outbox_batch_limit(&vec![short; MAX_BATCH_OPS + 1]), MAX_BATCH_OPS);
        let mut long = make_outbox_remove("space", &"a".repeat(4096), &base);
        long.op_id = "b".repeat(32);
        let count = outbox_batch_limit(&vec![long; MAX_BATCH_OPS]);
        assert_eq!(count, PREP_FRAME_BUDGET / (4096 * 4 + 32 + 768));
    }

    #[test]
    fn small_download_batches_respect_file_count_byte_budget_and_single_large_file() {
        let task = |size: u64| DownloadTask {
            path: format!("{size}.bin"), size, mtime_ns: 0, hash: [0; 32], entry_rev: 1, source: "test".into(),
        };
        let tasks = vec![task(3 * 1024 * 1024); 4];
        let batches = small_download_batches(&[0, 1, 2, 3], &tasks);
        assert_eq!(batches, vec![vec![0, 1], vec![2, 3]]);

        let tiny = vec![task(1024); 70];
        let all: Vec<usize> = (0..70).collect();
        let tiny_batches = small_download_batches(&all, &tiny);
        assert_eq!(tiny_batches.iter().map(Vec::len).collect::<Vec<_>>(), vec![32, 32, 6]);

        let big = vec![task(32 * 1024 * 1024), task(1024)];
        let big_batches = small_download_batches(&[0, 1], &big);
        assert_eq!(big_batches, vec![vec![0], vec![1]]);
    }

    #[test]
    fn rate_schedule_paces_slots_and_ignores_slow_links() {
        let t0 = Instant::now();
        let mut s = RateSchedule::new(125_000.0, t0); // 1000 kbps = 125,000 B/s -> 12,500 B costs 100ms
        assert_eq!(s.reserve_at(t0, 12_500), Duration::ZERO);
        assert_eq!(s.reserve_at(t0, 12_500).as_millis(), 100);
        assert_eq!(s.reserve_at(t0 + Duration::from_millis(50), 12_500).as_millis(), 150);

        // Naturally slower than the limit (next_time already past): no extra sleep.
        assert_eq!(s.reserve_at(t0 + Duration::from_millis(500), 12_500), Duration::ZERO);
        assert_eq!(s.reserve_at(t0 + Duration::from_millis(550), 12_500).as_millis(), 50);

        // Interleaved callers with arbitrary monotonic arrival times still get non-overlapping slots.
        let mut sched = RateSchedule::new(125_000.0, t0);
        let mut prev_slot = None;
        let mut now = t0;
        for i in 0..50u64 {
            now = now.max(t0 + Duration::from_millis(i * 37));
            let wait = sched.reserve_at(now, 12_500);
            let slot_start = now + wait;
            if let Some(prev) = prev_slot {
                assert!(slot_start >= prev + Duration::from_millis(100), "slot overlap at {i}: {prev:?} -> {slot_start:?}");
            }
            prev_slot = Some(slot_start);
        }
    }

    #[test]
    fn rate_schedule_multithread_steady_rate_matches_target_and_preserves_slow_links() {
        let t0 = Instant::now();
        // Simulate N workers doing (sleep-until-slot + read_time) loops on virtual time.
        let run_sim = |chunk: u64, read_time_secs: f64, workers: usize| -> f64 {
            let rate_bps = 102_400.0; // 100 KiB/s
            let mut sched = RateSchedule::new(rate_bps, t0);
            let mut ready_at = vec![0.0f64; workers];
            let mut bytes_in_window = 0u64;
            for _ in 0..20_000 {
                let w = (0..workers).min_by(|&a, &b| ready_at[a].total_cmp(&ready_at[b])).unwrap();
                let now_s = ready_at[w];
                let now = t0 + Duration::from_secs_f64(now_s);
                let wait = sched.reserve_at(now, chunk).as_secs_f64();
                let slot_start_s = now_s + wait;
                let read_done_s = slot_start_s + read_time_secs;
                if (30.0..60.0).contains(&slot_start_s) {
                    bytes_in_window += chunk;
                }
                ready_at[w] = read_done_s;
                if slot_start_s > 60.0 {
                    break;
                }
            }
            bytes_in_window as f64 / 30.0 / 1024.0
        };

        for chunk in [16 * 1024u64, 1024 * 1024] {
            let measured = run_sim(chunk, 0.01, 8);
            assert!((90.0..105.0).contains(&measured), "fast link chunk={chunk} measured={measured:.2} KiB/s, target 100");
        }
        // Naturally slow link (~8 KiB/s per stream) with target 100 KiB/s must not be throttled further.
        let slow_measured = run_sim(16 * 1024, 2.0, 4);
        assert!((28.0..34.0).contains(&slow_measured), "slow natural link penalized: {slow_measured:.2} KiB/s (expected ~32 for 4 streams)");
    }

    #[test]
    fn range_queue_refills_before_window_drains_and_only_retries_current() {
        let mut queue = RangeQueue {
            pending: (0..10).map(|index| RangeWork {
                task_index: 0, start: index * DL_RANGE_SIZE, end: (index + 1) * DL_RANGE_SIZE,
            }).collect(),
            workers: 1, retries: HashMap::new(), failures: Vec::new(), aborted: false,
        };
        let mut window = VecDeque::new();
        queue.fill(&mut window);
        assert_eq!(window.len(), 8);
        window.drain(..2);
        queue.fill(&mut window);
        assert_eq!(window.len(), 8);
        assert!(queue.pending.is_empty());
        queue.retry(window, &RangeAttempt { reading: true, bytes: 0 }, "断流".into());
        assert_eq!(queue.retries, HashMap::from([((0, 2 * DL_RANGE_SIZE), 1)]));
        assert_eq!(queue.pending.len(), 8);
        assert!(queue.pending.iter().all(|range| range.start >= 2 * DL_RANGE_SIZE));
    }

    #[test]
    fn small_work_queue_requeues_unfinished_and_bounds_retries() {
        let tasks: Vec<DownloadTask> = (0..4).map(|i| DownloadTask {
            path: format!("t{i}.bin"), size: 1024, mtime_ns: 0, hash: [0; 32], entry_rev: 1, source: "test".into(),
        }).collect();
        let queue = SmallWorkQueue::new(vec![vec![0, 1, 2, 3]], tasks.len());

        assert_eq!(queue.claim(0, true, &tasks), Some(vec![0, 1, 2, 3]));
        assert!(queue.claim(0, true, &tasks).is_none(), "queue is empty while batch is claimed");
        queue.return_items(VecDeque::from([vec![0, 1, 2, 3]]), 2, SmallFailure::Reading, "simulated cut");
        assert!(!queue.should_stop());

        for fail_no in 2..=SMALL_ITEM_MAX_RETRIES + 1 {
            let b = queue.claim(0, true, &tasks).unwrap();
            assert_eq!(b, vec![2, 3], "only unfinished items are requeued");
            queue.return_items(VecDeque::from([b]), 0, SmallFailure::Reading, "simulated cut");
            if fail_no <= SMALL_ITEM_MAX_RETRIES {
                assert!(!queue.should_stop(), "retry {fail_no} should still be queued");
            }
        }
        assert_eq!(queue.claim(0, true, &tasks), Some(vec![3]));
        queue.complete_batch();
        assert!(queue.should_stop());
        assert_eq!(queue.failures_summary().unwrap(), "1 个文件多次重试后仍下载失败（最后错误：simulated cut）");
        {
            let s = queue.inner.lock().unwrap();
            assert_eq!(s.in_progress, 0);
            assert_eq!(s.attempts, vec![0, 0, 4, 0], "only task 2 failed");
        }
    }

    #[test]
    fn small_queue_splits_preserving_unattempted_batches() {
        let tasks: Vec<_> = (0..64).map(|index| DownloadTask {
            path: index.to_string(), size: 1, mtime_ns: 0, hash: [0; 32], entry_rev: 1, source: String::new(),
        }).collect();
        let queue = SmallWorkQueue::new(vec![(0..32).collect(), (32..64).collect()], 64);
        let first = queue.claim(0, true, &tasks).unwrap();
        let prefetched = queue.claim(0, true, &tasks).unwrap();
        queue.return_items(VecDeque::from([first, prefetched]), 0, SmallFailure::BeforeHeader, "preflight");
        let mut healthy = HashSet::new();
        while let Some(batch) = queue.claim(0, true, &tasks) {
            if batch.contains(&7) {
                queue.return_items(VecDeque::from([batch]), 0, SmallFailure::BeforeHeader, "preflight");
            } else {
                healthy.extend(batch);
                queue.complete_batch();
            }
        }
        assert_eq!(healthy.len(), 63);
        assert!(queue.should_stop());
        let state = queue.inner.lock().unwrap();
        assert_eq!(state.failed_items, [7]);
        assert_eq!(state.attempts.iter().sum::<u32>(), SMALL_ITEM_MAX_RETRIES + 1);
    }

    #[test]
    fn small_work_queue_budget_force_and_abort_are_consistent() {
        let tasks: Vec<DownloadTask> = (0..4).map(|i| DownloadTask {
            path: format!("b{i}.bin"), size: 6 * 1024 * 1024, mtime_ns: 0, hash: [0; 32], entry_rev: 1, source: "test".into(),
        }).collect();
        let batches = small_download_batches(&[0, 1, 2, 3], &tasks);
        assert_eq!(batches.len(), 4);
        let queue = SmallWorkQueue::new(batches, tasks.len());

        assert!(queue.claim(5 * 1024 * 1024, false, &tasks).is_none(), "batch exceeds byte budget");
        assert_eq!(queue.claim(6 * 1024 * 1024, false, &tasks), Some(vec![0]));
        assert_eq!(queue.claim(0, true, &tasks), Some(vec![1]), "force keeps minimum pipeline batches");
        queue.complete_batch();
        assert!(!queue.should_stop(), "one claimed batch still outstanding and items queued");

        queue.abort("network down");
        assert!(queue.claim(0, true, &tasks).is_none(), "aborted queue refuses new claims");
        queue.return_items(VecDeque::from([vec![1]]), 0, SmallFailure::Sending, "cut after abort");
        assert!(queue.should_stop());
        {
            let s = queue.inner.lock().unwrap();
            assert_eq!(s.in_progress, 0);
            assert!(s.failed_items.is_empty(), "aborted items are not marked as per-file retry exhaustion");
        }
        assert_eq!(queue.failures_summary().as_deref(), Some("小文件下载提前中止（network down）"));
    }

#[cfg(test)]
mod download_stage_tests {
    use super::*;
    use std::fs::FileTimes;
    use std::time::UNIX_EPOCH;

    fn make_stale(path: &Path) {
        let old = UNIX_EPOCH + Duration::from_secs(1_000_000);
        let f = OpenOptions::new().write(true).open(path).unwrap();
        f.set_times(FileTimes::new().set_modified(old).set_accessed(old)).unwrap();
    }

    #[test]
    fn verified_part_cache_rejects_same_size_replacement_and_wrong_hash() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("file.part");
        let cache = small::VerifiedParts::default();
        let task = DownloadTask { path: "file".into(), size: 3, mtime_ns: 0, hash: leaf_hash(b"abc"), entry_rev: 1, source: String::new() };
        fs::write(&path, b"abc").unwrap();
        let file = File::open(&path).unwrap();
        cache.remember(&path, &file, task.hash);
        assert_eq!(cache.take(&path, &task), cfg!(unix));
        assert!(!cache.take(&path, &task));
        cache.remember(&path, &file, [1; 32]);
        assert!(!cache.take(&path, &task));
        cache.remember(&path, &file, task.hash);
        let modified = file.metadata().unwrap().modified().unwrap();
        let replacement = temp.path().join("replacement");
        fs::write(&replacement, b"xyz").unwrap();
        File::options().write(true).open(&replacement).unwrap().set_modified(modified).unwrap();
        drop(file);
        fs::remove_file(&path).unwrap();
        fs::rename(replacement, &path).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), modified);
        assert!(!cache.take(&path, &task));
    }

    #[test]
    fn stage_names_are_isolated_by_path_and_version() {
        let dir = Path::new("/nonexistent-stage");
        let h1 = blake3::hash(b"v1").into();
        let h2 = blake3::hash(b"v2").into();
        let a1 = ranged_stage_file(dir, "a.bin", &h1);
        let b1 = ranged_stage_file(dir, "b.bin", &h1);
        let a2 = ranged_stage_file(dir, "a.bin", &h2);
        assert_ne!(a1, b1, "identical content at different paths must not share staged files");
        assert_ne!(a1, a2, "different versions must not share staged files");
        assert_eq!(a1, ranged_stage_file(dir, "a.bin", &h1), "same (path, version) must reuse staged file");
        assert_ne!(small_stage_file(dir, "a.bin", &h1), ranged_stage_file(dir, "a.bin", &h1));
    }

    #[test]
    fn sweep_removes_only_old_unreferenced_download_files() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let stale_ranged = dir.join("dl-ranged-aaa-111.part");
        let stale_tmp = dir.join("dl-ranged-aaa-111.part.ranges.tmp");
        let stale_small = dir.join("dl-one-bbb-222.part");
        let stale_kept = dir.join("dl-ranged-ccc-333.part");
        let fresh_ranged = dir.join("dl-ranged-ddd-444.part");
        let unrelated = dir.join("dl-123-0.part");
        for p in [&stale_ranged, &stale_tmp, &stale_small, &stale_kept, &fresh_ranged, &unrelated] {
            fs::write(p, b"x").unwrap();
        }
        for p in [&stale_ranged, &stale_tmp, &stale_small, &stale_kept, &unrelated] {
            make_stale(p);
        }
        let keep = std::collections::HashSet::from([stale_kept.clone()]);
        sweep_stale_download_staging(dir, &keep);
        assert!(!stale_ranged.exists());
        assert!(!stale_tmp.exists());
        assert!(!stale_small.exists());
        assert!(stale_kept.exists(), "files in the active keep set must survive");
        assert!(fresh_ranged.exists(), "recently written files must survive");
        assert!(unrelated.exists(), "non-download-temp prefixes must never be touched");
    }

    #[test]
    fn manifest_persists_inserts_and_reloads() {
        let temp = tempfile::tempdir().unwrap();
        let stage = temp.path().join("dl-ranged-t.part");
        fs::write(&stage, b"").unwrap();
        let m = RangeManifest::load(&stage).unwrap();
        let l0 = leaf_hash(b"abc");
        m.insert(0, 32 * 1024 * 1024, vec![l0]).unwrap();
        let m2 = RangeManifest::load(&stage).unwrap();
        assert_eq!(m2.get(0, 32 * 1024 * 1024), Some(vec![l0]));
        assert!(m2.get(32 * 1024 * 1024, 64 * 1024 * 1024).is_none());
        for range in 1..7 {
            m2.insert(range * 32 * 1024 * 1024, (range + 1) * 32 * 1024 * 1024, vec![l0]).unwrap();
        }
        let log = m2.path.with_extension("log");
        assert!(log.exists());
        fs::OpenOptions::new().append(true).open(&log).unwrap().write_all(b"[123,").unwrap();
        let recovered = RangeManifest::load(&stage).unwrap();
        assert_eq!(recovered.entries.lock().unwrap().len(), 7);
        recovered.insert(7 * 32 * 1024 * 1024, 8 * 32 * 1024 * 1024, vec![l0]).unwrap();
        assert!(!log.exists());
        assert_eq!(RangeManifest::load(&stage).unwrap().entries.lock().unwrap().len(), 8);
        m2.remove_file();
        assert!(!PathBuf::from(format!("{}.ranges.json", stage.display())).exists());
    }
}

}

#[cfg(test)]
mod root_identity_tests {
    use super::*;

    #[test]
    fn legacy_dev_ino_migrates_only_when_inode_matches_macvol_identity() {
        let current = "macvol:00112233445566778899aabbccddeeff:10681274";
        assert!(root_identity_matches(current, current));
        assert!(root_identity_matches("16777226:10681274", current));
        assert!(root_identity_matches("16777234:10681274", current));
        assert!(!root_identity_matches("16777226:999", current));
        assert!(!root_identity_matches("16777226:10681274:extra", current));
        assert!(!root_identity_matches("abc:10681274", current));
        assert!(!root_identity_matches("macvol:ffeeddccbbaa99887766554433221100:10681274", current));
        assert!(!root_identity_matches("1:10681274", "1:10681275"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_identity_uses_stable_volume_uuid_and_inode() {
        let temp = tempfile::tempdir().unwrap();
        let sub = temp.path().join("sub");
        fs::create_dir(&sub).unwrap();
        let id_root = local_root_identity(temp.path()).unwrap();
        let id_sub = local_root_identity(&sub).unwrap();
        let vol = volume_uuid(temp.path()).expect("temp dir volume uuid");
        assert_eq!(volume_uuid(&sub), Some(vol));
        assert!(volume_uuid(Path::new("/")).is_some());
        assert!(id_root.starts_with("macvol:") && id_sub.starts_with("macvol:"));
        assert_ne!(id_root, id_sub);
    }
}

#[cfg(test)]
mod leaf_chunk_tests {
    use super::*;

    #[test]
    fn leaves_lru_evicts_oldest_by_bytes_and_keeps_hot_items() {
        let mut cache = LeavesCache::new(8 * 32);
        for index in 1..=4 {
            cache.insert([index; 32], vec![[index; 32]; 2]);
        }
        assert!(cache.get(&[1; 32]).is_some());
        cache.insert([5; 32], vec![[5; 32]; 2]);
        assert_eq!(cache.bytes, 6 * 32);
        for index in 1..=5 {
            assert_eq!(cache.get(&[index; 32]).is_some(), matches!(index, 1 | 4 | 5));
        }
        cache.insert([6; 32], vec![[6; 32]; 9]);
        assert_eq!(cache.bytes, 6 * 32);
    }

    #[test]
    fn push_chunk_leaves_matches_direct_leaf_hashing() {
        let leaf = LEAF_SIZE as usize;

        // 恰好 1 MiB 整批：零拷贝直通。
        let full = vec![7u8; leaf];
        let mut buf = Vec::new();
        let mut leaves = Vec::new();
        push_chunk_leaves(&mut buf, &full, &mut leaves);
        assert!(buf.is_empty());
        assert_eq!(buf.capacity(), 0);
        assert_eq!(leaves, vec![leaf_hash(&full)]);

        // 3 字节碎块：不足一叶时暂存，由调用方收尾哈希。
        let mut buf = Vec::new();
        let mut leaves = Vec::new();
        push_chunk_leaves(&mut buf, b"abc", &mut leaves);
        assert!(leaves.is_empty());
        assert_eq!(&buf[..], b"abc");
        leaves.push(leaf_hash(&buf));
        assert_eq!(leaves, vec![leaf_hash(b"abc")]);

        // 1 MiB + 100B 与 512KiB - 100B 跨块：严格按 1 MiB 切叶。
        let a = vec![1u8; leaf + 100];
        let b = vec![2u8; leaf / 2 - 100];
        let mut buf = Vec::new();
        let mut leaves = Vec::new();
        push_chunk_leaves(&mut buf, &a, &mut leaves);
        push_chunk_leaves(&mut buf, &b, &mut leaves);
        assert_eq!(leaves, vec![leaf_hash(&a[..leaf])]);
        assert_eq!(buf.len(), leaf / 2);
        let mut tail = a[leaf..].to_vec();
        tail.extend_from_slice(&b);
        assert_eq!(leaf_hash(&buf), leaf_hash(&tail));

        let mut cross = tail;
        cross.extend_from_slice(&full[..leaf / 2]);
        push_chunk_leaves(&mut buf, &full[..leaf / 2], &mut leaves);
        assert_eq!(leaves[1], leaf_hash(&cross));
        let capacity = buf.capacity();
        assert!(capacity >= leaf);
        leaves.clear();
        for _ in 0..100 {
            push_chunk_leaves(&mut buf, &full, &mut leaves);
        }
        assert!(buf.is_empty());
        assert_eq!(buf.capacity(), capacity);
        assert_eq!(leaves.len(), 100);
    }
}
